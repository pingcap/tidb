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

//! Go `pkg/store/mockstore/unistore/cophandler/mpp_exec.go`: the executors
//! every coprocessor DAG runs through (`handleCopDAGRequest` ->
//! `buildAndRunMPPExecutor`). Each one is opened, pulled chunk by chunk
//! (`next`) and stopped; each counts the rows it produced in its own
//! `execDetail`, which `genRespWithMPPExec` answers as the executor's
//! execution summary.
//!
//! # Narrowings, by name
//!
//! * `*chunk.Chunk`: a chunk is its rows of datums; "full" is Go's
//!   `NumRows() >= capacity` for the `DefaultBatchSize` capacity every
//!   executor allocates.
//! * `tableScanExec`'s scan goroutine and its one-slot result channel run
//!   cooperatively on the consumer's thread, in the order Go's scheduler runs
//!   them: the woken goroutine waits in the consumer's `runnext` slot until
//!   the consumer blocks (a receive on the empty channel, or `stop`'s
//!   `wg.Wait`). That order decides how many rows the goroutine processed
//!   before a `limitExec` above it stops pulling (`rowCnt`, the response's
//!   processed versions).
//! * `selExec` filters row by row through the request's conditions rather
//!   than `expression.VectorizedFilter`'s column-at-a-time evaluation.
//! * `indexLookUpExec` does not log the region error of a region it leaves to the client.

use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};
use std::rc::Rc;
use std::sync::Arc;

use tidb_datatype::{Datum, FieldType, SessionTimeZone};
use tidb_proto::coprocessor;
use tidb_proto::kvrpcpb::ScanDetailV2;
use tidb_proto::metapb;
use tidb_proto::tipb;
use tidb_tablecodec::table_key::RecordHandle;
use tidb_kv::{CommonHandle, Handle, IntHandle};
use tidb_unistore_dbreader::{
    DbReader, ExtraDbReaderProvider, GetExtraDbReaderContext, KvPair, LocateExtraRegionResult, ScanReq,
};

use crate::eval_context::RequestEvalContext;
use crate::{CopExecError, RegionAggregator, SimpleExpr, TopNSpec};

/// Go `DefaultBatchSize`: the capacity of every chunk an executor allocates.
pub(crate) const DEFAULT_BATCH_SIZE: usize = 32;

/// One decoded row.
pub(crate) type Row = Vec<Datum>;

/// Go `*chunk.Chunk` as the executors hand it up: its rows.
pub(crate) type Chunk = Vec<Row>;

/// Go `chunk.IsFull` for a `NewChunkWithCapacity(fieldTypes, DefaultBatchSize)`.
fn is_full(chk: &Chunk) -> bool {
    chk.len() >= DEFAULT_BATCH_SIZE
}

/// Go `kv.Key.Next`: the key followed by a zero byte.
fn key_next(key: &[u8]) -> Vec<u8> {
    let mut next = Vec::with_capacity(key.len() + 1);
    next.extend_from_slice(key);
    next.push(0);
    next
}

/// The `error` an executor returns, by how `genRespWithMPPExec` answers it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum MppExecError {
    /// An expression or executor error `toPBError` encodes into
    /// `SelectResponse.error`.
    Exec(CopExecError),
    /// Go `*ErrLocked` (`checkRangeLockForRange`): `SelectResponse.error`
    /// plus the response's `Locked`.
    Locked(Box<tidb_proto::kvrpcpb::LockInfo>),
    /// Go `*kverrors.ErrConflict` (an RC check-ts read meeting a newer
    /// write): `SelectResponse.error` plus the response's `OtherError`, whose
    /// "write conflict" text the client turns into `ErrWriteConflict`.
    Conflict(String),
    /// Any other store or decode failure: `SelectResponse.error` (code 1 and
    /// its text); one carrying `ErrExecutorNotSupportedMsg` answers as the
    /// response's `OtherError`.
    Other(String),
}

/// Go `err.Error()`.
impl std::fmt::Display for MppExecError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MppExecError::Exec(error) => error.fmt(formatter),
            MppExecError::Locked(lock) => formatter.write_str(&crate::locked_error_message(lock)),
            MppExecError::Conflict(message) | MppExecError::Other(message) => formatter.write_str(message),
        }
    }
}

impl From<CopExecError> for MppExecError {
    fn from(error: CopExecError) -> Self {
        MppExecError::Exec(error)
    }
}

impl From<tidb_tablecodec::TableRowError> for MppExecError {
    fn from(error: tidb_tablecodec::TableRowError) -> Self {
        MppExecError::Other(error.to_string())
    }
}

/// Go `execDetail` (`closure_exec.go`): what one executor reports in its
/// execution summary. The MPP executors only ever count rows
/// (`updateOnlyRows`), so the processed time and iterations stay zero.
#[derive(Debug, Default)]
pub(crate) struct ExecDetail {
    time_processed_ns: u64,
    num_produced_rows: u64,
    num_iterations: u64,
}

impl ExecDetail {
    /// Go `execDetail.updateOnlyRows`.
    pub(crate) fn update_only_rows(&mut self, got_row: usize) {
        self.num_produced_rows += got_row as u64;
    }

    /// Go `execDetail.buildSummary`.
    pub(crate) fn build_summary(&self) -> tipb::ExecutorExecutionSummary {
        tipb::ExecutorExecutionSummary {
            time_processed_ns: Some(self.time_processed_ns),
            num_produced_rows: Some(self.num_produced_rows),
            num_iterations: Some(self.num_iterations),
            ..tipb::ExecutorExecutionSummary::default()
        }
    }
}

/// Go `buildAndRunMPPExecutor`'s `counts` and `ndvs`: per request range, the
/// rows and distinct index values the scan read
/// (`DAGRequest.collect_range_counts`).
/// Go aliases the two slices between the builder and the scans on one
/// goroutine; `Cell` slots are that plain shared memory.
#[derive(Debug, Default)]
pub(crate) struct RangeCounts {
    pub(crate) counts: Box<[std::cell::Cell<i64>]>,
    pub(crate) ndvs: Box<[std::cell::Cell<i64>]>,
}

impl RangeCounts {
    pub(crate) fn new(ranges: usize) -> Self {
        Self {
            counts: (0..ranges).map(|_| std::cell::Cell::new(0)).collect(),
            ndvs: (0..ranges).map(|_| std::cell::Cell::new(0)).collect(),
        }
    }

    /// Go `counts[i] += rows; ndvs[i] += ndv`.
    pub(crate) fn add(&self, range: usize, rows: i64, ndv: i64) {
        self.counts[range].set(self.counts[range].get() + rows);
        self.ndvs[range].set(self.ndvs[range].get() + ndv);
    }

    pub(crate) fn values(&self) -> (Vec<i64>, Vec<i64>) {
        (
            self.counts.iter().map(std::cell::Cell::get).collect(),
            self.ndvs.iter().map(std::cell::Cell::get).collect(),
        )
    }
}

/// Go's `*coprocessor.KeyRange` the scans update for the paging protocol.
pub(crate) type SharedPaging = Rc<RefCell<coprocessor::KeyRange>>;

/// Go `baseMPPExec`: the session context, children, output field types and
/// execution detail every executor carries.
pub(crate) struct BaseMppExec<'a> {
    pub(crate) sctx: Arc<RequestEvalContext>,
    pub(crate) children: Vec<Box<dyn MppExec<'a> + 'a>>,
    pub(crate) field_types: Vec<FieldType>,
    pub(crate) exec_summary: ExecDetail,
}

/// Go `mppExec`.
pub(crate) trait MppExec<'a> {
    fn base(&self) -> &BaseMppExec<'a>;
    fn base_mut(&mut self) -> &mut BaseMppExec<'a>;
    fn open(&mut self) -> Result<(), MppExecError>;
    /// `Ok(None)` is Go's nil chunk.
    fn next(&mut self) -> Result<Option<Chunk>, MppExecError>;

    /// Go `baseMPPExec.stop`: stop every child.
    fn stop(&mut self) -> Result<(), MppExecError> {
        for child in &mut self.base_mut().children {
            child.stop()?;
        }
        Ok(())
    }

    /// Go `getChildren`.
    fn get_children<'s>(&'s self) -> Vec<&'s (dyn MppExec<'a> + 'a)>
    where
        'a: 's,
    {
        self.base().children.iter().map(|child| child.as_ref()).collect()
    }

    /// Go `getFieldTypes`.
    fn get_field_types<'s>(&'s self) -> &'s [FieldType]
    where
        'a: 's,
    {
        &self.base().field_types
    }

    /// Go `baseMPPExec.buildSummary`.
    fn build_summary(&self) -> tipb::ExecutorExecutionSummary {
        self.base().exec_summary.build_summary()
    }

    /// Go `baseMPPExec.scanDetail`: what the scans below this executor read.
    fn scan_detail(&self) -> ScanDetailV2 {
        let mut detail = ScanDetailV2::default();
        for child in self.get_children() {
            merge_scan_detail_v2(&mut detail, &child.scan_detail());
        }
        detail
    }

    /// Go `baseMPPExec.takeIntermediateResults`.
    fn take_intermediate_results(&mut self) -> Vec<Chunk> {
        panic!("not implemented")
    }

    /// Go `baseMPPExec.getIntermediateFieldTypes`.
    fn get_intermediate_field_types(&self) -> Vec<FieldType> {
        panic!("not implemented")
    }
}

/// Go `*baseMPPExec` as an `mppExec`: `indexLookUpExec`'s mock second child,
/// which only carries the field types and the execution summary.
impl<'a> MppExec<'a> for BaseMppExec<'a> {
    fn base(&self) -> &BaseMppExec<'a> {
        self
    }

    fn base_mut(&mut self) -> &mut BaseMppExec<'a> {
        self
    }

    fn open(&mut self) -> Result<(), MppExecError> {
        panic!("not implemented")
    }

    fn next(&mut self) -> Result<Option<Chunk>, MppExecError> {
        panic!("not implemented")
    }
}

/// Go `checkRangeLockForRange` over a range's scanned pairs: the first lock
/// in key order answers. The store reports a blocking lock as the pair's
/// error; a descending scan lists the pairs from the top, so its first lock
/// in key order is the last one listed.
fn check_range_lock(pairs: &[KvPair], desc: bool) -> Result<(), MppExecError> {
    let lock = |pair: &KvPair| match pair.error.as_deref() {
        Some(tidb_unistore_kverrors::KvError::Locked(lock)) => Some(lock.clone()),
        _ => None,
    };
    let first = if desc {
        pairs.iter().rev().find_map(lock)
    } else {
        pairs.iter().find_map(lock)
    };
    match first {
        Some(lock) => Err(MppExecError::Locked(lock)),
        None => Ok(()),
    }
}

/// `DBReader.Scan` / `ReverseScan` over one range: Go's reverse contract
/// hands the bounds swapped (`start_key` the upper bound) and the store
/// swaps them back.
fn scan_range(
    db_reader: &dyn DbReader,
    range: &coprocessor::KeyRange,
    start_ts: u64,
    desc: bool,
) -> Vec<KvPair> {
    let (start_key, end_key) = if desc {
        (range.end.to_vec(), range.start.to_vec())
    } else {
        (range.start.to_vec(), range.end.to_vec())
    };
    db_reader.scan(&ScanReq {
        start_key,
        end_key,
        limit: u32::MAX,
        version: start_ts,
        sample_step: 0,
        reverse: desc,
    })
}

/// A pair's non-lock store error, as `DBReader.Scan` returns it.
pub(crate) fn pair_error(pair: &KvPair) -> Option<MppExecError> {
    pair.error.as_deref().map(|error| match error {
        tidb_unistore_kverrors::KvError::Locked(lock) => MppExecError::Locked(lock.clone()),
        conflict @ tidb_unistore_kverrors::KvError::Conflict { .. } => {
            MppExecError::Conflict(conflict.to_string())
        }
        other => MppExecError::Other(other.to_string()),
    })
}

/// Go `newRowDecoder` (`cop_handler.go`) and the `rowcodec.ChunkDecoder` it
/// builds: a row value decoded into the requested columns in request order.
///
/// A CLUSTERED table's primary key lives in the row KEY: when no column
/// carries `PkHandle` the decoder falls back to the request's
/// `PrimaryColumnIds` and fills those columns from the handle's datums,
/// matched positionally. Narrowing, by name: a partitioned record handle
/// refuses.
pub(crate) struct TableRowDecoder {
    columns: Vec<tipb::ColumnInfo>,
    column_types: BTreeMap<i64, FieldType>,
    primary_column_ids: Vec<i64>,
    time_zone: SessionTimeZone,
    /// Go `tableScanExec.physTblIDColIdx`: the `ExtraPhysTblID` column,
    /// filled from the key.
    phys_tbl_id_col_idx: Option<usize>,
}

impl TableRowDecoder {
    pub(crate) fn new(
        columns: &[tipb::ColumnInfo],
        primary_column_ids: &[i64],
        time_zone: SessionTimeZone,
    ) -> Self {
        use tidb_model::column::EXTRA_PHYS_TBL_ID;
        let mut column_types = BTreeMap::new();
        let mut phys_tbl_id_col_idx = None;
        for (offset, column) in columns.iter().enumerate() {
            if column.column_id() == EXTRA_PHYS_TBL_ID {
                phys_tbl_id_col_idx = Some(offset);
            }
            column_types.insert(column.column_id(), crate::field_type_from_pb_column(column));
        }
        Self {
            columns: columns.to_vec(),
            column_types,
            primary_column_ids: primary_column_ids.to_vec(),
            time_zone,
            phys_tbl_id_col_idx,
        }
    }

    /// Go `tablecodec.DecodeRowKey` + `ChunkDecoder.DecodeToChunk` (+ the
    /// physical table id): one row of the requested columns; `commit_ts` is
    /// the scanned version's (Go `DecodeToChunk(value, commitTS, ...)`).
    pub(crate) fn decode_to_row(&self, key: &[u8], value: Vec<u8>, commit_ts: u64) -> Result<Row, MppExecError> {
        let other = |message: String| MppExecError::Other(message);
        // Go `tablecodec.DecodeRowKey`: an int handle answers directly, a
        // common handle carries the clustered primary key's datums.
        let (handle, common_handle) = match tidb_tablecodec::table_key::decode_row_key(key) {
            Ok(RecordHandle::Int(handle)) => (handle, None),
            Ok(RecordHandle::Common(encoded)) => {
                let count = self.primary_column_ids.len();
                match tidb_codec::decode(&encoded, count) {
                    Ok(datums) => (0, Some(datums)),
                    Err(err) => return Err(other(format!("invalid common handle: {err:?}"))),
                }
            }
            Ok(RecordHandle::Partition { .. }) => {
                return Err(other("partitioned scans are a later course of this port".to_owned()))
            }
            Err(err) => return Err(other(format!("invalid record key: {err:?}"))),
        };
        let decoded = tidb_tablecodec::decode_owned_table_row_to_map(
            value,
            &self.column_types,
            Some(&self.time_zone),
        )
        .map_err(|err| other(format!("decode row failed: {err:?}")))?;
        let mut row = Vec::with_capacity(self.columns.len());
        for (offset, column) in self.columns.iter().enumerate() {
            // Go `ChunkDecoder.DecodeToChunk`: a non-NULL value in the row
            // wins; the handle is consulted "only when there is no
            // corresponding column in the value", because the handle may
            // hold a prefix or a collation sort key rather than the data.
            let stored = decoded.get(&column.column_id());
            // Go `DecodeToChunk`'s `ExtraCommitTSID` arm: the version's
            // commit ts, NULL when the scan had none.
            if column.column_id() == tidb_model::column::EXTRA_COMMIT_TS_ID {
                row.push(if commit_ts > 0 { Datum::UInt(commit_ts) } else { Datum::Null });
                continue;
            }
            if self.phys_tbl_id_col_idx == Some(offset) {
                row.push(Datum::Int(tidb_tablecodec::table_key::decode_table_id(key)));
            } else if let Some(datum) = stored.filter(|datum| !matches!(datum, Datum::Null)) {
                row.push(datum.clone());
            } else if column.pk_handle() {
                // Go's chunk holds the handle's 64 bits; the column's type says
                // how they read.
                row.push(if self.column_types[&column.column_id()].is_unsigned() {
                    Datum::UInt(handle as u64)
                } else {
                    Datum::Int(handle)
                });
            } else if let Some(datum) = common_handle.as_ref().and_then(|datums| {
                // Go `tryAppendHandleColumn` matches `PrimaryColumnIds`
                // positionally against the handle's datums (encoded in key
                // order), and refuses a column whose key bytes are not its
                // value (`NeedRestoredData`).
                let position = self
                    .primary_column_ids
                    .iter()
                    .position(|id| *id == column.column_id())?;
                if self.column_types[&column.column_id()].need_restored_data() {
                    return None;
                }
                datums.get(position)
            }) {
                // ... and decodes it with the column's type
                // (`DecodeOne(..., col.Ft)`): a DATETIME key part is a
                // packed integer until it is restored to its time.
                let datum = tidb_tablecodec::unflatten_datum(
                    datum.clone(),
                    &self.column_types[&column.column_id()],
                    Some(&self.time_zone),
                )
                .map_err(|err| other(format!("decode common handle failed: {err:?}")))?;
                row.push(datum);
            } else if stored.is_some() {
                row.push(Datum::Null);
            } else if !column.default_val().is_empty() {
                // Go's decoder default: a row written before the column
                // existed answers the encoded origin default.
                row.push(
                    tidb_tablecodec::decode_column_value(
                        column.default_val(),
                        &self.column_types[&column.column_id()],
                        Some(&self.time_zone),
                    )
                    .map_err(|err| other(format!("decode default value failed: {err:?}")))?,
                );
            } else {
                row.push(Datum::Null);
            }
        }
        Ok(row)
    }
}

/// Go `scanResult`: what the scan goroutine sends over `tableScanExec.result`.
#[derive(Default)]
struct ScanResult {
    chk: Option<Chunk>,
    last_processed_key: Option<Vec<u8>>,
    err: Option<MppExecError>,
}

/// Where `tableScanExec`'s scan goroutine is suspended.
enum ScanWorker {
    /// `wg.Run` started it; it has not run yet.
    NotStarted,
    /// About to process the next key.
    Running,
    /// In `Process`'s full-chunk `select { case e.result <- ...: case <-e.done: }`.
    ChunkSend(ScanResult),
    /// That send completed: next is `e.chk = NewChunk...` and the `done` check.
    AfterChunkSend,
    /// In the last chunk's `select { case e.result <- ...: case <-e.done: }`.
    FinalSend(ScanResult),
    /// In `e.result <- scanResult{err: err}`.
    ErrSend(ScanResult),
    /// Returned; `defer close(e.result)` ran.
    Exited,
}

/// How one send on `tableScanExec.result` went.
enum SendOutcome {
    Sent,
    Blocked(ScanResult),
    DoneChosen(ScanResult),
}

/// Go `mergeScanDetailV2`, over the counters the embedded store's scans set.
fn merge_scan_detail_v2(dst: &mut ScanDetailV2, src: &ScanDetailV2) {
    dst.processed_versions += src.processed_versions;
    dst.processed_versions_size += src.processed_versions_size;
    dst.total_versions += src.total_versions;
    dst.total_versions_size += src.total_versions_size;
}

/// Go `recordScannedKV`.
pub(crate) fn record_scanned_kv(detail: &mut ScanDetailV2, key_len: usize, value_len: usize) {
    let kv_size = (key_len + value_len) as u64;
    detail.processed_versions += 1;
    detail.total_versions += 1;
    detail.processed_versions_size += kv_size;
    detail.total_versions_size += kv_size;
}

/// Go `tableScanExec`: a goroutine scans the ranges into `DefaultBatchSize`
/// chunks and sends each full one over a one-slot channel; `next` receives.
pub(crate) struct TableScanExec<'a> {
    base: BaseMppExec<'a>,
    kv_ranges: Vec<coprocessor::KeyRange>,
    start_ts: u64,
    db_reader: Box<dyn DbReader + 'a>,
    counts: Option<Rc<RangeCounts>>,
    row_cnt: i64,
    scan_stats: ScanDetailV2,
    decoder: TableRowDecoder,
    desc: bool,
    paging: Option<SharedPaging>,

    /// Each range's pairs, read at `open`.
    range_pairs: Vec<Vec<KvPair>>,
    range_idx: usize,
    pair_idx: usize,
    old_cnt: i64,
    chk: Chunk,
    worker: Option<ScanWorker>,
    /// `e.result`'s one buffered slot, and whether it is closed.
    result: Option<ScanResult>,
    result_closed: bool,
    /// Whether `e.done` is closed.
    done: bool,
}

impl<'a> TableScanExec<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        sctx: Arc<RequestEvalContext>,
        field_types: Vec<FieldType>,
        kv_ranges: Vec<coprocessor::KeyRange>,
        start_ts: u64,
        db_reader: Box<dyn DbReader + 'a>,
        counts: Option<Rc<RangeCounts>>,
        decoder: TableRowDecoder,
        desc: bool,
        paging: Option<SharedPaging>,
    ) -> Self {
        Self {
            base: BaseMppExec {
                sctx,
                children: Vec::new(),
                field_types,
                exec_summary: ExecDetail::default(),
            },
            kv_ranges,
            start_ts,
            db_reader,
            counts,
            row_cnt: 0,
            scan_stats: ScanDetailV2::default(),
            decoder,
            desc,
            paging,
            range_pairs: Vec::new(),
            range_idx: 0,
            pair_idx: 0,
            old_cnt: 0,
            chk: Vec::new(),
            worker: None,
            result: None,
            result_closed: false,
            done: false,
        }
    }

    /// Go `tableScanExec.Process`'s decode half: the row joins `e.chk`.
    fn process(&mut self, pair_idx: usize) -> Result<Vec<u8>, MppExecError> {
        let pair = &mut self.range_pairs[self.range_idx][pair_idx];
        if let Some(error) = pair_error(pair) {
            return Err(error);
        }
        let value_len = pair.value.len();
        let row = self.decoder.decode_to_row(
            &pair.key,
            std::mem::take(&mut pair.value),
            pair.commit_ts,
        )?;
        let key = pair.key.clone();
        self.chk.push(row);
        record_scanned_kv(&mut self.scan_stats, key.len(), value_len);
        self.row_cnt += 1;
        Ok(key)
    }

    /// The range loop's bookkeeping after one `Scan` returns.
    fn range_scanned(&mut self) {
        if let Some(counts) = &self.counts {
            counts.add(self.range_idx, self.row_cnt - self.old_cnt, self.row_cnt - self.old_cnt);
        }
    }

    /// `Scan` returned (finished, or broke on `dbreader.ErrScanBreak`): on
    /// to the next range.
    fn next_range(&mut self) {
        self.range_scanned();
        self.range_idx += 1;
        self.pair_idx = 0;
        self.old_cnt = self.row_cnt;
    }

    fn close_result(&mut self) {
        self.result_closed = true;
    }

    /// One send on `e.result`. A receiver blocked on the empty channel takes
    /// the value directly; otherwise it fills the free slot; otherwise the
    /// sender blocks, or -- in a `select` beside `<-e.done` once `done` is
    /// closed -- takes the `done` case.
    fn send(
        &mut self,
        value: ScanResult,
        selects_done: bool,
        receiver: &mut Option<Option<ScanResult>>,
    ) -> SendOutcome {
        if self.result.is_none() {
            if let Some(slot @ None) = receiver {
                *slot = Some(value);
                return SendOutcome::Sent;
            }
            if selects_done && self.done {
                return SendOutcome::DoneChosen(value);
            }
            self.result = Some(value);
            return SendOutcome::Sent;
        }
        if selects_done && self.done {
            return SendOutcome::DoneChosen(value);
        }
        SendOutcome::Blocked(value)
    }

    /// Runs the scan goroutine until it blocks or returns. `receiver` is
    /// `Some(None)` while the consumer is blocked in `next`; the value the
    /// goroutine hands it lands there.
    fn run_worker(&mut self, receiver: &mut Option<Option<ScanResult>>) {
        loop {
            let state = self.worker.replace(ScanWorker::Exited).unwrap_or(ScanWorker::Exited);
            match state {
                ScanWorker::NotStarted => {
                    self.range_idx = 0;
                    self.pair_idx = 0;
                    self.old_cnt = self.row_cnt;
                    self.worker = Some(ScanWorker::Running);
                }
                ScanWorker::Running => {
                    if self.range_idx == self.range_pairs.len() {
                        // "handle the last chunk"
                        if self.chk.is_empty() {
                            self.close_result();
                        } else {
                            let chk = std::mem::take(&mut self.chk);
                            self.worker = Some(ScanWorker::FinalSend(ScanResult {
                                chk: Some(chk),
                                ..ScanResult::default()
                            }));
                        }
                        continue;
                    }
                    if self.pair_idx == self.range_pairs[self.range_idx].len() {
                        self.next_range();
                        self.worker = Some(ScanWorker::Running);
                        continue;
                    }
                    let pair_idx = self.pair_idx;
                    self.pair_idx += 1;
                    match self.process(pair_idx) {
                        Err(err) => {
                            self.range_scanned();
                            self.worker = Some(ScanWorker::ErrSend(ScanResult {
                                err: Some(err),
                                ..ScanResult::default()
                            }));
                        }
                        Ok(key) if is_full(&self.chk) => {
                            let chk = std::mem::take(&mut self.chk);
                            self.worker = Some(ScanWorker::ChunkSend(ScanResult {
                                chk: Some(chk),
                                last_processed_key: Some(key),
                                err: None,
                            }));
                        }
                        Ok(_) => {
                            if self.done {
                                self.next_range();
                            }
                            self.worker = Some(ScanWorker::Running);
                        }
                    }
                }
                ScanWorker::ChunkSend(value) => match self.send(value, true, receiver) {
                    SendOutcome::Sent => self.worker = Some(ScanWorker::AfterChunkSend),
                    SendOutcome::Blocked(value) => {
                        self.worker = Some(ScanWorker::ChunkSend(value));
                        return;
                    }
                    SendOutcome::DoneChosen(value) => {
                        // `return dbreader.ErrScanBreak` with `e.chk` still
                        // the unsent chunk.
                        self.chk = value.chk.unwrap_or_default();
                        self.next_range();
                        self.worker = Some(ScanWorker::Running);
                    }
                },
                ScanWorker::AfterChunkSend => {
                    self.chk = Vec::with_capacity(DEFAULT_BATCH_SIZE);
                    if self.done {
                        self.next_range();
                    }
                    self.worker = Some(ScanWorker::Running);
                }
                ScanWorker::FinalSend(value) => match self.send(value, true, receiver) {
                    SendOutcome::Sent | SendOutcome::DoneChosen(_) => self.close_result(),
                    SendOutcome::Blocked(value) => {
                        self.worker = Some(ScanWorker::FinalSend(value));
                        return;
                    }
                },
                ScanWorker::ErrSend(value) => match self.send(value, false, receiver) {
                    SendOutcome::Blocked(value) if !self.done => {
                        self.worker = Some(ScanWorker::ErrSend(value));
                        return;
                    }
                    _ => self.close_result(),
                },
                ScanWorker::Exited => return,
            }
        }
    }

    /// `<-e.result`.
    fn receive(&mut self) -> ScanResult {
        if let Some(value) = self.result.take() {
            // A sender blocked on the full slot has its value moved in and
            // is woken; it runs only once this goroutine blocks.
            match self.worker.take() {
                Some(ScanWorker::ChunkSend(blocked)) => {
                    self.result = Some(blocked);
                    self.worker = Some(ScanWorker::AfterChunkSend);
                }
                Some(ScanWorker::FinalSend(blocked) | ScanWorker::ErrSend(blocked)) => {
                    self.result = Some(blocked);
                    self.close_result();
                    self.worker = Some(ScanWorker::Exited);
                }
                other => self.worker = other,
            }
            return value;
        }
        if self.result_closed {
            return ScanResult::default();
        }
        let mut receiver = Some(None);
        self.run_worker(&mut receiver);
        receiver.flatten().unwrap_or_default()
    }
}

impl<'a> MppExec<'a> for TableScanExec<'a> {
    fn base(&self) -> &BaseMppExec<'a> {
        &self.base
    }

    fn base_mut(&mut self) -> &mut BaseMppExec<'a> {
        &mut self.base
    }

    /// Go `tableScanExec.open`: every range's locks are checked, then the
    /// scan goroutine starts. The store answers a range's versions at
    /// `startTS` in one read, which the goroutine then walks key by key.
    fn open(&mut self) -> Result<(), MppExecError> {
        self.range_pairs = self
            .kv_ranges
            .iter()
            .map(|range| scan_range(self.db_reader.as_ref(), range, self.start_ts, self.desc))
            .collect();
        for pairs in &self.range_pairs {
            check_range_lock(pairs, self.desc)?;
        }
        self.chk = Vec::with_capacity(DEFAULT_BATCH_SIZE);
        self.worker = Some(ScanWorker::NotStarted);
        Ok(())
    }

    /// Go `tableScanExec.next`.
    fn next(&mut self) -> Result<Option<Chunk>, MppExecError> {
        let result = self.receive();
        // Update the range for coprocessor paging protocol.
        if let Some(paging) = &self.paging {
            if result.err.is_none() {
                let last = &self.kv_ranges[self.kv_ranges.len() - 1];
                *paging.borrow_mut() = match (&result.last_processed_key, self.desc) {
                    (Some(key), true) => coprocessor::KeyRange {
                        start: key.clone().into(),
                        ..coprocessor::KeyRange::default()
                    },
                    (None, true) => coprocessor::KeyRange {
                        start: last.start.clone().into(),
                        ..coprocessor::KeyRange::default()
                    },
                    (Some(key), false) => coprocessor::KeyRange {
                        end: key_next(key).into(),
                        ..coprocessor::KeyRange::default()
                    },
                    (None, false) => coprocessor::KeyRange {
                        end: last.end.clone().into(),
                        ..coprocessor::KeyRange::default()
                    },
                };
            }
        }
        if let Some(err) = result.err {
            return Err(err);
        }
        let Some(chk) = result.chk else {
            return Ok(None);
        };
        self.base.exec_summary.update_only_rows(chk.len());
        Ok(Some(chk))
    }

    /// Go `tableScanExec.stop`: `close(e.done)`, then `e.wg.Wait()` lets
    /// the goroutine run to its return.
    fn stop(&mut self) -> Result<(), MppExecError> {
        if self.worker.is_some() && !self.done {
            self.done = true;
            self.run_worker(&mut None);
        }
        Ok(())
    }

    fn scan_detail(&self) -> ScanDetailV2 {
        self.scan_stats.clone()
    }
}

/// Go `indexScanExec`: `open` scans every range into `DefaultBatchSize`
/// chunks; `next` hands them up one by one.
pub(crate) struct IndexScanExec<'a> {
    base: BaseMppExec<'a>,
    start_ts: u64,
    kv_ranges: Vec<coprocessor::KeyRange>,
    desc: bool,
    db_reader: &'a dyn DbReader,
    counts: Option<Rc<RangeCounts>>,
    prev_vals: Vec<Vec<u8>>,
    row_cnt: i64,
    scan_stats: ScanDetailV2,
    ndv_cnt: i64,
    chk: Chunk,
    chk_idx: usize,
    chunks: Vec<Chunk>,

    col_infos: Vec<tidb_rowcodec::ColumnInfo>,
    num_idx_cols: usize,
    hdl_status: tidb_tablecodec::HandleStatus,
    /// The decoded entry's columns, then whether `ExtraPhysTblID` is the
    /// last requested column (filled from the key).
    num_columns: usize,
    has_phys_tbl_id: bool,
    /// Go `commonHandleKeyIdx`: the column an index lookup reads the
    /// encoded common handle from.
    common_handle_key_idx: Option<usize>,
    time_zone: SessionTimeZone,
    paging: Option<SharedPaging>,
    chunk_last_processed_keys: Vec<Vec<u8>>,
}

impl<'a> IndexScanExec<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        sctx: Arc<RequestEvalContext>,
        field_types: Vec<FieldType>,
        start_ts: u64,
        kv_ranges: Vec<coprocessor::KeyRange>,
        desc: bool,
        db_reader: &'a dyn DbReader,
        counts: Option<Rc<RangeCounts>>,
        col_infos: Vec<tidb_rowcodec::ColumnInfo>,
        num_idx_cols: usize,
        hdl_status: tidb_tablecodec::HandleStatus,
        has_phys_tbl_id: bool,
        common_handle_key_idx: Option<usize>,
        time_zone: SessionTimeZone,
        paging: Option<SharedPaging>,
    ) -> Self {
        let prev_vals = if counts.is_some() {
            vec![Vec::new(); num_idx_cols]
        } else {
            Vec::new()
        };
        let num_columns = field_types.len();
        Self {
            base: BaseMppExec {
                sctx,
                children: Vec::new(),
                field_types,
                exec_summary: ExecDetail::default(),
            },
            start_ts,
            kv_ranges,
            desc,
            db_reader,
            counts,
            prev_vals,
            row_cnt: 0,
            scan_stats: ScanDetailV2::default(),
            ndv_cnt: 0,
            chk: Vec::new(),
            chk_idx: 0,
            chunks: Vec::new(),
            col_infos,
            num_idx_cols,
            hdl_status,
            num_columns,
            has_phys_tbl_id,
            common_handle_key_idx,
            time_zone,
            paging,
            chunk_last_processed_keys: Vec::new(),
        }
    }

    /// Go `indexScanExec.isNewVals`.
    fn is_new_vals(&self, values: &[std::borrow::Cow<'_, [u8]>]) -> bool {
        (0..self.num_idx_cols).any(|i| self.prev_vals[i] != values[i].as_ref())
    }

    /// Go `indexScanExec.Process`.
    fn process(&mut self, key: &[u8], value: &[u8]) -> Result<(), MppExecError> {
        let other = |message: String| MppExecError::Other(message);
        // Go `indexScanExec.Process`: paging tracks the physical storage key.
        let physical_key = key;
        let decoded_key = decode_index_keyspace_prefix(key).map_err(other)?;
        let key = decoded_key.as_ref();
        let values = tidb_tablecodec::decode_index_kv_refs(
            true,
            key,
            value,
            self.num_idx_cols,
            self.hdl_status,
            &self.col_infos,
        )
        .map_err(|error| other(format!("invalid index entry: {error:?}")))?;
        self.row_cnt += 1;
        if self.counts.is_some() && (self.prev_vals[0].is_empty() || self.is_new_vals(&values)) {
            self.ndv_cnt += 1;
            for (previous, value) in self.prev_vals.iter_mut().zip(&values[..self.num_idx_cols]) {
                previous.clear();
                previous.extend_from_slice(value);
            }
        }
        let mut row = Vec::with_capacity(self.num_columns);
        // Go decodes only `i < len(e.fieldTypes)`: an entry may hold more than
        // the scan asks for, as a handle that the index also has as a column.
        for (value, field_type) in values.iter().zip(&self.base.field_types) {
            row.push(
                tidb_tablecodec::decode_column_value(value, field_type, Some(&self.time_zone))
                    .map_err(|error| other(format!("invalid index column: {error:?}")))?,
            );
        }
        // The physical table id, when the entry does not already carry it.
        if self.has_phys_tbl_id && row.len() < self.num_columns {
            row.push(Datum::Int(tidb_tablecodec::table_key::decode_table_id(key)));
        }
        // If we need common handle key, we should fill it here.
        if self.common_handle_key_idx.is_some_and(|idx| idx >= values.len()) {
            let handle = tidb_tablecodec::decode_index_handle(key, value, self.num_idx_cols)
                .map_err(|error| other(format!("invalid index handle: {error:?}")))?;
            let Some(Handle::Common(common_handle)) = handle else {
                return Err(other("common handle expected".to_owned()));
            };
            row.push(Datum::Bytes(common_handle.encoded().to_vec()));
        }
        if row.len() != self.num_columns {
            return Err(other(
                "decoded index entry does not match its executor schema".to_owned(),
            ));
        }
        self.chk.push(row);
        record_scanned_kv(&mut self.scan_stats, physical_key.len(), value.len());
        if is_full(&self.chk) {
            self.chunks.push(std::mem::take(&mut self.chk));
            if self.paging.is_some() {
                self.chunk_last_processed_keys.push(physical_key.to_vec());
            }
            self.chk = Vec::with_capacity(DEFAULT_BATCH_SIZE);
        }
        Ok(())
    }

    fn set_paging(&self, range: coprocessor::KeyRange) {
        if let Some(paging) = &self.paging {
            *paging.borrow_mut() = range;
        }
    }

    /// The paging range once every chunk is out: the whole request range.
    fn paging_to_range_end(&self) -> coprocessor::KeyRange {
        let last = &self.kv_ranges[self.kv_ranges.len() - 1];
        if self.desc {
            coprocessor::KeyRange {
                start: last.start.clone().into(),
                ..coprocessor::KeyRange::default()
            }
        } else {
            coprocessor::KeyRange {
                end: last.end.clone().into(),
                ..coprocessor::KeyRange::default()
            }
        }
    }
}

impl<'a> MppExec<'a> for IndexScanExec<'a> {
    fn base(&self) -> &BaseMppExec<'a> {
        &self.base
    }

    fn base_mut(&mut self) -> &mut BaseMppExec<'a> {
        &mut self.base
    }

    /// Go `indexScanExec.open`: the locks, then every range scanned.
    fn open(&mut self) -> Result<(), MppExecError> {
        let range_pairs = self
            .kv_ranges
            .iter()
            .map(|range| scan_range(self.db_reader, range, self.start_ts, self.desc))
            .collect::<Vec<_>>();
        for pairs in &range_pairs {
            check_range_lock(pairs, self.desc)?;
        }
        self.chk = Vec::with_capacity(DEFAULT_BATCH_SIZE);
        for (i, pairs) in range_pairs.iter().enumerate() {
            let old_cnt = self.row_cnt;
            self.ndv_cnt = 0;
            let mut scanned = Ok(());
            for pair in pairs {
                if let Some(error) = pair_error(pair) {
                    scanned = Err(error);
                    break;
                }
                if let Err(error) = self.process(&pair.key, &pair.value) {
                    scanned = Err(error);
                    break;
                }
            }
            if let Some(counts) = &self.counts {
                counts.add(i, self.row_cnt - old_cnt, self.ndv_cnt);
            }
            scanned?;
        }
        if !self.chk.is_empty() {
            self.chunks.push(std::mem::take(&mut self.chk));
        }
        Ok(())
    }

    /// Go `indexScanExec.next`.
    fn next(&mut self) -> Result<Option<Chunk>, MppExecError> {
        if self.chk_idx < self.chunks.len() {
            self.chk_idx += 1;
            let chk = std::mem::take(&mut self.chunks[self.chk_idx - 1]);
            self.base.exec_summary.update_only_rows(chk.len());
            if self.paging.is_some() {
                let range = if self.chk_idx == self.chunks.len() {
                    self.paging_to_range_end()
                } else if self.desc {
                    coprocessor::KeyRange {
                        start: self.chunk_last_processed_keys[self.chk_idx - 1].clone().into(),
                        ..coprocessor::KeyRange::default()
                    }
                } else {
                    coprocessor::KeyRange {
                        end: key_next(&self.chunk_last_processed_keys[self.chk_idx - 1]).into(),
                        ..coprocessor::KeyRange::default()
                    }
                };
                self.set_paging(range);
            }
            return Ok(Some(chk));
        }
        if self.paging.is_some() {
            self.set_paging(self.paging_to_range_end());
        }
        Ok(None)
    }

    fn scan_detail(&self) -> ScanDetailV2 {
        self.scan_stats.clone()
    }
}

/// Go `indexScanExec.Process` and `analyzeIndexProcessor.Process`: API V2
/// physical index keys must be decoded before applying the table codec.
pub(crate) fn decode_index_keyspace_prefix(key: &[u8]) -> Result<std::borrow::Cow<'_, [u8]>, String> {
    if key.starts_with(b"t") { return Ok(std::borrow::Cow::Borrowed(key)); }
    let (_, decoded) = tikv_client::request::decode_api_key(key, tikv_client::proto::kvrpcpb::ApiVersion::V2)
        .map_err(|error| error.to_string())?;
    if !decoded.starts_with(b"t") { return Err(format!("invalid index key {key:?} after decoded")); }
    Ok(std::borrow::Cow::Owned(decoded))
}

/// Go `indexLookUpExec`: the index child's rows name the table rows; those a
/// region of this store holds are read here, through a table scan over that
/// region's reader, and the others go back as intermediate results for the
/// client to look up.
pub(crate) struct IndexLookUpExec<'a> {
    /// Go `dagContext.keyspaceID`.
    pub(crate) keyspace_id: u32,
    pub(crate) base: BaseMppExec<'a>,
    pub(crate) index_handle_offsets: Vec<u32>,
    pub(crate) table_id: i64,
    pub(crate) is_common_handle: bool,
    /// Go's nil interface when the reader was built outside a request.
    pub(crate) extra_reader_provider: Option<&'a dyn ExtraDbReaderProvider>,
    pub(crate) build_table_scan: BuildTableScan<'a>,
    pub(crate) index_chunks: Vec<Chunk>,
    /// What the table scans of finished batches read.
    pub(crate) table_scan_stats: ScanDetailV2,
}

/// Go `indexLookUpExec.buildTableScan`.
pub(crate) type BuildTableScan<'a> = Box<
    dyn Fn(Box<dyn DbReader + 'a>, &[coprocessor::KeyRange]) -> Result<TableScanExec<'a>, String> + 'a,
>;

/// The function a test sets through Go's
/// `inject-index-lookup-handle-filter` call-failpoint: the handles it refuses
/// are left to the client.
pub type HandleFilter = dyn Fn(&Handle) -> bool + Send + Sync;

/// Go `fetchTableScans`' `Handle`: a handle and its row's place in the
/// index order.
struct OrderedHandle {
    handle: Handle,
    index_order: usize,
}

/// The handles `fetchTableScans` has gathered for the region it is on.
#[derive(Default)]
struct RegionHandles {
    region: LocateExtraRegionResult,
    keys: Vec<Vec<u8>>,
    handles: Vec<OrderedHandle>,
}

/// Go `indexLookUpExec.regionContainsKey`.
fn region_contains_key(region: Option<&metapb::Region>, key: &[u8]) -> bool {
    let (start_key, end_key) = region.map_or((&[][..], &[][..]), |region| {
        (region.start_key.as_slice(), region.end_key.as_slice())
    });
    start_key <= key && (key < end_key || end_key.is_empty())
}

impl<'a> IndexLookUpExec<'a> {
    fn provider(&self) -> &'a dyn ExtraDbReaderProvider {
        self.extra_reader_provider
            .expect("invalid memory address or nil pointer dereference")
    }

    /// Go `indexLookUpExec.buildHandle`.
    fn build_handle(&self, row: &Row) -> Result<Handle, MppExecError> {
        if self.is_common_handle {
            let Some(Datum::Bytes(encoded)) = row.last() else {
                return Err(MppExecError::Other("common handle key expected".to_owned()));
            };
            return CommonHandle::new(encoded.to_vec())
                .map(Handle::from)
                .map_err(|error| MppExecError::Other(error.to_string()));
        }
        match row.get(self.index_handle_offsets[0] as usize) {
            Some(Datum::Int(value)) => Ok(IntHandle::new(*value).into()),
            Some(Datum::UInt(value)) => Ok(IntHandle::new(*value as i64).into()),
            _ => Err(MppExecError::Other("int handle expected".to_owned())),
        }
    }

    /// Go `fetchTableScans`' `endRegion`: the gathered handles become one
    /// table scan over the region's reader, consecutive int handles sharing a
    /// range. A region this store cannot read leaves its rows to the client.
    fn end_region(
        &self,
        cur: &mut RegionHandles,
        left_rows: &mut [bool],
        table_scans: &mut Vec<TableScanExec<'a>>,
        counts: &mut Vec<usize>,
    ) -> Result<(), MppExecError> {
        let cur = std::mem::take(cur);
        if cur.keys.is_empty() {
            return Ok(());
        }
        let mut ranges = Vec::new();
        let mut range_start = 0;
        for (i, h) in cur.handles.iter().enumerate() {
            if !self.is_common_handle
                && i + 1 < cur.handles.len()
                && h.handle.next().compare(&cur.handles[i + 1].handle) == Ok(Ordering::Equal)
            {
                continue;
            }
            ranges.push(coprocessor::KeyRange {
                start: cur.keys[range_start].clone().into(),
                end: key_next(&cur.keys[i]).into(),
            });
            range_start = i + 1;
        }
        let ctx = GetExtraDbReaderContext {
            region: cur.region.region,
            peer: cur.region.peer,
            ranges,
        };
        match self.provider().get_extra_db_reader_by_region(&ctx) {
            Err(_) => {
                for h in &cur.handles {
                    left_rows[h.index_order] = true;
                }
            }
            Ok(reader) => {
                table_scans.push((self.build_table_scan)(reader, &ctx.ranges).map_err(MppExecError::Other)?);
                counts.push(cur.handles.len());
            }
        }
        Ok(())
    }

    /// Go `indexLookUpExec.fetchTableScans`: a batch of index rows, their
    /// handles in handle order grouped by the local region holding each, one
    /// table scan per group; the rows no local region holds are the index
    /// chunk answered.
    #[allow(clippy::type_complexity)]
    fn fetch_table_scans(
        &mut self,
    ) -> Result<(Vec<TableScanExec<'a>>, Vec<usize>, Option<Chunk>), MppExecError> {
        let mut handle_filter: Option<Arc<HandleFilter>> = None;
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/store/mockstore/unistore/cophandler/inject-index-lookup-handle-filter",
            &mut handle_filter,
        );
        let mut index_rows: Vec<Row> = Vec::with_capacity(DEFAULT_BATCH_SIZE);
        let mut sorted_handles = Vec::with_capacity(DEFAULT_BATCH_SIZE);
        while index_rows.len() < DEFAULT_BATCH_SIZE {
            let Some(chk) = self.base.children[0].next()? else {
                break;
            };
            if chk.is_empty() {
                break;
            }
            for row in chk {
                sorted_handles.push(OrderedHandle {
                    handle: self.build_handle(&row)?,
                    index_order: index_rows.len(),
                });
                index_rows.push(row);
            }
        }

        let mut left_rows = vec![false; index_rows.len()];
        sorted_handles.sort_by(|a, b| {
            a.handle
                .compare(&b.handle)
                .expect("the handles of one table share a kind")
        });

        let mut table_scans = Vec::new();
        let mut counts = Vec::new();
        let mut cur = RegionHandles::default();
        for h in sorted_handles {
            if handle_filter.as_ref().is_some_and(|filter| !filter(&h.handle)) {
                left_rows[h.index_order] = true;
                continue;
            }
            let row_key = tidb_tablecodec::table_key::encode_row_key(self.table_id, &h.handle.encoded());
            let row_key = if tidb_config_kerneltype::is_next_gen() {
                tikv_client::request::ApiV2Codec::new(tikv_client::request::KeyMode::Txn, self.keyspace_id)
                    .map_err(|error| MppExecError::Other(error.to_string()))?
                    .encode_key(&row_key)
            } else {
                row_key
            };
            let mut mvcc_key = Vec::new();
            tidb_codec::encode_bytes(&mut mvcc_key, &row_key);
            if cur.region.found {
                if region_contains_key(cur.region.region.as_ref(), &mvcc_key) {
                    cur.keys.push(row_key);
                    cur.handles.push(h);
                    continue;
                }
                self.end_region(&mut cur, &mut left_rows, &mut table_scans, &mut counts)?;
            }
            cur.region = self
                .provider()
                .locate_extra_region(&mvcc_key)
                .map_err(MppExecError::Other)?;
            if cur.region.found {
                cur.keys.push(row_key);
                cur.handles.push(h);
            } else {
                left_rows[h.index_order] = true;
            }
        }
        self.end_region(&mut cur, &mut left_rows, &mut table_scans, &mut counts)?;

        let mut index_chk: Option<Chunk> = None;
        for (row, left) in index_rows.into_iter().zip(left_rows) {
            if left {
                index_chk
                    .get_or_insert_with(|| Vec::with_capacity(DEFAULT_BATCH_SIZE))
                    .push(row);
            }
        }
        Ok((table_scans, counts, index_chk))
    }
}

impl<'a> MppExec<'a> for IndexLookUpExec<'a> {
    fn base(&self) -> &BaseMppExec<'a> {
        &self.base
    }

    fn base_mut(&mut self) -> &mut BaseMppExec<'a> {
        &mut self.base
    }

    /// Go `indexLookUpExec.open`.
    fn open(&mut self) -> Result<(), MppExecError> {
        self.base.children[0].open()
    }

    /// Go `indexLookUpExec.stop`.
    fn stop(&mut self) -> Result<(), MppExecError> {
        self.base.children[0].stop()
    }

    /// Go `indexLookUpExec.next`. Go drops the error of a table scan's
    /// `open` and then waits on a scan that never started; the error is
    /// answered here.
    fn next(&mut self) -> Result<Option<Chunk>, MppExecError> {
        let (tbl_scans, counts, index_chk) = self.fetch_table_scans()?;
        if tbl_scans.is_empty() && index_chk.as_ref().is_none_or(Vec::is_empty) {
            return Ok(None);
        }
        self.index_chunks.extend(index_chk);

        let mut ret: Option<Chunk> = None;
        for (mut tbl_scan, expect_cnt) in tbl_scans.into_iter().zip(counts) {
            let mut read_cnt = 0;
            let mut scanned = tbl_scan.open();
            while scanned.is_ok() {
                match tbl_scan.next() {
                    Err(error) => scanned = Err(error),
                    Ok(Some(chk)) if !chk.is_empty() => {
                        read_cnt += chk.len();
                        self.base.exec_summary.update_only_rows(chk.len());
                        self.base.children[1].base_mut().exec_summary.update_only_rows(chk.len());
                        ret.get_or_insert_with(Vec::new).extend(chk);
                    }
                    Ok(_) => break,
                }
            }
            if let Err(error) = tbl_scan.stop() {
                panic!("{error:?}");
            }
            merge_scan_detail_v2(&mut self.table_scan_stats, &tbl_scan.scan_detail());
            scanned?;
            assert!(
                expect_cnt == read_cnt,
                "data may be inconsistency, expectCnt({expect_cnt}) != readCnt({read_cnt})"
            );
        }
        Ok(ret)
    }

    /// Go `indexLookUpExec.takeIntermediateResults`.
    fn take_intermediate_results(&mut self) -> Vec<Chunk> {
        std::mem::take(&mut self.index_chunks)
    }

    /// Go `indexLookUpExec.getIntermediateFieldTypes`.
    fn get_intermediate_field_types(&self) -> Vec<FieldType> {
        self.base.children[0].get_field_types().to_vec()
    }

    /// Go `indexLookUpExec.scanDetail`.
    fn scan_detail(&self) -> ScanDetailV2 {
        let mut detail = self.base.children[0].scan_detail();
        merge_scan_detail_v2(&mut detail, &self.table_scan_stats);
        detail
    }
}

/// Go `limitExec`.
pub(crate) struct LimitExec<'a> {
    pub(crate) base: BaseMppExec<'a>,
    pub(crate) limit: u64,
}

impl<'a> MppExec<'a> for LimitExec<'a> {
    fn base(&self) -> &BaseMppExec<'a> {
        &self.base
    }

    fn base_mut(&mut self) -> &mut BaseMppExec<'a> {
        &mut self.base
    }

    fn open(&mut self) -> Result<(), MppExecError> {
        self.base.children[0].open()
    }

    /// Go `limitExec.next`: the child's chunk truncated to what is left of
    /// the limit -- the child still hands up its whole chunk first.
    fn next(&mut self) -> Result<Option<Chunk>, MppExecError> {
        let Some(mut chk) = self.base.children[0].next()? else {
            return Ok(None);
        };
        if chk.is_empty() {
            return Ok(Some(chk));
        }
        if chk.len() as u64 <= self.limit {
            self.limit -= chk.len() as u64;
        } else {
            chk.truncate(usize::try_from(self.limit).unwrap_or(usize::MAX));
            self.limit = 0;
        }
        self.base.exec_summary.update_only_rows(chk.len());
        Ok(Some(chk))
    }
}

/// Go `expandExec`: the basic mock logic for the expand executor, which
/// replicates each child row once per grouping set.
pub(crate) struct ExpandExec<'a> {
    pub(crate) base: BaseMppExec<'a>,
    pub(crate) last_num: usize,
    pub(crate) last_chunk: Option<Chunk>,
    /// Go `groupingSets`: per grouping set, its grouping expressions.
    pub(crate) grouping_sets: Vec<Vec<Vec<SimpleExpr>>>,
    pub(crate) grouping_set_offset_map: Vec<HashSet<usize>>,
    pub(crate) grouping_set_scope: HashSet<usize>,
}

impl ExpandExec<'_> {
    fn is_grouping_col(&self, index: usize) -> bool {
        self.grouping_set_scope.contains(&index)
    }

    /// Go `expression.GroupingSets.IsEmpty`.
    fn grouping_sets_is_empty(&self) -> bool {
        self.grouping_sets.iter().all(|gs| gs.iter().all(Vec::is_empty))
    }
}

impl<'a> MppExec<'a> for ExpandExec<'a> {
    fn base(&self) -> &BaseMppExec<'a> {
        &self.base
    }

    fn base_mut(&mut self) -> &mut BaseMppExec<'a> {
        &mut self.base
    }

    fn open(&mut self) -> Result<(), MppExecError> {
        self.base.children[0].open()?;
        // building the quick finding map
        self.grouping_set_offset_map = Vec::with_capacity(self.grouping_sets.len());
        self.grouping_set_scope = HashSet::with_capacity(self.grouping_sets.len());
        for gs in &self.grouping_sets {
            let mut tmp = HashSet::with_capacity(gs.len());
            // for every grouping set, collect column offsets under this grouping set.
            for grouping_exprs in gs {
                for grouping_expr in grouping_exprs {
                    let SimpleExpr::Column(index) = grouping_expr else {
                        return Err(MppExecError::Other("grouping set expr is not column ref".to_owned()));
                    };
                    tmp.insert(*index);
                    self.grouping_set_scope.insert(*index);
                }
            }
            self.grouping_set_offset_map.push(tmp);
        }
        Ok(())
    }

    /// Go `expandExec.next`.
    fn next(&mut self) -> Result<Option<Chunk>, MppExecError> {
        if self.grouping_sets_is_empty() {
            return self.base.children[0].next();
        }
        let mut res_chk: Chunk = Vec::with_capacity(DEFAULT_BATCH_SIZE);
        loop {
            if self.last_chunk.as_ref().is_none_or(|chk| chk.len() == self.last_num) {
                // fetch one chunk from children.
                self.last_chunk = self.base.children[0].next()?;
                self.last_num = 0;
                match &self.last_chunk {
                    Some(chk) if !chk.is_empty() => {
                        let rows = chk.len();
                        self.base.exec_summary.update_only_rows(rows);
                    }
                    _ => break,
                }
            }
            let last_chunk = self.last_chunk.take().expect("a fetched chunk");
            let num_rows = last_chunk.len();
            let num_grouping_offset = self.grouping_sets.len();
            let num_fields = self.base.field_types.len();

            let mut full = false;
            for row in &last_chunk[self.last_num..num_rows] {
                self.last_num += 1;
                // for every grouping set, expand the base row N times.
                for g in 0..num_grouping_offset {
                    let mut repeat_row = Vec::with_capacity(num_fields);
                    // for every targeted grouping set:
                    // 1: for every column in this grouping set, setting them as it was.
                    // 2: for every column in other target grouping set, setting them as null.
                    // 3: for every column not in any grouping set, setting them as it was.
                    for datum_offset in 0..num_fields - 1 {
                        if self.grouping_set_offset_map[g].contains(&datum_offset) || !self.is_grouping_col(datum_offset)
                        {
                            repeat_row.push(row[datum_offset].clone());
                        } else {
                            repeat_row.push(Datum::Null);
                        }
                    }
                    // the last one column should be groupingID col.
                    let grouping_id = g as i64 + 1;
                    repeat_row.push(Datum::Int(grouping_id));
                    res_chk.push(repeat_row);
                }
                if DEFAULT_BATCH_SIZE.saturating_sub(res_chk.len()) < num_grouping_offset {
                    // no enough room for another repeated N rows, return this chunk immediately.
                    full = true;
                    break;
                }
            }
            self.last_chunk = Some(last_chunk);
            if full {
                return Ok(Some(res_chk));
            }
        }
        Ok(Some(res_chk))
    }
}

/// Go `topNExec`.
pub(crate) struct TopNExec<'a> {
    pub(crate) base: BaseMppExec<'a>,
    pub(crate) topn: u64,
    pub(crate) idx: u64,
    pub(crate) spec: TopNSpec,
    /// Go `heap.rows` after `sort.Sort`: the kept rows in order.
    pub(crate) rows: Vec<Row>,
    /// When dummy is true, topNExec just copies what it reads from its child
    /// to its parent.
    pub(crate) dummy: bool,
}

impl<'a> MppExec<'a> for TopNExec<'a> {
    fn base(&self) -> &BaseMppExec<'a> {
        &self.base
    }

    fn base_mut(&mut self) -> &mut BaseMppExec<'a> {
        &mut self.base
    }

    /// Go `topNExec.open`: the whole input runs through the heap, every
    /// consumed row counted as this executor's.
    fn open(&mut self) -> Result<(), MppExecError> {
        self.base.children[0].open()?;
        if self.dummy {
            return Ok(());
        }
        let mut candidates = Vec::new();
        loop {
            let chk = match self.base.children[0].next()? {
                Some(chk) if !chk.is_empty() => chk,
                _ => break,
            };
            self.base.exec_summary.update_only_rows(chk.len());
            for row in chk {
                let keys = self.spec.evaluate(&row)?;
                candidates.push((row, keys));
            }
        }
        // Go `topNHeap.totalCount`, then `sort.Sort(&e.heap.topNSorter)`.
        self.rows = crate::go_topn_heap_finish(&self.spec.keys, candidates, self.spec.limit)
            .into_iter()
            .map(|(row, _)| row)
            .collect();
        Ok(())
    }

    /// Go `topNExec.next`: up to a chunk of the sorted heap per call.
    fn next(&mut self) -> Result<Option<Chunk>, MppExecError> {
        if self.dummy {
            return self.base.children[0].next();
        }
        let mut chk = Vec::with_capacity(DEFAULT_BATCH_SIZE);
        while !is_full(&chk) && self.idx < self.topn && (self.idx as usize) < self.rows.len() {
            chk.push(std::mem::take(&mut self.rows[self.idx as usize]));
            self.idx += 1;
        }
        Ok(Some(chk))
    }
}

/// Go `aggExec`.
pub(crate) struct AggExec<'a> {
    pub(crate) base: BaseMppExec<'a>,
    pub(crate) aggregator: Option<RegionAggregator>,
    /// Go `len(aggExprs)`: the leading output columns the aggregates fill.
    pub(crate) agg_exprs_len: usize,
    pub(crate) processed: bool,
}

impl<'a> AggExec<'a> {
    /// Go `aggExec.processAllRows`: every child row into its group, then one
    /// chunk of every group's partial result followed by its group key.
    fn process_all_rows(&mut self) -> Result<Option<Chunk>, MppExecError> {
        let mut aggregator = self
            .aggregator
            .take()
            .expect("aggExec processes its rows once");
        loop {
            let chk = match self.base.children[0].next()? {
                Some(chk) if !chk.is_empty() => chk,
                _ => break,
            };
            for row in &chk {
                aggregator.update(row)?;
            }
        }
        let mut chk = aggregator.finish();
        use tidb_exprctx::Columns;
        for row in &mut chk {
            for i in 0..self.agg_exprs_len {
                let field_type = &self.base.field_types[i];
                if field_type.code() == tidb_datatype::FieldTypeCode::LongLong && matches!(row[i], Datum::Decimal(_)) {
                    let zone = self.base.sctx.time_zone();
                    let context = tidb_datatype::ConversionContext::new(
                        self.base.sctx.type_flags(),
                        tidb_datatype::ConversionLocation::from_time_zone(&zone),
                        &tidb_context::IGNORE_CONVERSION_WARNINGS,
                    );
                    let converted = row[i]
                        .convert_to_in_context(field_type, &context, &zone)
                        .map_err(|err| MppExecError::Other(err.to_string()))?;
                    if let Some(err) = converted.error {
                        return Err(CopExecError::from(err).into());
                    }
                    row[i] = converted.value;
                }
            }
        }
        self.base.exec_summary.update_only_rows(chk.len());
        Ok(Some(chk))
    }
}

impl<'a> MppExec<'a> for AggExec<'a> {
    fn base(&self) -> &BaseMppExec<'a> {
        &self.base
    }

    fn base_mut(&mut self) -> &mut BaseMppExec<'a> {
        &mut self.base
    }

    fn open(&mut self) -> Result<(), MppExecError> {
        self.base.children[0].open()
    }

    /// Go `aggExec.next`.
    fn next(&mut self) -> Result<Option<Chunk>, MppExecError> {
        if !self.processed {
            self.processed = true;
            return self.process_all_rows();
        }
        Ok(None)
    }
}

/// Go `selExec`.
pub(crate) struct SelExec<'a> {
    pub(crate) base: BaseMppExec<'a>,
    pub(crate) conditions: Vec<tidb_expr::expression::Expression>,
}

impl<'a> MppExec<'a> for SelExec<'a> {
    fn base(&self) -> &BaseMppExec<'a> {
        &self.base
    }

    fn base_mut(&mut self) -> &mut BaseMppExec<'a> {
        &mut self.base
    }

    fn open(&mut self) -> Result<(), MppExecError> {
        self.base.children[0].open()
    }

    /// Go `selExec.next`: child chunks are filtered into one output chunk
    /// until it is full or the child runs out; every selected row counts.
    fn next(&mut self) -> Result<Option<Chunk>, MppExecError> {
        let mut ret = Vec::with_capacity(DEFAULT_BATCH_SIZE);
        while !is_full(&ret) {
            let chk = match self.base.children[0].next()? {
                Some(chk) if !chk.is_empty() => chk,
                _ => break,
            };
            let types = self.base.children[0].get_field_types();
            let mut input = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(types, chk.len());
            for row in &chk {
                for (index, value) in row.iter().enumerate() {
                    input.append_datum(index, value);
                }
            }
            let selected = tidb_expr::evaluator::vectorized_filter_in_place(
                self.base.sctx.as_ref(),
                true,
                &self.conditions,
                &mut input,
                Vec::new(),
            )
            .map_err(CopExecError::from)?;
            for (row, keep) in chk.into_iter().zip(selected) {
                if keep {
                    ret.push(row);
                    self.base.exec_summary.update_only_rows(1);
                }
            }
        }
        Ok(Some(ret))
    }
}

/// Go `projExec`.
pub(crate) struct ProjExec<'a> {
    pub(crate) base: BaseMppExec<'a>,
    pub(crate) exprs: Vec<tidb_expr::expression::Expression>,
}

impl<'a> MppExec<'a> for ProjExec<'a> {
    fn base(&self) -> &BaseMppExec<'a> {
        &self.base
    }

    fn base_mut(&mut self) -> &mut BaseMppExec<'a> {
        &mut self.base
    }

    fn open(&mut self) -> Result<(), MppExecError> {
        self.base.children[0].open()
    }

    /// Go `projExec.next`: each child row's expressions, the child's rows
    /// counted.
    fn next(&mut self) -> Result<Option<Chunk>, MppExecError> {
        let chk = match self.base.children[0].next()? {
            Some(chk) if !chk.is_empty() => chk,
            _ => return Ok(None),
        };
        self.base.exec_summary.update_only_rows(chk.len());
        let mut new_chunk = Vec::with_capacity(chk.len());
        for row in &chk {
            let row = tidb_chunk::mutrow::MutRow::mut_row_from_datums(row);
            let mut new_row = Vec::with_capacity(self.exprs.len());
            for expr in &self.exprs {
                new_row.push(
                    expr.eval(self.base.sctx.as_ref(), row.to_row())
                        .map_err(CopExecError::from)?,
                );
            }
            new_chunk.push(new_row);
        }
        Ok(Some(new_chunk))
    }
}

/// Go `exchSenderExec`: sends its child's rows through a tunnel to each
/// target task (all of them to each, or each row to one by its hash).
pub(crate) struct ExchSenderExec<'a> {
    pub(crate) base: BaseMppExec<'a>,
    pub(crate) tunnels: Vec<Arc<crate::mpp_task::ExchangerTunnel>>,
    pub(crate) output_offsets: Vec<u32>,
    pub(crate) exchange_tp: tipb::ExchangeType,
    pub(crate) hash_key_offsets: Vec<usize>,
    pub(crate) hash_key_types: Vec<FieldType>,
}

impl ExchSenderExec<'_> {
    /// Go `toTiPBChunk`: the rows' output columns, datum-encoded in the
    /// request's zone.
    fn to_tipb_chunk(&self, chk: &[Row]) -> Result<Vec<tipb::Chunk>, String> {
        let rows: Vec<Row> = chk
            .iter()
            .map(|row| self.output_offsets.iter().map(|&offset| row[offset as usize].clone()).collect())
            .collect();
        let mut chunks = Vec::new();
        crate::use_default_encoding(&rows, &self.base.sctx, &mut chunks)?;
        Ok(chunks)
    }

    fn send_err(&self, err: String) {
        for tunnel in &self.tunnels {
            tunnel.send_err(err.clone());
        }
    }

    /// The loop of Go's `next`, before its deferred close.
    fn run(&mut self) {
        loop {
            let chk = match self.base.children[0].next() {
                Err(err) => {
                    self.send_err(err.to_string());
                    return;
                }
                Ok(chk) => match chk {
                    Some(chk) if !chk.is_empty() => chk,
                    _ => return,
                },
            };
            self.base.exec_summary.update_only_rows(chk.len());
            if self.exchange_tp == tipb::ExchangeType::Hash {
                let mut target_chunks: Vec<Chunk> = vec![Vec::new(); self.tunnels.len()];
                for row in chk {
                    // use hash values to get unique uint64 to mod.
                    // collect all the hash key datum.
                    let mut hash_vals = tidb_codec::Fnv64::default();
                    let hashed = tidb_chunk::mutrow::MutRow::mut_row_from_datums(&row);
                    if let Err(err) = tidb_codec::hash_chunk_row(
                        &mut hash_vals,
                        hashed.to_row(),
                        &self.hash_key_types,
                        &self.hash_key_offsets,
                    ) {
                        self.send_err(err.to_string());
                        return;
                    }
                    let hash_key = hash_vals.sum64() % self.tunnels.len() as u64;
                    target_chunks[hash_key as usize].push(row);
                }
                for (i, tunnel) in self.tunnels.iter().enumerate() {
                    if !target_chunks[i].is_empty() {
                        match self.to_tipb_chunk(&target_chunks[i]) {
                            Ok(tipb_chunks) => tipb_chunks.into_iter().for_each(|chunk| tunnel.send_chunk(chunk)),
                            Err(err) => {
                                self.send_err(err);
                                return;
                            }
                        }
                    }
                }
            } else {
                for tunnel in &self.tunnels {
                    match self.to_tipb_chunk(&chk) {
                        Ok(tipb_chunks) => tipb_chunks.into_iter().for_each(|chunk| tunnel.send_chunk(chunk)),
                        Err(err) => {
                            self.send_err(err);
                            return;
                        }
                    }
                }
            }
        }
    }
}

impl<'a> MppExec<'a> for ExchSenderExec<'a> {
    fn base(&self) -> &BaseMppExec<'a> {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseMppExec<'a> {
        &mut self.base
    }
    fn open(&mut self) -> Result<(), MppExecError> {
        self.base.children[0].open()
    }
    /// Go `exchSenderExec.next`: sends every chunk, then (Go's defer) waits
    /// for each tunnel's receiver to connect, closes the tunnels and stops.
    fn next(&mut self) -> Result<Option<Chunk>, MppExecError> {
        self.run();
        for tunnel in &self.tunnels {
            tunnel.wait_connected();
            tunnel.close();
        }
        self.stop().unwrap_or_else(|err| panic!("{err:?}"));
        Ok(None)
    }
}

/// Go `exchRecvExec`: the rows every sender task of the receiver sent this
/// task, received once.
pub(crate) struct ExchRecvExec<'a> {
    pub(crate) base: BaseMppExec<'a>,
    pub(crate) exchange_receiver: tipb::ExchangeReceiver,
    pub(crate) mpp_ctx: Arc<crate::mpp_task::MppCtx>,
    pub(crate) chk: Option<Chunk>,
    pub(crate) inited: bool,
}

impl ExchRecvExec<'_> {
    /// Go `init`: one tunnel worker per sender task, all awaited.
    fn init(&mut self) -> Result<(), MppExecError> {
        let mut server_metas = Vec::with_capacity(self.exchange_receiver.encoded_task_meta.len());
        for encoded_meta in &self.exchange_receiver.encoded_task_meta {
            use prost::Message;
            let meta = tidb_proto::mpp::TaskMeta::decode(encoded_meta.as_slice())
                .map_err(|err| MppExecError::Other(err.to_string()))?;
            server_metas.push(meta);
        }
        let field_types = &self.base.field_types;
        let handler = &self.mpp_ctx.task_handler;
        // for receiver: open conn worker for every receive meta.
        let results: Vec<Result<Chunk, String>> = tidb_goruntime::thread::scope(|scope| {
            let workers: Vec<_> = server_metas
                .into_iter()
                .map(|meta| scope.spawn(move || run_tunnel_worker(handler, &meta, field_types)))
                .collect();
            workers.into_iter().map(|worker| worker.join().unwrap_or_else(|_| Err("tunnel worker panicked".to_owned()))).collect()
        });
        let mut chk = Vec::new();
        let mut err = None;
        for result in results {
            match result {
                Ok(rows) => chk.extend(rows),
                Err(e) => err = Some(e),
            }
        }
        self.chk = Some(chk);
        err.map_or(Ok(()), |err| Err(MppExecError::Other(err)))
    }
}

/// Go `EstablishConnAndReceiveData` and `runTunnelWorker`: the rows the
/// sender task `meta` sends `h`'s task.
fn run_tunnel_worker(
    h: &crate::mpp_task::MppTaskHandler,
    meta: &tidb_proto::mpp::TaskMeta,
    field_types: &[FieldType],
) -> Result<Chunk, String> {
    let req = tidb_proto::mpp::EstablishMppConnectionRequest {
        receiver_meta: Some(h.meta.clone()),
        sender_meta: Some(meta.clone()),
        ..Default::default()
    };
    let resp = h.rpc_client.establish_mpp_conn(&meta.address, req)?;
    let mut rows = Vec::new();
    for mpp_data in resp {
        if let Some(error) = mpp_data.error {
            return Err(error.msg);
        }
        use prost::Message;
        let select_resp = tipb::SelectResponse::decode(mpp_data.data.as_slice()).map_err(|err| err.to_string())?;
        for tipb_chunk in select_resp.chunks {
            rows.extend(pb_chunk_to_chunk(&tipb_chunk, field_types)?);
        }
    }
    Ok(rows)
}

/// Go `pbChunkToChunk`: a datum-encoded chunk's rows, decoded in the
/// system location.
fn pb_chunk_to_chunk(pb_chk: &tipb::Chunk, field_types: &[FieldType]) -> Result<Chunk, String> {
    let mut rows_data = pb_chk.rows_data.as_deref().unwrap_or_default();
    let mut rows = Vec::new();
    while !rows_data.is_empty() {
        let mut row = Vec::with_capacity(field_types.len());
        for field_type in field_types {
            let (rest, datum) =
                tidb_codec::decode_one_typed_in_timezone(rows_data, field_type, Some(&SessionTimeZone::Local))
                    .map_err(|err| err.to_string())?;
            rows_data = rest;
            row.push(datum);
        }
        rows.push(row);
    }
    Ok(rows)
}

impl<'a> MppExec<'a> for ExchRecvExec<'a> {
    fn base(&self) -> &BaseMppExec<'a> {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseMppExec<'a> {
        &mut self.base
    }
    fn open(&mut self) -> Result<(), MppExecError> {
        Ok(())
    }
    fn next(&mut self) -> Result<Option<Chunk>, MppExecError> {
        if !self.inited {
            self.inited = true;
            self.init()?;
        }
        let chk = self.chk.take();
        if let Some(chk) = &chk {
            self.base.exec_summary.update_only_rows(chk.len());
        }
        Ok(chk)
    }
}

/// Go `joinExec`: a hash join on the first key pair (the mock store's join
/// ignores other conditions), probing row by row and handing each joined
/// row up as its own chunk.
pub(crate) struct JoinExec<'a> {
    pub(crate) base: BaseMppExec<'a>,
    pub(crate) join_type: tipb::JoinType,
    pub(crate) hash_map: std::collections::HashMap<Vec<u8>, Vec<Row>>,
    /// Go `buildKey.Index` / `probeKey.Index`.
    pub(crate) build_key: usize,
    pub(crate) probe_key: usize,
    /// Go `buildSideIdx`: the build child's index in `base.children`.
    pub(crate) build_side_idx: usize,
    pub(crate) idx: usize,
    pub(crate) reserved_rows: Vec<Row>,
    pub(crate) default_inner: Row,
    pub(crate) inited: bool,
    /// Go `comKeyTp`: aligns the types of the join keys.
    pub(crate) com_key_tp: FieldType,
}

impl JoinExec<'_> {
    fn probe_side_idx(&self) -> usize {
        1 - self.build_side_idx
    }

    /// Go `getHashKey`.
    fn get_hash_key(&self, key_col: &Datum) -> Result<Vec<u8>, MppExecError> {
        use tidb_exprctx::Columns;
        let zone = self.base.sctx.time_zone();
        let context = tidb_datatype::ConversionContext::new(
            self.base.sctx.type_flags(),
            tidb_datatype::ConversionLocation::from_time_zone(&zone),
            &tidb_context::IGNORE_CONVERSION_WARNINGS,
        );
        let converted = key_col
            .convert_to_in_context(&self.com_key_tp, &context, &zone)
            .map_err(|err| MppExecError::Other(err.to_string()))?;
        if let Some(err) = converted.error {
            return Err(CopExecError::from(err).into());
        }
        converted.value.sql_bytes().map_err(|err| MppExecError::Other(err.to_string()))
    }

    /// Go `buildHashTable`.
    fn build_hash_table(&mut self) -> Result<(), MppExecError> {
        loop {
            let chk = self.base.children[self.build_side_idx].next()?;
            let Some(chk) = chk.filter(|chk| !chk.is_empty()) else {
                return Ok(());
            };
            for row in chk {
                let key = self.get_hash_key(&row[self.build_key])?;
                self.hash_map.entry(key).or_default().push(row);
            }
        }
    }

    /// Go `fetchRows`: `true` at the probe side's end.
    fn fetch_rows(&mut self) -> Result<bool, MppExecError> {
        let probe = self.probe_side_idx();
        let chk = self.base.children[probe].next()?;
        let Some(chk) = chk.filter(|chk| !chk.is_empty()) else {
            return Ok(true);
        };
        self.idx = 0;
        self.reserved_rows = Vec::new();
        for row in chk {
            let key = self.get_hash_key(&row[self.probe_key])?;
            if let Some(row_set) = self.hash_map.get(&key) {
                for matched in row_set {
                    let new_row: Row = if self.build_side_idx == 0 {
                        matched.iter().chain(&row).cloned().collect()
                    } else {
                        row.iter().chain(matched).cloned().collect()
                    };
                    self.reserved_rows.push(new_row);
                }
            } else if self.join_type == tipb::JoinType::TypeLeftOuterJoin {
                self.reserved_rows.push(row.iter().chain(&self.default_inner).cloned().collect());
            } else if self.join_type == tipb::JoinType::TypeRightOuterJoin {
                self.reserved_rows.push(self.default_inner.iter().chain(&row).cloned().collect());
            }
        }
        Ok(false)
    }
}

impl<'a> MppExec<'a> for JoinExec<'a> {
    fn base(&self) -> &BaseMppExec<'a> {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseMppExec<'a> {
        &mut self.base
    }
    fn open(&mut self) -> Result<(), MppExecError> {
        self.base.children[self.build_side_idx].open()?;
        let probe = self.probe_side_idx();
        self.base.children[probe].open()
    }
    fn stop(&mut self) -> Result<(), MppExecError> {
        self.base.children[self.build_side_idx].stop()?;
        let probe = self.probe_side_idx();
        self.base.children[probe].stop()
    }
    fn next(&mut self) -> Result<Option<Chunk>, MppExecError> {
        if !self.inited {
            self.inited = true;
            self.build_hash_table()?;
        }
        loop {
            if self.idx < self.reserved_rows.len() {
                let row = self.reserved_rows[self.idx].clone();
                self.idx += 1;
                self.base.exec_summary.update_only_rows(1);
                return Ok(Some(vec![row]));
            }
            if self.fetch_rows()? {
                return Ok(None);
            }
        }
    }
}
