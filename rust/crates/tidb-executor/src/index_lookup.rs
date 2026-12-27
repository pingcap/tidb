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

//! Go `IndexLookUpExecutor` (`pkg/executor/distsql.go`) over the `kv.TiKV`
//! store: an index worker reads the index plans' handles in batches and, for
//! each batch, hands a `lookupTableTask` to a table worker -- a table read
//! over the batch's handles -- and to the result channel, which `Next` drains
//! in index order.

mod worker_pool;

use self::worker_pool::LookupWorkerPool;
use std::sync::atomic::{AtomicBool, Ordering};
use tidb_goruntime::chan::{bounded, Receiver, Sender};
use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_datatype::{Datum, FieldType};
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::column::Column;
use tidb_expr::schema::Schema;
use tidb_planner_core_operator_physicalop::{PhysicalIndexLookUpReader, PhysicalPlan, PushedDownLimit};
use tidb_kv::Handle;

/// Go `size.SizeOfInterface` (a `kv.Handle`), `unsafe.Sizeof(chunk.Row{})`
/// and `size.SizeOfInt`.
const SIZEOF_INTERFACE: usize = 16;
const SIZEOF_CHUNK_ROW: usize = 16;
const SIZEOF_INT: usize = 8;

/// Go `cap` of a slice of `cap` elements after `append` makes its length
/// `len`.
fn go_append_cap(len: usize, cap: usize, element_size: usize) -> usize {
    if len <= cap {
        return cap;
    }
    tidb_goruntime::go_runtime::go_64_next_slice_capacity_for_element(
        len,
        cap,
        element_size,
        tidb_goruntime::go_runtime::GoSliceElementLayout::PointerBearing,
    )
}

/// Go `LookupTableTaskChannelSize`.
const LOOKUP_TABLE_TASK_CHANNEL_SIZE: usize = 50;

/// Go `getHandleType`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum GetHandleType {
    FromIndex,
    FromTable,
}

/// What both workers read of the executor (Go reads its fields through `w.idxLookup`).
struct Shared {
    ctx: crate::StmtContext,
    client: Arc<dyn tidb_kv::Client>,
    /// Go `tblPlans`.
    table_plans: Vec<PhysicalPlan>,
    /// Go `getPhysicalPlanIDs(e.tblPlans)`.
    table_plan_ids: Arc<[isize]>,
    /// Go `e.table`'s metadata.
    table_info: tidb_model::GoShared<tidb_model::TableInfo>,
    /// Go `primaryKeyIndex`, as the key codec reads it.
    primary_key_index: Option<tidb_tablecodec::IndexInfo>,
    /// The table as the key codec reads it.
    codec_table_info: tidb_tablecodec::TableInfo,
    /// Go `handleCols`.
    handle_cols: Vec<Column>,
    /// Go `handleIdx`: the handle columns' offsets in a table row.
    handle_idx: Vec<usize>,
    /// Go `needPartitionHandle(getHandleFromIndex)` / `(getHandleFromTable)`.
    partition_handle_from_index: bool,
    partition_handle_from_table: bool,
    /// Go `keepOrder`.
    keep_order: bool,
    /// Go `startTS`.
    start_ts: u64,
    /// Go `columns`, which each task's table reader decodes.
    columns: Arc<[tidb_model::GoShared<tidb_model::ColumnInfo>]>,
    /// Go `getPhysicalTableID(e.table)`.
    physical_table_id: i64,
    /// Go `avgRowSize`.
    avg_row_size: f64,
    /// Go `e.finished`.
    finished: AtomicBool,
    /// Go `idxPlans[0].ID()` and its cop tasks' count and rows, which the
    /// index usage report reads.
    index_scan_plan_id: isize,
    /// Go `memTracker` (`NewTracker(e.ID(), -1)`), which each table task's
    /// tracker hangs under.
    mem_tracker: Arc<tidb_memory::Tracker>,
    /// The table reader a task builds: its shape, which `TryNewCacheChunk`
    /// allocates by.
    table_reader_meta: ExecutorMeta,
    /// Go `e.stats` (`initRuntimeStats`), when the statement collects them.
    stats: Option<crate::index_lookup_stats::IndexLookUpStatsHandle>,
    /// Go `index`.
    index: tidb_model::GoShared<tidb_model::IndexInfo>,
    /// Go `checkIndexValue`: an `ADMIN CHECK` lookup compares each index row
    /// with its table row instead of returning rows.
    check_index_value: Option<CheckIndexValue>,
}

/// Go `checkIndexValue` (`distsql.go`).
pub(crate) struct CheckIndexValue {
    /// Go `idxColTps`: the index request's row types.
    pub(crate) idx_col_tps: Vec<FieldType>,
    /// Go `idxTblCols`: the table columns of the index's columns.
    pub(crate) idx_tbl_cols: Vec<tidb_model::GoShared<tidb_model::ColumnInfo>>,
}

/// Go `lookupTableTask` as the table worker answers it: the rows of the
/// task's handles, in index order when the read keeps order.
struct TaskRows {
    chunks: Vec<Chunk>,
    /// `(chunk, row)` of each row, in the order `Next` returns them.
    order: Vec<(usize, usize)>,
    /// Go `memUsage` / `memTracker`: what the task charged, released when
    /// the next task replaces it.
    mem_usage: i64,
    mem_tracker: Arc<tidb_memory::Tracker>,
}

/// Go `lookupTableTask` as the index worker hands it to a table worker.
struct LookupTask {
    /// Go `id`.
    id: i64,
    handles: Vec<Handle>,
    /// Go `cap(task.handles)`.
    handles_cap: usize,
    /// The partition the task's handles belong to, when the index worker
    /// reads one partition a key-range group.
    partition: Option<i64>,
    /// Go `idxRows`: under `checkIndexValue`, the index rows of `handles`.
    idx_rows: Option<Chunk>,
    done: Sender<Result<TaskRows, ExecError>>,
}

/// One task on the result channel: Go `lookupTableTask.doneCh`, with the
/// task's `adaptiveLimitReservation` and `len(task.handles)`.
struct TaskDone {
    rows: Receiver<Result<TaskRows, ExecError>>,
    /// Go `adaptiveLimitReservation`: the admitted handles this task owns. It
    /// must be completed or aborted, then cleared, on every exit path.
    adaptive_limit_reservation: usize,
    handles: usize,
}

impl From<Receiver<Result<TaskRows, ExecError>>> for TaskDone {
    fn from(rows: Receiver<Result<TaskRows, ExecError>>) -> Self {
        Self { rows, adaptive_limit_reservation: 0, handles: 0 }
    }
}

/// Go `resultCurr`: the task `Next` reads its rows from.
struct ResultTask {
    rows: TaskRows,
    /// Go `task.cursor`.
    cursor: usize,
    adaptive_limit_reservation: usize,
    handles: usize,
}

/// Go `lookupTableTask.abortAdaptiveLimitReservation`.
fn abort_adaptive_limit_reservation(
    controller: Option<&tidb_executor_internal_exec::adaptive_limit_controller::AdaptiveLimitController>,
    reservation: &mut usize,
) {
    let taken = std::mem::take(reservation);
    if let Some(controller) = controller {
        if taken > 0 {
            controller.abort_lookup(taken);
        }
    }
}

/// The index worker publishes tasks in index order. Only tasks that carry
/// unresolved handles need to be submitted to the lookup worker pool.
struct LookupTaskSender {
    results: Sender<TaskDone>,
    workers: Arc<LookupWorkerPool>,
    shared: Arc<Shared>,
    table_request: Arc<crate::cop_reader::PreparedTableReadDag>,
}

impl LookupTaskSender {
    fn submit_table(&self, task: LookupTask) {
        let shared = Arc::clone(&self.shared);
        let request = Arc::clone(&self.table_request);
        let job = move || {
            if shared.finished.load(Ordering::Acquire) {
                return;
            }
            let started = std::time::Instant::now();
            let done = task.done.clone();
            let log = |panic: &(dyn std::any::Any + Send)| {
                tidb_logutil::bg_logger().warn(
                    "TableWorker in IndexLookUpExecutor panicked",
                    &tidb_driver_error::panic_recovery::panic_fields("recover", panic),
                );
            };
            let rows = tidb_driver_error::panic_recovery::recover_and_log(log, || {
                execute_table_task(&shared, &request, task)
            });
            if let (Some(stats), Ok(rows)) = (shared.stats.as_ref(), rows.as_ref()) {
                stats
                    .table_task_recorder()
                    .record_table_task(started, rows.order.len());
            }
            let _ = done.send(rows);
        };
        self.workers.submit(job);
    }

    fn dispatch(&self, task: LookupTask, done: TaskDone) -> Result<(), tidb_goruntime::chan::SendError<TaskDone>> {
        self.submit_table(task);
        self.publish(done)
    }

    fn publish(&self, task: TaskDone) -> Result<(), tidb_goruntime::chan::SendError<TaskDone>> {
        match self.results.try_send(task) {
            Ok(()) => Ok(()),
            Err(tidb_goruntime::chan::TrySendError::Disconnected(task)) => Err(tidb_goruntime::chan::SendError(task)),
            Err(tidb_goruntime::chan::TrySendError::Full(task)) => {
                // The reader may be waiting on a table job in this worker's
                // queue. Complete an earlier FIFO job before waiting for room.
                self.workers.run_one_queued_job();
                self.results.send(task)
            }
        }
    }
}

/// Go `IndexLookUpExecutor`.
pub struct IndexLookUpExecutor {
    meta: ExecutorMeta,
    shared: Arc<Shared>,
    /// Go `idxPlans`.
    index_plans: Vec<PhysicalPlan>,
    /// Go `idxPlanUnNatureOrders` (`FlattenTreePushDownPlan`).
    index_plans_un_nature_orders: std::collections::BTreeMap<usize, usize>,
    /// Go `indexLookUpPushDown`: the index request looks the rows up in
    /// TiKV itself, answering the handles it could not as index rows.
    index_look_up_push_down: bool,
    /// Go `getPhysicalPlanIDs(e.idxPlans)` and `getIndexPlanRootID()`.
    index_plan_ids: Arc<[isize]>,
    index_root_plan_id: isize,
    /// Go `index.ID`.
    index_id: i64,
    /// Go `prunedPartitions` (`partitionTableMode`), else the table's id.
    table_ids: Vec<i64>,
    /// Go `partitionTableMode`.
    partition_table_mode: bool,
    /// Go `partitionIDMap`: a global index's pruned partitions.
    partition_id_map: std::collections::BTreeSet<i64>,
    /// Go `partitionRangeMap`: an index join task's ranges of each partition.
    partition_range_map: Option<std::collections::HashMap<i64, Vec<tidb_ranger::types::Range>>>,
    /// Go `ranges`.
    ranges: Vec<tidb_ranger::types::Range>,
    /// Go `is.GroupByColIdxs`: the columns whose values group `ranges` into
    /// `groupedRanges`.
    group_by_col_idxs: Vec<usize>,
    /// Go `NullsHighColIdxs`; see [`PhysicalIndexScan::nulls_high_col_idxs`](tidb_planner_core_operator_physicalop::PhysicalIndexScan::nulls_high_col_idxs).
    nulls_high_col_idxs: Vec<usize>,
    /// Go `groupedRanges`: the scan's `GroupedRanges`.
    grouped_ranges: Vec<Vec<tidb_ranger::types::Range>>,
    /// Go `corColInAccess`'s `rebuildIndexRanges`.
    range_rebuild: Option<crate::access_path::RangeRebuilder>,
    desc: bool,
    /// Go `byItems`, over the index request's output.
    by_items: Vec<tidb_expression_aggregation::ByItems>,
    /// Go `dagPB.OutputOffsets` (`buildIndexScanOutputOffsets`).
    index_output_offsets: Vec<u32>,
    /// Go `getRetTpsForIndexReader()`.
    index_types: Vec<FieldType>,
    /// Go `PushedLimit`.
    pushed_limit: Option<PushedDownLimit>,
    /// Go `indexLookupSize` / `indexLookupConcurrency`.
    index_lookup_size: usize,
    index_lookup_concurrency: usize,
    /// Go `indexPaging` and `idxPlans[0].StatsCount()` (`calculateBatchSize`).
    index_paging: bool,
    est_rows: usize,
    /// Go `idxNetDataSize`.
    idx_net_data_size: f64,
    /// Go `StmtCtx.MemTracker`, which `memTracker` attaches to on `Open`.
    stmt_mem_tracker: Arc<tidb_memory::Tracker>,
    /// Go `groupedKVRanges` (`buildTableKeyRanges`).
    kv_ranges: Vec<Vec<tidb_kv::KeyRange>>,
    /// Go `resultCh`, `resultCurr` and its cursor.
    result_ch: Option<Receiver<TaskDone>>,
    result_curr: Option<ResultTask>,
    /// Go `adaptiveLimitController`: shared with the owning `LimitExec` and
    /// set only for an eligible reader. The `LimitExec` controls its
    /// lifecycle.
    adaptive_limit_controller: Option<Arc<tidb_executor_internal_exec::adaptive_limit_controller::AdaptiveLimitController>>,
    /// Go `reportAdaptiveLimitStats`: only a direct IndexLookUp reports the
    /// adaptive snapshot here; an IndexJoin reports the shared snapshot
    /// through its own runtime stats.
    report_adaptive_limit_stats: bool,
    /// Go `cancelFunc` of `workerCtx`, which an index worker waiting for
    /// adaptive admission listens on.
    worker_cancel: Option<tidb_gocontext::CancelFunc>,
    /// Go `pool`, present between the first Next and Close.
    workers: Option<Arc<LookupWorkerPool>>,
    /// Go `dummy`: not a real reader, only the KV ranges a union scan reads
    /// the cached or temporary table's rows over (`setDummy`).
    dummy: bool,
}

impl IndexLookUpExecutor {
    /// Go `buildIndexLookUpReader` for a `kv.TiKV` lookup:
    /// `buildNoRangeIndexLookUpReader`, then, for a dynamically pruned
    /// partitioned table, its partitions -- a `TableDualExec` when none
    /// survive.
    ///
    /// # Errors
    /// A lookup without an index or table scan, a store without a client,
    /// or a failed partition pruning.
    pub fn build(
        meta: ExecutorMeta,
        ctx: &crate::StmtContext,
        is: &tidb_infoschema::SessionExtendedInfoSchema,
        v: &PhysicalIndexLookUpReader,
    ) -> Result<Box<dyn Executor>, ExecError> {
        let dual = meta.clone();
        Ok(match Self::build_no_range(meta, ctx, is, v)? {
            Some(lookup) => Box::new(lookup),
            None => Box::new(crate::table_dual::TableDualExec::new(dual, 0)),
        })
    }

    /// Go `buildNoRangeIndexLookUpReader` and `buildIndexLookUpReader`'s
    /// partition pruning: the lookup, or `None` when no partition survives.
    ///
    /// # Errors
    /// As [`Self::build`].
    pub(crate) fn build_no_range(
        meta: ExecutorMeta,
        ctx: &crate::StmtContext,
        is: &tidb_infoschema::SessionExtendedInfoSchema,
        v: &PhysicalIndexLookUpReader,
    ) -> Result<Option<Self>, ExecError> {
        Self::build_no_range_with_pruning(meta, ctx, is, v, true)
    }

    /// Go `buildNoRangeIndexLookUpReader` alone, as `buildCheckTable` builds
    /// its lookups: no partition pruning, whose reader has no
    /// `PhysPlanPartInfo`.
    ///
    /// # Errors
    /// As [`Self::build`].
    pub(crate) fn build_no_range_index_look_up_reader(
        meta: ExecutorMeta,
        ctx: &crate::StmtContext,
        is: &tidb_infoschema::SessionExtendedInfoSchema,
        v: &PhysicalIndexLookUpReader,
    ) -> Result<Self, ExecError> {
        Self::build_no_range_with_pruning(meta, ctx, is, v, false)?
            .ok_or_else(|| ExecError::Internal("an unpruned lookup has a table".into()))
    }

    fn build_no_range_with_pruning(
        meta: ExecutorMeta,
        ctx: &crate::StmtContext,
        is: &tidb_infoschema::SessionExtendedInfoSchema,
        v: &PhysicalIndexLookUpReader,
        prune: bool,
    ) -> Result<Option<Self>, ExecError> {
        let internal = |message: &'static str| ExecError::Internal(message.into());
        // Go `v.IndexPlans`, `v.IndexPlansUnNatureOrders` and `v.TablePlans`.
        let (index_plans, index_plans_un_nature_orders) = v.index_plans();
        let table_plans = v.table_plans();
        let Some(PhysicalPlan::IndexScan(scan)) = index_plans.first().copied() else {
            return Err(internal("the lookup's index plans start with no index scan"));
        };
        let Some(PhysicalPlan::TableScan(ts)) = table_plans.first().copied() else {
            return Err(internal("the lookup's table plans start with no table scan"));
        };
        let store = ctx.txn_store().ok_or_else(|| internal("the index lookup has no store"))?;
        let client = store.client().ok_or_else(|| internal("the store has no coprocessor client"))?;
        let table = is
            .physical_kv_table_by_id(scan.physical_table_id)
            .ok_or_else(|| internal("the index lookup's table is absent from the catalog"))?;
        let mut table_meta = table.meta();
        let stored_index = table_meta.read().indices.iter_deref().find(|index| index.read().id == scan.index_id);
        let (table, index) = match stored_index {
            Some(index) => (table, index),
            // Go builds over the plan's own `ts.Table` and `is.Index`: under
            // EXPLAIN, `GetHypoIndexTableInfo`'s table and one of the
            // session's hypothetical indexes (c09f6278deb).
            None => {
                let hypo = ctx
                    .hypo_indexes()
                    .ok_or_else(|| internal("the index lookup's index is absent from its table"))?;
                let database = is.physical_kv_table_database_by_id(scan.physical_table_id).unwrap_or_default();
                let (hypo_info, indexes) = hypo.table_info_for(&database, &table_meta.read());
                let index = indexes
                    .into_iter()
                    .find(|index| index.id == scan.index_id)
                    .ok_or_else(|| internal("the index lookup's index is absent from its table"))?;
                let index = tidb_model::GoShared::new(index);
                let table = match hypo_info {
                    Some(info) => {
                        let common = tidb_table::table_from_meta::table_from_meta(
                            &info,
                            &tidb_table::table_from_meta::AutoIdSource::Unavailable,
                        )
                        .map_err(|error| ExecError::Internal(error.message.into()))?;
                        table_meta = tidb_model::GoShared::new(info);
                        std::sync::Arc::new(common)
                    }
                    None => table,
                };
                (table, index)
            }
        };
        let table_info = table_meta.read();
        let index_info = index.read();
        // Go: a temporary table's lookup is a dummy; its rows are the union
        // scan's.
        let dummy = table_info.temp_table_type != tidb_model::TempTableType::NONE;
        // Go `ExtraHandleCol` / `CommonHandleCols`, resolved against the
        // table side's schema.
        // Go `tables.FindPrimaryIndex(tbl.Meta())`, as the key codec reads
        // it: only a clustered common handle has one, and only its handle
        // decoding reads the codec's table view, so the others skip it.
        let (handle_cols, primary_key_index, codec_table_info): (Vec<Column>, _, _) = match &v.extra_handle_col {
            Some(column) => (vec![column.clone()], None, tidb_tablecodec::TableInfo::default()),
            None if table.common_handle_offsets().is_empty() => {
                (v.common_handle_cols.clone(), None, tidb_tablecodec::TableInfo::default())
            }
            None => {
                let codec = table.codec_table_info();
                let primary = codec.indices.iter().find(|index| index.primary).cloned();
                (v.common_handle_cols.clone(), primary, codec)
            }
        };
        let handle_idx = handle_cols
            .iter()
            .map(|column| usize::try_from(column.index).map_err(|_| internal("an unresolved handle column")))
            .collect::<Result<Vec<_>, _>>()?;
        // Go `partitionTableMode`: a dynamically pruned partitioned table
        // (not through a global index) reads its pruned partitions.
        let mut table_ids = vec![scan.physical_table_id];
        let mut partition_table_mode = false;
        // A global index keeps its entries of the pruned partitions (Go
        // `partitionIDMap`).
        let mut partition_id_map = std::collections::BTreeSet::new();
        if prune
            && !ctx.static_partition_prune()
            && scan.physical_table_id == table_info.id
            && table_info.get_partition_info().is_some()
        {
            let pids = crate::index_reader::get_partition_ids_after_pruning(is, &table_info, v.plan_part_info.as_deref(), ctx)?;
            if index_info.global {
                partition_id_map = pids.into_iter().collect();
            } else if pids.is_empty() {
                return Ok(None);
            } else {
                table_ids = pids;
                partition_table_mode = true;
            }
        }
        let index_schema = scan.base.base.schema().ok_or_else(|| internal("the index scan has no schema"))?;
        let is_common_handle = !(handle_cols.len() == 1 && handle_cols[0].id == tidb_model::column::EXTRA_HANDLE_ID)
            && table_info.is_common_handle;
        // Go `buildIndexScanOutputOffsets`: the order-by columns, the handle,
        // and the physical table id when the scan needs it.
        let need_extra_output_col = table_info.get_partition_info().is_some()
            && (index_info.global || (!scan.by_items.is_empty() && !ctx.static_partition_prune()));
        let handle_len = if v.common_handle_cols.is_empty() { 1 } else { v.common_handle_cols.len() };
        let mut index_output_offsets = Vec::new();
        let mut index_types: Vec<FieldType> = Vec::new();
        let mut by_items = Vec::new();
        for item in &scan.by_items {
            let tidb_expr::expression::Expression::Column(column) = &item.expr else {
                return Err(internal("Not support non-column in orderBy pushed down"));
            };
            let position = index_schema
                .columns
                .iter()
                .position(|candidate| candidate.id == column.id)
                .ok_or_else(|| internal("Not found order by related columns in indexScan.schema"))?;
            index_output_offsets.push(position as u32);
            let mut key = column.clone();
            key.index = by_items.len() as i64;
            index_types.push(column.ret_type.as_deref().map_or_else(|| FieldType::new(tidb_datatype::FieldTypeCode::Null), FieldType::clone));
            by_items.push(tidb_expression_aggregation::ByItems {
                expr: tidb_expr::expression::Expression::Column(key),
                desc: item.desc,
                nulls_high: item.nulls_high,
            });
        }
        // Go `len(columns)+i`: the handle columns after the index columns,
        // where `InitSchema` appends them, then the physical table id.
        let index_columns = index_info.columns.len();
        index_output_offsets.extend((0..handle_len).map(|i| (index_columns + i) as u32));
        if need_extra_output_col {
            index_output_offsets.push((index_columns + handle_len) as u32);
        }
        if is_common_handle {
            index_types.extend(handle_cols.iter().map(|column| {
                column.ret_type.as_deref().map_or_else(|| FieldType::new(tidb_datatype::FieldTypeCode::Null), FieldType::clone)
            }));
        } else {
            index_types.push(FieldType::new(tidb_datatype::FieldTypeCode::LongLong));
        }
        // Go `needPartitionHandle`.
        let keep_order = scan.keep_order;
        let partition_handle_from_index = index_info.global || (partition_table_mode && keep_order);
        let partition_handle_from_table = (index_info.global || partition_table_mode) && keep_order;
        if partition_handle_from_index {
            index_types.push(FieldType::new(tidb_datatype::FieldTypeCode::LongLong));
        }
        // Go `GetAvgTableRowSize`.
        let avg_table_row_size = v.table_plan.as_ref().map_or(0.0, |plan| {
            plan.cop_avg_row_size(false, crate::builder_utils::enable_chunk_rpc(ctx))
        });
        let index_plan_ids: Arc<[isize]> = index_plans.iter().map(|plan| plan.id() as isize).collect();
        let est_rows = index_plans[0].stats_count().map_or(0, |count| count as usize);
        let table_plan_ids: Arc<[isize]> = table_plans.iter().map(|plan| plan.id() as isize).collect();
        let shared = Shared {
            ctx: ctx.clone(),
            client,
            table_plans: table_plans.iter().copied().cloned().collect(),
            table_plan_ids,
            index: index.clone(),
            check_index_value: None,
            codec_table_info,
            table_info: table_meta.clone(),
            primary_key_index,
            handle_cols,
            handle_idx,
            partition_handle_from_index,
            partition_handle_from_table,
            keep_order,
            start_ts: store.start_ts(),
            columns: ts.columns.as_slice().into(),
            physical_table_id: ts.physical_table_id,
            avg_row_size: avg_table_row_size,
            finished: AtomicBool::new(false),
            index_scan_plan_id: index_plans[0].id() as isize,
            mem_tracker: ctx.statement_memory().operator_tracker(meta.id()),
            // Go `BuildNewBaseExecutorV2(..., e.Schema(), e.getTableRootPlanID())`.
            table_reader_meta: ExecutorMeta::new(
                meta.schema().clone(),
                table_plans.last().map_or(meta.id(), |plan| i64::from(plan.id())),
                meta.init_cap(),
                meta.max_chunk_size(),
            )
            .with_alloc_pool(meta.alloc_pool().cloned()),
            // Go `initRuntimeStats` and `prepareHandleFetch`'s
            // `indexScanBasicStats` of the index plan root.
            stats: ctx.executor_runtime_stats_source().map(|source| {
                let index_root = index_plans.last().map_or(meta.id() as i64, |plan| i64::from(plan.id()));
                crate::index_lookup_stats::IndexLookUpStatsHandle {
                    stats: Arc::new(crate::index_lookup_stats::IndexLookUpRunTimeStats::new(
                        ctx.index_lookup_concurrency(),
                    )),
                    index_scan_basic: (index_root != meta.id() as i64)
                        .then(|| source.basic_runtime_stats(index_root))
                        .flatten(),
                    source: Arc::clone(source),
                    table_root_plan_id: table_plans.last().map_or(meta.id() as i64, |plan| i64::from(plan.id())),
                    plan_id: meta.id() as i64,
                    index_end_recorded: false,
                }
            }),
        };
        Ok(Some(Self {
            index_root_plan_id: *index_plan_ids.last().unwrap_or(&(meta.id() as isize)),
            meta,
            shared: Arc::new(shared),
            index_plans_un_nature_orders,
            index_look_up_push_down: v.index_look_up_push_down,
            index_plans: index_plans.into_iter().cloned().collect(),
            index_plan_ids,
            index_id: index_info.id,
            table_ids,
            partition_table_mode,
            partition_id_map,
            partition_range_map: None,
            ranges: scan.ranges.to_vec(),
            group_by_col_idxs: scan.group_by_col_idxs.clone(),
            nulls_high_col_idxs: scan.nulls_high_col_idxs.clone(),
            grouped_ranges: scan.grouped_ranges.clone(),
            range_rebuild: crate::driver::physical_builder::correlated_index_range_rebuilder(scan, ctx),
            desc: scan.desc,
            by_items,
            index_output_offsets,
            index_types,
            pushed_limit: v.pushed_limit,
            index_lookup_size: ctx.index_lookup_size(),
            index_lookup_concurrency: ctx.index_lookup_concurrency(),
            index_paging: v.paging,
            est_rows,
            idx_net_data_size: avg_table_row_size,
            stmt_mem_tracker: Arc::clone(ctx.statement_memory().stmt_tracker()),
            kv_ranges: Vec::new(),
            result_ch: None,
            result_curr: None,
            adaptive_limit_controller: None,
            report_adaptive_limit_stats: false,
            worker_cancel: None,
            workers: None,
            dummy,
        }))
    }

    /// What Go `IndexLookUpExecutor.Close` records once its stats are
    /// registered.
    fn observe_close_metrics(&self, stats: &crate::index_lookup_stats::IndexLookUpStatsHandle) {
        use tidb_metrics::executor as metrics;
        let index_root = self.index_root_plan_id as i64;
        let (index_scan_cop_tasks, _) = stats.source.get_cop_count_and_rows(index_root);
        let index_scan_cop_tasks = u64::try_from(index_scan_cop_tasks).unwrap_or(0);
        if !self.index_look_up_push_down {
            metrics::INDEX_LOOKUP_INDEX_SCAN_COP_TASKS_NORMAL.inc_by(index_scan_cop_tasks);
            return;
        }
        metrics::INDEX_LOOKUP_INDEX_SCAN_COP_TASKS_WITH_PUSH_DOWN_ENABLED.inc_by(index_scan_cop_tasks);
        let basic = |plan_id| stats.source.runtime_stats_coll().and_then(|coll| coll.get_basic_runtime_stats(plan_id, false));
        if let Some(index_scan) = basic(index_root) {
            metrics::INDEX_LOOKUP_EXECUTOR_WITH_PUSH_DOWN_ENABLED_ROW_NUMBER.observe(index_scan.get_act_rows() as f64);
        }
        if let Some(own) = basic(stats.plan_id) {
            let elapsed = std::time::Duration::from_nanos(u64::try_from(own.get_time()).unwrap_or(0));
            metrics::INDEX_LOOKUP_EXECUTOR_WITH_PUSH_DOWN_ENABLED_DURATION.observe(elapsed.as_secs_f64());
        }
    }

    /// Go `e.index`.
    pub(crate) fn index(&self) -> tidb_hack::go_plain::GoRef<'_, tidb_model::IndexInfo> {
        self.shared.index.read()
    }

    /// Go `buildIndexLookUpChecker`: the lookup an `ADMIN CHECK` runs --
    /// its index request answers every index column and the handle over the
    /// full range, and its table worker compares each table row with its
    /// index row (`checkIndexValue`).
    ///
    /// # Errors
    /// Go `ErrUnknownColumn` when an index column is not the table's.
    pub(crate) fn build_index_look_up_checker(&mut self, v: &PhysicalIndexLookUpReader) -> Result<(), ExecError> {
        let (index_plans, _) = v.index_plans();
        let Some(PhysicalPlan::IndexScan(is)) = index_plans.first().copied() else {
            return Err(ExecError::Internal("the lookup's index plans start with no index scan".into()));
        };
        let Some(PhysicalPlan::TableScan(ts)) = v.table_plans().first().copied() else {
            return Err(ExecError::Internal("the lookup's table plans start with no table scan".into()));
        };
        let shared = Arc::get_mut(&mut self.shared).expect("the checker is built before the lookup runs");
        let is_common_handle = !(shared.handle_cols.len() == 1
            && shared.handle_cols[0].id == tidb_model::column::EXTRA_HANDLE_ID)
            && shared.table_info.read().is_common_handle;
        let mut full_col_len = shared.index.read().columns.len() + v.common_handle_cols.len();
        if !is_common_handle {
            full_col_len += 1;
        }
        if shared.index.read().global {
            full_col_len += 1;
        }
        self.index_output_offsets = (0..full_col_len).map(|i| i as u32).collect();
        shared.handle_idx.clone_from(&ts.handle_idx);
        self.ranges = tidb_ranger::points::full_range();
        // Go: "tps is used to decode the index, we should use the element
        // type of the array if any."
        let mut tps: Vec<FieldType> = is.columns.iter().map(|col| col.read().field_type.array_type()).collect();
        if !is_common_handle {
            tps.push(FieldType::new(tidb_datatype::FieldTypeCode::LongLong));
        }
        if shared.index.read().global {
            tps.push(FieldType::new(tidb_datatype::FieldTypeCode::LongLong));
        }
        // Go `getRetTpsForIndexReader` answers `idxColTps`.
        self.index_types.clone_from(&tps);
        // Go `needPartitionHandle(getHandleFromTable)`: "execute `admin check
        // [table|index]` with global index".
        shared.partition_handle_from_table |= shared.index.read().global;
        // Go `table.FindColumns(e.table.Cols(), colNames, true)`.
        let mut idx_tbl_cols = Vec::with_capacity(is.idx_cols.len());
        for col in is.columns.iter().take(is.idx_cols.len()) {
            let name = col.read().name.lowercase().to_owned();
            let found = shared
                .table_info
                .read()
                .columns
                .iter_deref()
                .find(|table_col| table_col.read().name.lowercase() == name);
            match found {
                Some(table_col) => idx_tbl_cols.push(table_col),
                None => {
                    return Err(ExecError::from(tidb_plannererrors::ERR_UNKNOWN_COLUMN.gen_with_stack(format!(
                        "Unknown column {}",
                        col.read().name.original()
                    ))));
                }
            }
        }
        shared.check_index_value = Some(CheckIndexValue { idx_col_tps: tps, idx_tbl_cols });
        Ok(())
    }

    /// Go `IndexLookUpExecutor.open`: `memTracker` reset and attached again,
    /// and a fresh `finished`.
    fn open_inner(&mut self) -> Result<(), ExecError> {
        self.shared.mem_tracker.reset();
        self.shared.mem_tracker.attach_to(&self.stmt_mem_tracker);
        // Go `open`'s `e.finished = make(chan struct{})`.
        self.shared.finished.store(false, Ordering::Release);
        Ok(())
    }

    /// Go `buildIndexLookUpReaderForIndexJoin`'s `e.groupedKVRanges =
    /// [{PhysicalTableID, kvRange}]` then `e.open(ctx)`.
    ///
    /// # Errors
    /// As [`Executor::open`].
    pub(crate) fn open_with_kv_ranges(&mut self, kv_ranges: Vec<tidb_kv::KeyRange>) -> Result<(), ExecError> {
        self.kv_ranges = vec![kv_ranges];
        self.open_inner()
    }

    /// Go `buildIndexLookUpReaderForIndexJoin` over a dynamically pruned
    /// partitioned table: the task's partitions (`prunedPartitions`, `None`
    /// keeps a global index's table), ranges and per-partition ranges
    /// (`partitionRangeMap`), then `exec.Open`.
    ///
    /// # Errors
    /// As [`Executor::open`].
    pub(crate) fn open_for_index_join(
        &mut self,
        partitions: Option<Vec<i64>>,
        ranges: Vec<tidb_ranger::types::Range>,
        partition_range_map: Option<std::collections::HashMap<i64, Vec<tidb_ranger::types::Range>>>,
    ) -> Result<(), ExecError> {
        if let Some(partitions) = partitions {
            self.table_ids = partitions;
            self.partition_table_mode = true;
        }
        self.ranges = ranges;
        self.range_rebuild = None;
        self.partition_range_map = partition_range_map;
        self.open()
    }

    /// Go `setDummy`.
    pub(crate) fn set_dummy(&mut self) {
        self.dummy = true;
    }

    /// What Go's `buildMemIndexLookUpReader` reads of an open lookup: its
    /// `groupedKVRanges` with each group's physical table, and `columns`.
    pub(crate) fn grouped_kv_ranges_and_columns(
        &self,
    ) -> (Vec<(i64, &[tidb_kv::KeyRange])>, &[tidb_model::GoShared<tidb_model::ColumnInfo>]) {
        let groups = self
            .kv_ranges
            .iter()
            .enumerate()
            .map(|(idx, ranges)| {
                let physical_table_id = if self.partition_table_mode {
                    self.table_ids[idx % self.table_ids.len()]
                } else {
                    self.shared.physical_table_id
                };
                (physical_table_id, ranges.as_slice())
            })
            .collect();
        (groups, &self.shared.columns)
    }

    /// Go `partitionIDMap`, which the union scan above reads.
    pub(crate) fn partition_id_map(&self) -> &std::collections::BTreeSet<i64> {
        &self.partition_id_map
    }

    /// Go `getPhysicalTableID(e.table)` and `e.index.ID`.
    pub(crate) fn physical_table_id_and_index_id(&self) -> (i64, i64) {
        (self.shared.physical_table_id, self.index_id)
    }

    /// Go `buildTableKeyRanges`: one key-range group a range group and
    /// physical table.
    fn build_table_key_ranges(&self) -> Result<Vec<Vec<tidb_kv::KeyRange>>, ExecError> {
        let (ranges, grouped_ranges) = match &self.range_rebuild {
            Some(rebuild) => {
                crate::access_path::rebuild_ranges(rebuild, &self.group_by_col_idxs, &self.nulls_high_col_idxs)?
            }
            None => (self.ranges.clone(), self.grouped_ranges.clone()),
        };
        // Go `groupedRanges`, or the ranges as one group.
        let grouped_ranges = if grouped_ranges.is_empty() { vec![ranges] } else { grouped_ranges };
        let zone = tidb_exprctx::Columns::time_zone(&self.shared.ctx);
        let mut kv_ranges = Vec::with_capacity(grouped_ranges.len() * self.table_ids.len());
        for ranges in &grouped_ranges {
            // Go `buildKeyRanges`: `IndexRangesToKVRangesWithInterruptSignal`
            // per physical table (over its `partitionRangeMap` ranges when it
            // has them), charging `memTracker`.
            for &physical_id in &self.table_ids {
                let ranges = self.partition_range_map.as_ref().and_then(|map| map.get(&physical_id)).unwrap_or(ranges);
                kv_ranges.push(
                    tidb_distsql::index_ranges_to_kv_ranges_with_mem_tracker(
                        Some(&zone),
                        physical_id,
                        self.index_id,
                        ranges,
                        &self.shared.mem_tracker,
                    )
                    .map_err(|error| ExecError::Internal(format!("{error:?}").into()))?,
                );
            }
        }
        Ok(kv_ranges)
    }

    /// Go `calculateBatchSize`.
    fn calculate_batch_size(&self, init_batch_size: usize, max_batch_size: usize) -> usize {
        if self.index_paging {
            return init_batch_size.min(max_batch_size);
        }
        calculate_batch_size(self.est_rows, init_batch_size, max_batch_size)
    }

    /// Go `startWorkers` / `startIndexWorker`.
    fn start_workers(&mut self, init_batch_size: usize) -> Result<(), ExecError> {
        let statement = crate::remote_scan::pushdown_statement_context(&self.shared.ctx);
        let kv_ranges = std::mem::take(&mut self.kv_ranges);
        let plans: Vec<&PhysicalPlan> = self.index_plans.iter().collect();
        let mut dag = crate::builder_utils::construct_dag_req(
            &self.shared.ctx,
            &statement,
            &plans,
            tidb_kv::store_type::StoreType::TiKv,
        )
            .map_err(crate::builder_utils::plan_exec_error)?;
        let mut by_items = self.by_items.clone();
        let mut index_types = self.index_types.clone();
        // Go `tblScanIdxForRewritePartitionID`.
        let mut tbl_scan_idx_for_rewrite_partition_id = None;
        if self.index_look_up_push_down {
            // Go `buildIndexLookUpPushDownDAGReq`: the lookup's index rows
            // are its intermediate channel, the table plan's rows the final
            // output.
            for (&child, &parent) in &self.index_plans_un_nature_orders {
                dag.executors[child].parent_idx = Some(parent as u32);
            }
            let intermediate_output_index = dag
                .executors
                .iter()
                .position(|executor| executor.tp == Some(tidb_proto::tipb::ExecType::TypeIndexLookUp as i32))
                .ok_or_else(|| ExecError::Internal("IndexLookUp executor not found".into()))?;
            dag.intermediate_output_channels = vec![tidb_proto::tipb::IntermediateOutputChannel {
                executor_idx: intermediate_output_index as u32,
                output_offsets: self.index_output_offsets.clone(),
            }];
            let output_len = self.index_plans.last().and_then(|plan| plan.schema()).map_or(0, |schema| schema.len());
            dag.output_offsets = (0..output_len as u32).collect();
            if self.partition_table_mode {
                tbl_scan_idx_for_rewrite_partition_id = Some(
                    dag.executors
                        .iter()
                        .position(|executor| executor.tp == Some(tidb_proto::tipb::ExecType::TypeTableScan as i32))
                        .ok_or_else(|| {
                            ExecError::Internal("cannot find table scan executor in for partition index lookup push down".into())
                        })?,
                );
            }
        } else {
            dag.output_offsets.clone_from(&self.index_output_offsets);
        }
        // Go: one key-range group needs no merge -- its order-by columns
        // leave the request.
        if kv_ranges.len() == 1 {
            dag.output_offsets.drain(..by_items.len());
            index_types.drain(..by_items.len());
            by_items.clear();
        }
        let need_merge = self.shared.keep_order && !by_items.is_empty() && kv_ranges.len() > 1;
        let max_batch_size = self.index_lookup_size;
        // Go `startIndexWorker`: a single lookup worker cannot run the index
        // and table workers at the same time, so it keeps legacy admission.
        let adaptive_limit_controller = if self.index_lookup_concurrency <= 1 {
            None
        } else {
            self.adaptive_limit_controller.clone()
        };
        let batch_size = match &adaptive_limit_controller {
            Some(controller) => controller.suggested_batch_size(max_batch_size),
            None => self.calculate_batch_size(init_batch_size, max_batch_size),
        };
        // Go `e.workerCtx, e.cancelFunc = context.WithCancel(ctx)`.
        let (worker_ctx, worker_cancel) = tidb_gocontext::Context::with_cancel(&tidb_gocontext::Context::background());
        self.worker_cancel = Some(worker_cancel);
        let (result_tx, result_rx) = bounded::<TaskDone>(LOOKUP_TABLE_TASK_CHANNEL_SIZE);
        self.result_ch = Some(result_rx);
        // Go `tableRequest` (`buildTableReq`), rebuilt on `open` for
        // `corColInTblSide`.
        let table_plans: Vec<&PhysicalPlan> = self.shared.table_plans.iter().collect();
        let mut table_request = crate::builder_utils::construct_dag_req(
            &self.shared.ctx,
            &statement,
            &table_plans,
            tidb_kv::store_type::StoreType::TiKv,
        )
            .map_err(crate::builder_utils::plan_exec_error)?;
        table_request.output_offsets = (0..self.meta.schema().columns.len() as u32).collect();
        let workers = LookupWorkerPool::new(self.index_lookup_concurrency, adaptive_limit_controller.is_some());
        let sender = LookupTaskSender {
            results: result_tx,
            workers: Arc::clone(&workers),
            shared: Arc::clone(&self.shared),
            // Encoded once: every table task sends the same bytes.
            table_request: Arc::new(crate::cop_reader::PreparedTableReadDag::new(&table_request).map_err(ExecError::internal)?),
        };
        // Go `startIndexWorker`: the index worker's tracker, which its
        // requests charge (`SetMemTracker(tracker)`).
        let index_mem_tracker = tidb_memory::Tracker::new(tidb_memory::LABEL_FOR_INDEX_WORKER, -1);
        index_mem_tracker.attach_to(&self.shared.mem_tracker);
        let index_worker = IndexWorker {
            shared: Arc::clone(&self.shared),
            meta: self.meta.clone(),
            statement,
            dag,
            kv_ranges,
            table_ids: self.table_ids.clone(),
            index_types,
            by_items,
            need_merge,
            desc: self.desc,
            index_plan_ids: self.index_plan_ids.clone(),
            index_root_plan_id: self.index_root_plan_id,
            idx_net_data_size: self.idx_net_data_size,
            pushed_limit: self.pushed_limit,
            batch_size,
            max_batch_size,
            scanned_keys: 0,
            mem_tracker: index_mem_tracker,
            next_task_id: 0,
            partition_table_mode: self.partition_table_mode,
            index_look_up_push_down: self.index_look_up_push_down,
            tbl_scan_idx_for_rewrite_partition_id,
            ctx: worker_ctx,
            adaptive_limit_controller,
            pending_handles: Vec::new(),
            pending_handles_mem_usage: 0,
        };
        let worker = move || {
            index_worker.run(&sender);
        };
        workers.submit(worker);
        self.workers = Some(workers);
        Ok(())
    }

    /// Go `getResultTask`.
    fn get_result_task(&mut self) -> Result<bool, ExecError> {
        if self.result_curr.as_ref().is_some_and(|task| task.cursor < task.rows.order.len()) {
            return Ok(true);
        }
        self.complete_adaptive_lookup_task();
        let Some(result_ch) = self.result_ch.as_ref() else {
            return Ok(false);
        };
        let start = std::time::Instant::now();
        let Ok(done) = result_ch.recv() else {
            return Ok(false);
        };
        let index_fetched = std::time::Instant::now();
        let TaskDone { rows, mut adaptive_limit_reservation, handles } = done;
        let rows = match rows.recv() {
            Ok(Ok(rows)) => rows,
            Ok(Err(error)) => {
                abort_adaptive_limit_reservation(self.adaptive_limit_controller.as_deref(), &mut adaptive_limit_reservation);
                return Err(error);
            }
            Err(_) => {
                abort_adaptive_limit_reservation(self.adaptive_limit_controller.as_deref(), &mut adaptive_limit_reservation);
                return Err(ExecError::Internal("an index lookup table task ended without its rows".into()));
            }
        };
        // Go: release the memory usage of the last task before handling a
        // new one.
        if let Some(curr) = &self.result_curr {
            curr.rows.mem_tracker.consume(-curr.rows.mem_usage)?;
        }
        // Go `getResultTask`'s `NextWaitIndexScan` / `NextWaitTableLookUpResp`.
        if let Some(stats) = self.shared.stats.as_ref() {
            stats.stats.record_next_wait(index_fetched - start, std::time::Duration::ZERO, index_fetched.elapsed());
        }
        self.result_curr = Some(ResultTask { rows, cursor: 0, adaptive_limit_reservation, handles });
        self.complete_adaptive_lookup_task();
        Ok(true)
    }

    /// Go `completeAdaptiveLookupTask` of `resultCurr`: a fully consumed task
    /// is the smallest reliable lookup-yield sample. A task that is only
    /// built or fetched may never be observed by the LIMIT consumer.
    fn complete_adaptive_lookup_task(&mut self) {
        let (Some(controller), Some(task)) = (self.adaptive_limit_controller.as_deref(), self.result_curr.as_mut()) else {
            return;
        };
        if task.adaptive_limit_reservation == 0 || task.cursor < task.rows.order.len() {
            return;
        }
        controller.complete_lookup(task.adaptive_limit_reservation, task.handles, task.rows.order.len());
        task.adaptive_limit_reservation = 0;
    }

    /// Go `adaptiveLimitIndexLookupEligible` (`builder.go`): merge-sort double
    /// reads create all SelectResults before rolling handle admission,
    /// `PushedLimit` already applies its own index-side offset/count
    /// boundary, pushed-down lookup does not preserve order, and concurrency
    /// 1 cannot run the index and table workers at the same time.
    pub(crate) fn adaptive_limit_eligible(&self) -> bool {
        self.adaptive_limit_controller.is_none()
            && self.pushed_limit.is_none()
            && self.shared.keep_order
            && self.index_lookup_concurrency > 1
            && !self.adaptive_limit_may_need_merge_sort()
            && !self.index_look_up_push_down
    }

    /// Go `adaptiveLimitIndexLookupMayNeedMergeSort`.
    fn adaptive_limit_may_need_merge_sort(&self) -> bool {
        if self.partition_table_mode || !self.grouped_ranges.is_empty() {
            return true;
        }
        if self.by_items.is_empty() {
            return false;
        }
        if self.index_plans.is_empty() {
            return true;
        }
        // Correlated access can rebuild groupedRanges from GroupByColIdxs and
        // NullsHighColIdxs in Open.
        !matches!(self.index_plans[0], PhysicalPlan::IndexScan(_))
            || !self.group_by_col_idxs.is_empty()
            || !self.nulls_high_col_idxs.is_empty()
    }

    /// Go `indexPaging`.
    pub(crate) fn index_paging(&self) -> bool {
        self.index_paging
    }

    /// Sets Go `adaptiveLimitController` and `reportAdaptiveLimitStats`.
    pub(crate) fn set_adaptive_limit_controller(
        &mut self,
        controller: Arc<tidb_executor_internal_exec::adaptive_limit_controller::AdaptiveLimitController>,
        report_stats: bool,
    ) {
        self.adaptive_limit_controller = Some(controller);
        self.report_adaptive_limit_stats = report_stats;
    }
}

/// Go `fetchHandlesRolling`'s window over the ranges of an index read: how
/// many of their requests are open at once.
struct RollingRanges {
    ranges: std::iter::Enumerate<std::vec::IntoIter<Vec<tidb_kv::KeyRange>>>,
    total: usize,
    max_in_flight: usize,
    in_flight: usize,
}

impl RollingRanges {
    fn new(ranges: Vec<Vec<tidb_kv::KeyRange>>, distsql_concurrency: u64) -> Self {
        Self {
            total: ranges.len(),
            ranges: ranges.into_iter().enumerate(),
            // Go `getIndexScanMaxInFlight`.
            max_in_flight: 2 * distsql_concurrency.max(1) as usize,
            in_flight: 0,
        }
    }

    /// Go `fillNewResults`: opens the next ranges until the window is full.
    /// A result costs the workers it starts (`getSelectResultInFlightCost`).
    fn fill<R>(
        &mut self,
        worker: &IndexWorker,
        results: &mut Vec<(R, usize)>,
        open: impl Fn(tidb_distsql::select_response::SelectResponseIter) -> R,
    ) -> Result<(), ExecError> {
        while self.in_flight < self.max_in_flight && !worker.shared.finished.load(Ordering::Acquire) {
            let Some((idx, kv_range)) = self.ranges.next() else {
                break;
            };
            let result = worker.select_result(idx, kv_range, self.total, None, None)?;
            let cost = result.cop_info().map_or(1, |info| info.concurrency + info.extra_concurrency).max(1);
            self.in_flight += cost;
            results.push((open(result), cost));
        }
        Ok(())
    }
}

/// Go `getMergeSortSharedCoprRequestLimiter`: what bounds the cop requests in
/// flight of every partition a merge sort reads.
fn merge_sort_shared_copr_request_limiter(
    need_merge: bool,
    distsql_concurrency: u64,
) -> Option<Arc<tidb_kv::CoprRequestLimiter>> {
    if !need_merge {
        return None;
    }
    tidb_kv::new_copr_request_limiter(2 * distsql_concurrency.max(1) as isize)
}

/// Go `getMergeSortIndexScanConcurrency`: a merge sort's scan of one range
/// keeps its share of the shared limit, so many ranges start few workers.
fn merge_sort_index_scan_concurrency(need_merge: bool, kv_ranges: usize, distsql_concurrency: u64) -> Option<u64> {
    if !need_merge || kv_ranges == 0 {
        return None;
    }
    let base = distsql_concurrency.max(1);
    Some((4 * base / kv_ranges as u64).max(2).min(base))
}

/// Go `CalculateBatchSize`.
fn calculate_batch_size(est_rows: usize, init_batch_size: usize, max_batch_size: usize) -> usize {
    let mut batch_size = init_batch_size.min(max_batch_size);
    if est_rows >= max_batch_size {
        return max_batch_size;
    }
    while batch_size < est_rows {
        batch_size *= 2;
        if batch_size >= max_batch_size {
            return max_batch_size;
        }
    }
    batch_size
}

/// Go `indexWorker`.
struct IndexWorker {
    shared: Arc<Shared>,
    meta: ExecutorMeta,
    statement: tidb_distsql::remote_scan::PushdownStatementContext,
    dag: tidb_proto::tipb::DagRequest,
    kv_ranges: Vec<Vec<tidb_kv::KeyRange>>,
    table_ids: Vec<i64>,
    index_types: Vec<FieldType>,
    by_items: Vec<tidb_expression_aggregation::ByItems>,
    need_merge: bool,
    desc: bool,
    index_plan_ids: Arc<[isize]>,
    index_root_plan_id: isize,
    idx_net_data_size: f64,
    pushed_limit: Option<PushedDownLimit>,
    batch_size: usize,
    max_batch_size: usize,
    scanned_keys: u64,
    /// Go `startIndexWorker`'s tracker.
    mem_tracker: Arc<tidb_memory::Tracker>,
    /// Go `lookupTableTask.id`.
    next_task_id: i64,
    /// Go `partitionTableMode`.
    partition_table_mode: bool,
    /// Go `indexPaging`.
    /// Go `indexLookUpPushDown`.
    index_look_up_push_down: bool,
    /// Go `tblScanIdxForRewritePartitionID`: the pushed lookup's table scan,
    /// whose table id each partition's request rewrites.
    tbl_scan_idx_for_rewrite_partition_id: Option<usize>,
    /// Go `workerCtx`.
    ctx: tidb_gocontext::Context,
    /// Go `adaptiveLimitController`: gates handle extraction into lookup
    /// tasks. The owning `LimitExec` controls its lifecycle; `None` keeps
    /// legacy admission.
    adaptive_limit_controller: Option<Arc<tidb_executor_internal_exec::adaptive_limit_controller::AdaptiveLimitController>>,
    /// Go `pendingHandles`: handles returned beyond the current adaptive
    /// reservation. DistSQL may return more rows than `Chunk.RequiredRows`.
    pending_handles: Vec<Handle>,
    /// Go `pendingHandlesMemUsage`: the pending-handle bytes charged to
    /// `mem_tracker`.
    pending_handles_mem_usage: i64,
}

/// Go `extractedLookupTaskData`'s adaptive fields: the admitted handles an
/// extraction owns until its task is dispatched.
#[derive(Default)]
struct AdaptiveExtraction {
    /// Go `adaptiveLimitReservation`.
    reservation: usize,
}

impl IndexWorker {
    /// Go `startIndexWorker`'s goroutine: the handles of every key range,
    /// one result at a time (or, for a merge, every range merged by the
    /// order-by columns), cut into table tasks.
    fn run(mut self, sender: &LookupTaskSender) {
        let total = self.kv_ranges.len();
        let ranges = std::mem::take(&mut self.kv_ranges);
        let fail = |error: ExecError| {
            // Go `syncErr`: a failed task that carries the error.
            let (done_tx, done_rx) = bounded(1);
            let _ = done_tx.send(Err(error));
            let _ = sender.publish(done_rx.into());
        };
        let log = |panic: &(dyn std::any::Any + Send)| {
            tidb_logutil::bg_logger().warn(
                "indexWorker in IndexLookupExecutor panicked",
                &tidb_driver_error::panic_recovery::panic_fields("recover", panic),
            );
        };
        if self.index_look_up_push_down {
            let outcome =
                tidb_driver_error::panic_recovery::recover_and_log(log, || self.run_push_down(ranges, sender));
            if let Err(error) = outcome {
                fail(error);
            }
            return;
        }
        let outcome = tidb_driver_error::panic_recovery::recover_and_log(log, || if self.need_merge {
            self.fetch_merged_handles(ranges, sender)
        } else {
            let mut results = Vec::with_capacity(total);
            let outcome = self.fetch_handles_rolling(ranges, sender, &mut results);
            // Go `defer entry.Close()`.
            for (mut source, _) in results {
                log_closed_select_result(source.close().map_err(|error| error.error_string()));
            }
            outcome
        });
        if let Err(error) = outcome {
            fail(error);
        }
        self.release_pending_handles();
    }

    /// Go `prepareHandleFetch`: one chunk from the session's allocator for
    /// every result.
    fn prepare_handle_fetch(&self) -> (Chunk, Vec<usize>) {
        let max_chunk_size = self.meta.max_chunk_size();
        let chk = self.meta.new_chunk_with_capacity(&self.index_types, max_chunk_size, max_chunk_size);
        (chk, self.handle_offsets())
    }

    /// Go `fetchHandlesRolling`: the ranges in turn, each read to its end,
    /// with only so many of their requests open ahead of it. `results` keeps
    /// what was opened for the caller to close.
    fn fetch_handles_rolling(
        &mut self,
        ranges: Vec<Vec<tidb_kv::KeyRange>>,
        sender: &LookupTaskSender,
        results: &mut Vec<(SelectResultExec, usize)>,
    ) -> Result<(), ExecError> {
        let (mut chk, handle_offsets) = self.prepare_handle_fetch();
        let meta = self.index_meta();
        let open = |result| SelectResultExec::new(meta.clone(), result);
        let mut rolling = RollingRanges::new(ranges, self.statement.request.dist_sql_concurrency);
        rolling.fill(self, results, open)?;
        let mut idx = 0;
        while idx < results.len() {
            // Go `tableLookUpTask.partitionTable = prunedPartitions[curResultIdx]`.
            let partition = self.partition_table_mode.then(|| self.table_ids[idx % self.table_ids.len()]);
            let (source, cost) = &mut results[idx];
            if !self.fetch_handles(source, partition, &mut chk, &handle_offsets, |task, done| sender.dispatch(task, done))? {
                return Ok(());
            }
            rolling.in_flight -= *cost;
            rolling.fill(self, results, open)?;
            idx += 1;
        }
        Ok(())
    }

    /// Go `startIndexWorker` with `needMerge`: every range's request, open
    /// together and merged by the order-by columns.
    fn fetch_merged_handles(
        &mut self,
        ranges: Vec<Vec<tidb_kv::KeyRange>>,
        sender: &LookupTaskSender,
    ) -> Result<(), ExecError> {
        let total = ranges.len();
        let distsql_concurrency = self.statement.request.dist_sql_concurrency;
        let concurrency = merge_sort_index_scan_concurrency(true, total, distsql_concurrency);
        let limiter = merge_sort_shared_copr_request_limiter(true, distsql_concurrency);
        let mut results: Vec<Box<dyn Executor>> = Vec::with_capacity(total);
        for (idx, kv_range) in ranges.into_iter().enumerate() {
            // Go: `e.finished` closed the executor.
            if self.shared.finished.load(Ordering::Acquire) {
                return Ok(());
            }
            let result = self.select_result(idx, kv_range, total, concurrency, limiter.clone())?;
            results.push(Box::new(SelectResultExec::new(self.index_meta(), result)));
        }
        let mut merged = crate::range_group_merge::SortedSelectResults::new(
            self.index_meta(),
            self.by_items.clone(),
            results,
            self.shared.ctx.clone(),
        )?;
        merged.open()?;
        let partition = self.partition_table_mode.then(|| self.table_ids[0]);
        let (mut chk, handle_offsets) = self.prepare_handle_fetch();
        let outcome =
            self.fetch_handles(&mut merged, partition, &mut chk, &handle_offsets, |task, done| sender.dispatch(task, done));
        // Go `defer results.Close()`.
        log_closed_select_result(merged.close().map_err(|error| error.error_string()));
        outcome.map(|_| ())
    }

    /// The executor shape of one index result's rows.
    fn index_meta(&self) -> ExecutorMeta {
        let columns = self
            .index_types
            .iter()
            .enumerate()
            .map(|(i, ft)| {
                let mut column = Column::new(i as i64, ft.clone());
                column.index = i as i64;
                column
            })
            .collect();
        ExecutorMeta::new(Schema::new(columns), self.meta.id(), self.meta.max_chunk_size(), self.meta.max_chunk_size())
    }

    /// Go `buildIndexSelectResultForRange`.
    fn select_result(
        &self,
        range_idx: usize,
        mut kv_range: Vec<tidb_kv::KeyRange>,
        total_ranges: usize,
        concurrency: Option<u64>,
        copr_request_limiter: Option<Arc<tidb_kv::CoprRequestLimiter>>,
    ) -> Result<tidb_distsql::select_response::SelectResponseIter, ExecError> {
        let mut dag = self.dag.clone();
        if let Some(idx) = self.tbl_scan_idx_for_rewrite_partition_id {
            // Go: the pushed lookup's table scan reads the range's
            // partition, so it encodes the table handle key correctly.
            if let Some(scan) = dag.executors[idx].tbl_scan.as_mut() {
                scan.table_id = Some(self.table_ids[range_idx % self.table_ids.len()]);
            }
        }
        kv_range.sort_by(|a, b| a.start_key.cmp(&b.start_key));
        // Paging and Cop-cache is not supported in index lookup push down.
        let paging = if self.index_look_up_push_down {
            tidb_distsql::PagingConfig { enabled: false, size_bytes: 0, ..self.statement.request.paging }
        } else {
            self.statement.request.paging.holding_first_batch(self.batch_size as u64)
        };
        // Go `e.RetFieldTypes()` under a pushed lookup, whose index rows are
        // the intermediate channel's.
        let (field_types, intermediate_output_types) = if self.index_look_up_push_down {
            (self.meta.ret_field_types().to_vec(), vec![self.index_types.clone()])
        } else {
            (self.index_types.clone(), Vec::new())
        };
        crate::cop_reader::open_table_read(
            self.shared.client.as_ref(),
            &self.statement,
            crate::cop_reader::TableRead {
                keep_order: self.shared.keep_order,
                desc: self.desc,
                paging,
                cacheable: !self.index_look_up_push_down,
                net_data_size: self.idx_net_data_size / total_ranges.max(1) as f64,
                intermediate_output_types,
                cop_plan_ids: self.index_plan_ids.clone(),
                root_plan_id: self.index_root_plan_id,
                mem_tracker: Some(Arc::clone(&self.mem_tracker)),
                concurrency,
                copr_request_limiter,
                ..crate::cop_reader::TableRead::new(
                    &self.statement,
                    dag,
                    tidb_kv::PartitionedKeyRanges::new_non_partitioned(kv_range),
                    self.shared.start_ts,
                    field_types,
                )
            },
        )
        .map_err(|error| ExecError::Internal(error.into()))
    }

    /// Go `fetchHandles` over one source: its handles in batches of
    /// `batchSize` (doubling to `maxBatchSize`), each a table task. Answers
    /// whether the reading goes on (false: the executor finished or the
    /// pushed limit is reached).
    fn fetch_handles(
        &mut self,
        source: &mut dyn Executor,
        partition: Option<i64>,
        chk: &mut Chunk,
        handle_offsets: &[usize],
        mut dispatch: impl FnMut(LookupTask, TaskDone) -> Result<(), tidb_goruntime::chan::SendError<TaskDone>>,
    ) -> Result<bool, ExecError> {
        loop {
            if self.reached_pushed_limit() {
                return Ok(false);
            }
            let start = std::time::Instant::now();
            // Go `extractLookupTaskData`.
            let Some(mut adaptive) = self.reserve_lookup()? else {
                return Ok(false);
            };
            let extracted = self.extract_task_handles(source, chk, handle_offsets);
            if let Some(controller) = self.adaptive_limit_controller.as_deref() {
                self.batch_size = controller.suggested_batch_size(self.max_batch_size);
            }
            let (handles, handles_cap, idx_rows) = match extracted {
                Ok(extracted) => extracted,
                Err(error) => {
                    self.abort_adaptive_limit_reservation(&mut adaptive);
                    return Err(error);
                }
            };
            self.trim_adaptive_limit_reservation(&mut adaptive, handles.len());
            let finish_fetch = std::time::Instant::now();
            if handles.is_empty() {
                self.abort_adaptive_limit_reservation(&mut adaptive);
                return Ok(true);
            }
            tidb_metrics::executor::INDEX_LOOKUP_NORMAL_ROWS_COUNTER.inc_by(handles.len() as u64);
            if self.shared.finished.load(Ordering::Acquire) || self.ctx.err().is_some() {
                self.abort_adaptive_limit_reservation(&mut adaptive);
                return Ok(false);
            }
            let finish_build = std::time::Instant::now();
            let (done_tx, done_rx) = bounded(1);
            let handle_count = handles.len();
            let task = LookupTask { id: self.next_task_id, handles, handles_cap, partition, idx_rows, done: done_tx };
            self.next_task_id += 1;
            let done = TaskDone {
                rows: done_rx,
                adaptive_limit_reservation: std::mem::take(&mut adaptive.reservation),
                handles: handle_count,
            };
            // Go's index worker that reached its pushed limit runs on through
            // its next `extractTaskHandles` and `results.Close` before the
            // table worker it just woke is scheduled -- the woken goroutine
            // waits in the sender's `runnext` -- so the index response's
            // memory is released before the task's is charged. A table
            // worker here is a thread that starts at once; closing the
            // result first keeps Go's order. (The later close is a no-op.)
            if self.reached_pushed_limit() {
                log_closed_select_result(source.close().map_err(|error| error.error_string()));
            }
            if let Err(tidb_goruntime::chan::SendError(mut done)) = dispatch(task, done) {
                abort_adaptive_limit_reservation(
                    self.adaptive_limit_controller.as_deref(),
                    &mut done.adaptive_limit_reservation,
                );
                return Ok(false);
            }
            // Go `buildAndDispatchLookupTasks`' `FetchHandle`, `TaskWait`,
            // `FetchHandleTotal`.
            if let Some(stats) = self.shared.stats.as_ref() {
                stats.stats.record_index_task(finish_fetch - start, start.elapsed(), finish_build.elapsed());
            }
        }
    }

    /// Go `startIndexWorker` under `indexLookUpPushDown`: each range's
    /// rows the store looked up, and the handles it could not, in batches;
    /// the rows are completed tasks, the handles table tasks.
    fn run_push_down(
        &mut self,
        ranges: Vec<Vec<tidb_kv::KeyRange>>,
        sender: &LookupTaskSender,
    ) -> Result<(), ExecError> {
        let mut results: Vec<(tidb_distsql::select_response::SelectResponseIter, usize)> = Vec::with_capacity(ranges.len());
        let mut rolling = RollingRanges::new(ranges, self.statement.request.dist_sql_concurrency);
        let handle_offsets = self.handle_offsets();
        let mut outcome = rolling.fill(self, &mut results, |result| result);
        let mut idx = 0;
        'results: while outcome.is_ok() && idx < results.len() {
            let (result, cost) = &mut results[idx];
            let cost = *cost;
            let partition = self.partition_table_mode.then(|| self.table_ids[idx % self.table_ids.len()]);
            loop {
                if let Some(limit) = self.pushed_limit {
                    if self.scanned_keys >= limit.count + limit.offset {
                        break 'results;
                    }
                }
                let start = std::time::Instant::now();
                let (rows, handles, exhausted) = match self.extract_look_up_push_down_rows_or_handles(result, &handle_offsets) {
                    Ok(extracted) => extracted,
                    Err(error) => {
                        outcome = Err(error);
                        break 'results;
                    }
                };
                let finish_fetch = std::time::Instant::now();
                tidb_metrics::executor::INDEX_LOOKUP_PUSH_DOWN_ROWS_COUNTER_HIT.inc_by(rows.len() as u64);
                tidb_metrics::executor::INDEX_LOOKUP_PUSH_DOWN_ROWS_COUNTER_MISS.inc_by(handles.len() as u64);
                if self.shared.finished.load(Ordering::Acquire) {
                    break 'results;
                }
                // Go `buildCompletedTask`: the looked-up rows, done.
                if !rows.is_empty() {
                    let mut chunk = Chunk::new(self.meta.ret_field_types(), rows.len(), rows.len());
                    for row in &rows {
                        for (col_idx, datum) in row.iter().enumerate() {
                            chunk.append_datum(col_idx, datum);
                        }
                    }
                    let mem_tracker = tidb_memory::Tracker::new(self.next_task_id, -1);
                    self.next_task_id += 1;
                    let (done_tx, done_rx) = bounded(1);
                    let _ = done_tx.send(Ok(TaskRows {
                        order: (0..rows.len()).map(|row| (0, row)).collect(),
                        chunks: vec![chunk],
                        mem_usage: 0,
                        mem_tracker,
                    }));
                    if sender.publish(done_rx.into()).is_err() {
                        break 'results;
                    }
                }
                if !handles.is_empty() {
                    let (done_tx, done_rx) = bounded(1);
                    let handles_cap = handles.capacity();
                    let task = LookupTask { id: self.next_task_id, handles, handles_cap, partition, idx_rows: None, done: done_tx };
                    self.next_task_id += 1;
                    if sender.dispatch(task, done_rx.into()).is_err() {
                        break 'results;
                    }
                }
                if let Some(stats) = self.shared.stats.as_ref() {
                    stats.stats.record_index_task(finish_fetch - start, start.elapsed(), finish_fetch.elapsed());
                }
                if exhausted {
                    break;
                }
            }
            rolling.in_flight -= cost;
            outcome = rolling.fill(self, &mut results, |result| result);
            idx += 1;
        }
        for (mut result, _) in results {
            log_closed_select_result(result.close().map_err(|error| error.to_string()));
        }
        outcome
    }

    /// Go `extractLookUpPushDownRowsOrHandles`: up to `batchSize` rows
    /// (channel 1, looked up) and handles (channel 0, the index rows the
    /// store could not look up), and whether the result is exhausted.
    fn extract_look_up_push_down_rows_or_handles(
        &mut self,
        iter: &mut tidb_distsql::select_response::SelectResponseIter,
        handle_offsets: &[usize],
    ) -> Result<(Vec<Vec<Datum>>, Vec<Handle>, bool), ExecError> {
        const CHANNEL_IDX_INDEX: usize = 0;
        const CHANNEL_IDX_ROW: usize = 1;
        let start = std::time::Instant::now();
        let start_scan_keys = self.scanned_keys;
        let mut rows = Vec::new();
        let mut handles = Vec::new();
        let mut index_row = Chunk::new(&self.index_types, 1, 1);
        let mut exhausted = false;
        while handles.len() + rows.len() < self.batch_size {
            let Some(row) = iter
                .next_row()
                .map_err(|error| ExecError::from(tidb_distsql::select_response::select_response_error(error)))?
            else {
                exhausted = true;
                break;
            };
            self.scanned_keys += 1;
            if let Some(limit) = self.pushed_limit {
                if self.scanned_keys <= limit.offset {
                    continue;
                }
                if self.scanned_keys > limit.offset + limit.count {
                    // Skip the handles after Offset+Count.
                    break;
                }
            }
            match row.channel_index {
                CHANNEL_IDX_ROW => rows.push(row.row),
                CHANNEL_IDX_INDEX => {
                    index_row.reset();
                    for (col_idx, datum) in row.row.iter().enumerate() {
                        index_row.append_datum(col_idx, datum);
                    }
                    handles.push(get_handle(&self.shared, index_row.get_row(0), handle_offsets, GetHandleType::FromIndex)?);
                }
                other => return Err(ExecError::Internal(format!("unexpected channel index {other}").into())),
            }
        }
        // Go's deferred `indexScanBasicStats.Record(time.Since(startTime), cnt)`.
        if let Some(basic) = self.shared.stats.as_ref().and_then(|stats| stats.index_scan_basic.as_ref()) {
            basic.record_next(start.elapsed(), (self.scanned_keys - start_scan_keys) as i64);
        }
        if !exhausted && handles.len() + rows.len() >= self.batch_size {
            self.batch_size = (self.batch_size * 2).min(self.max_batch_size);
        }
        Ok((rows, handles, exhausted))
    }

    /// Go `getHandleOffsets`.
    fn handle_offsets(&self) -> Vec<usize> {
        let mut num_cols_without_pid = self.index_types.len();
        if self.shared.partition_handle_from_index {
            num_cols_without_pid -= 1;
        }
        let handle_cols = self.shared.handle_cols.len();
        let offsets: Vec<usize> = (0..handle_cols).map(|i| num_cols_without_pid - handle_cols + i).collect();
        if offsets.is_empty() {
            vec![num_cols_without_pid - 1]
        } else {
            offsets
        }
    }

    /// Go `extractLookupTaskData`'s admission: reserve before extracting
    /// handles so a large DistSQL chunk cannot be admitted directly into
    /// table lookup tasks beyond the physical window. `None`: admission
    /// stopped without an error (Go `adaptiveLimitStopped`).
    fn reserve_lookup(&mut self) -> Result<Option<AdaptiveExtraction>, ExecError> {
        let Some(controller) = self.adaptive_limit_controller.as_deref() else {
            return Ok(Some(AdaptiveExtraction::default()));
        };
        let (reserved, ok) = controller
            .reserve_lookup(&self.ctx, self.max_batch_size)
            .map_err(|error| ExecError::Internal(error.to_string().into()))?;
        if !ok {
            return Ok(None);
        }
        // The controller applies its current batch limit after waking up.
        self.batch_size = reserved;
        Ok(Some(AdaptiveExtraction { reservation: reserved }))
    }

    /// Go `extractedLookupTaskData.abortAdaptiveLimitReservation`.
    fn abort_adaptive_limit_reservation(&self, adaptive: &mut AdaptiveExtraction) {
        abort_adaptive_limit_reservation(self.adaptive_limit_controller.as_deref(), &mut adaptive.reservation);
    }

    /// Go `extractedLookupTaskData.trimAdaptiveLimitReservation`.
    fn trim_adaptive_limit_reservation(&self, adaptive: &mut AdaptiveExtraction, actual_handles: usize) {
        if adaptive.reservation <= actual_handles {
            return;
        }
        if let Some(controller) = self.adaptive_limit_controller.as_deref() {
            controller.abort_lookup(adaptive.reservation - actual_handles);
        }
        adaptive.reservation = actual_handles;
    }

    /// Go `takePendingHandles`: a DistSQL chunk can contain more handles than
    /// the current reservation. The excess is retained here and admitted
    /// under later reservations; retained handles stay charged to the
    /// executor memory tracker.
    fn take_pending_handles(&mut self, handles: &mut Vec<Handle>) {
        if self.adaptive_limit_controller.is_none() || self.pending_handles.is_empty() {
            return;
        }
        let available = self.batch_size.saturating_sub(handles.len());
        if available == 0 {
            return;
        }
        let count = available.min(self.pending_handles.len());
        let moved: Vec<Handle> = self.pending_handles.drain(..count).collect();
        self.release_pending_handles_memory(&moved);
        handles.extend(moved);
    }

    /// Go `reachedPushedLimit`.
    fn reached_pushed_limit(&self) -> bool {
        self.pushed_limit
            .is_some_and(|limit| self.pending_handles.is_empty() && self.scanned_keys >= limit.count + limit.offset)
    }

    /// Go `appendExtractedHandle`: a handle beyond the batch is kept pending,
    /// answering the bytes to charge for it.
    fn append_extracted_handle(&mut self, handles: &mut Vec<Handle>, handle: Handle) -> i64 {
        if self.adaptive_limit_controller.is_some() && handles.len() >= self.batch_size {
            let usage = SIZEOF_INTERFACE as i64 + handle.mem_usage() as i64;
            self.pending_handles.push(handle);
            return usage;
        }
        handles.push(handle);
        0
    }

    /// Go `consumePendingHandlesMemory`.
    fn consume_pending_handles_memory(&mut self, usage: i64) -> Result<(), ExecError> {
        if usage <= 0 {
            return Ok(());
        }
        self.pending_handles_mem_usage += usage;
        self.mem_tracker.consume(usage)?;
        Ok(())
    }

    /// Go `releasePendingHandlesMemory`.
    fn release_pending_handles_memory(&mut self, handles: &[Handle]) {
        if self.pending_handles_mem_usage == 0 {
            return;
        }
        let usage: i64 = handles.iter().map(|handle| SIZEOF_INTERFACE as i64 + handle.mem_usage() as i64).sum();
        let usage = usage.min(self.pending_handles_mem_usage);
        self.pending_handles_mem_usage -= usage;
        let _ = self.mem_tracker.consume(-usage);
    }

    /// Go `releasePendingHandles`.
    fn release_pending_handles(&mut self) {
        if self.pending_handles_mem_usage > 0 {
            let _ = self.mem_tracker.consume(-self.pending_handles_mem_usage);
        }
        self.pending_handles = Vec::new();
        self.pending_handles_mem_usage = 0;
    }

    /// Go `extractTaskHandles`.
    fn extract_task_handles(
        &mut self,
        source: &mut dyn Executor,
        chk: &mut Chunk,
        handle_offsets: &[usize],
    ) -> Result<(Vec<Handle>, usize, Option<Chunk>), ExecError> {
        // A SelectResult may return more rows than requested. Excess handles
        // are charged once per extraction on every return path.
        let mut pending_handles_mem_usage = 0;
        let extracted = self.extract_task_handles_inner(source, chk, handle_offsets, &mut pending_handles_mem_usage);
        if self.adaptive_limit_controller.is_some() {
            self.consume_pending_handles_memory(pending_handles_mem_usage)?;
        }
        extracted
    }

    fn extract_task_handles_inner(
        &mut self,
        source: &mut dyn Executor,
        chk: &mut Chunk,
        handle_offsets: &[usize],
        pending_handles_mem_usage: &mut i64,
    ) -> Result<(Vec<Handle>, usize, Option<Chunk>), ExecError> {
        let mut handles = Vec::new();
        // Go `retChk`: under `checkIndexValue`, every index row read.
        let mut ret_chk: Option<Chunk> = None;
        // Go `cap(handles)`: made at the first chunk's row count, then
        // grown by `append`.
        let mut handles_cap = 0;
        self.take_pending_handles(&mut handles);
        if !handles.is_empty() {
            handles_cap = go_append_cap(handles.len(), 0, SIZEOF_INTERFACE);
        }
        let max_chunk_size = self.meta.max_chunk_size();
        while handles.len() < self.batch_size {
            let mut required_rows = self.batch_size - handles.len();
            if let Some(limit) = self.pushed_limit {
                if limit.offset + limit.count <= self.scanned_keys {
                    return Ok((handles, handles_cap, ret_chk));
                }
                let left = limit.offset + limit.count - self.scanned_keys;
                required_rows = required_rows.min(usize::try_from(left).unwrap_or(usize::MAX));
            }
            chk.set_required_rows(required_rows as isize, max_chunk_size);
            let started = std::time::Instant::now();
            source.next(chk)?;
            // Go `indexScanBasicStats.Record(time.Since(startTime), chk.NumRows())`.
            if let Some(basic) = self.shared.stats.as_ref().and_then(|stats| stats.index_scan_basic.as_ref()) {
                basic.record_next(started.elapsed(), chk.num_rows() as i64);
            }
            if chk.num_rows() == 0 {
                return Ok((handles, handles_cap, ret_chk));
            }
            if handles_cap == 0 {
                handles_cap = chk.num_rows();
            }
            for i in 0..chk.num_rows() {
                self.scanned_keys += 1;
                if let Some(limit) = self.pushed_limit {
                    if self.scanned_keys <= limit.offset {
                        continue;
                    }
                    if self.scanned_keys > limit.offset + limit.count {
                        return Ok((handles, handles_cap, ret_chk));
                    }
                }
                let handle = get_handle(&self.shared, chk.get_row(i), handle_offsets, GetHandleType::FromIndex)?;
                let before = handles.len();
                *pending_handles_mem_usage += self.append_extracted_handle(&mut handles, handle);
                if handles.len() > before {
                    handles_cap = go_append_cap(handles.len(), handles_cap, SIZEOF_INTERFACE);
                }
            }
            if let Some(check) = self.shared.check_index_value.as_ref() {
                let ret = ret_chk.get_or_insert_with(|| Chunk::new(&check.idx_col_tps, self.batch_size, self.batch_size));
                let rows: Vec<_> = (0..chk.num_rows()).map(|i| chk.get_row(i)).collect();
                ret.append_rows(&rows);
            }
        }
        self.batch_size = (self.batch_size * 2).min(self.max_batch_size);
        Ok((handles, handles_cap, ret_chk))
    }
}

/// Go `IndexLookUpExecutor.getHandle`.
fn get_handle(
    shared: &Shared,
    row: tidb_chunk::row::Row<'_>,
    handle_idx: &[usize],
    tp: GetHandleType,
) -> Result<Handle, ExecError> {
    let is_common_handle = !(shared.handle_cols.len() == 1
        && shared.handle_cols[0].id == tidb_model::column::EXTRA_HANDLE_ID)
        && shared.table_info.read().is_common_handle;
    let mut handle = if is_common_handle {
        let mut datums: Vec<Datum> = Vec::with_capacity(handle_idx.len());
        for (i, &idx) in handle_idx.iter().enumerate() {
            let mut rtp = shared.handle_cols[i]
                .ret_type
                .clone()
                .unwrap_or_else(|| tidb_datatype::SharedFieldType::new(FieldType::new(tidb_datatype::FieldTypeCode::Null)));
            // Go: a version-0 common handle's index entry stores a string
            // column under the binary collation.
            if tidb_datatype::new_collation_enabled()
                && shared.table_info.read().common_handle_version == 0
                && rtp.eval_type() == tidb_datatype::EvalType::String
                && !tidb_mysql::types::has_binary_flag(rtp.flags() as usize)
                && tp == GetHandleType::FromIndex
            {
                rtp.set_collation_name("binary");
            }
            datums.push(row.get_datum(idx, &rtp));
        }
        if let Some(pk) = &shared.primary_key_index {
            tidb_tablecodec::truncate_index_values(&shared.codec_table_info, pk, &mut datums)
                .map_err(|error| ExecError::Internal(error.to_string().into()))?;
        }
        let zone = tidb_exprctx::Columns::time_zone(&shared.ctx);
        let encoded = tidb_codec::encode_key_in_timezone(&zone, &datums)
            .map_err(|error| ExecError::Internal(error.to_string().into()))?;
        Handle::Common(
            tidb_kv::CommonHandle::new(encoded).map_err(|error| ExecError::Internal(error.to_string().into()))?,
        )
    } else {
        let idx = handle_idx.first().copied().unwrap_or(0);
        Handle::Int(tidb_kv::IntHandle::new(row.get_int64(idx)))
    };
    let partition_handle = match tp {
        GetHandleType::FromIndex => shared.partition_handle_from_index,
        GetHandleType::FromTable => shared.partition_handle_from_table,
    };
    if partition_handle {
        let pid = row.get_int64(row.len() - 1);
        handle = Handle::Partition(tidb_kv::PartitionHandle::new(pid, Some(handle)));
    }
    Ok(handle)
}

/// Go `selectResultWithMeta.Close`.
fn log_closed_select_result(closed: Result<(), String>) {
    if let Err(error) = closed {
        tidb_logutil::bg_logger().error("close Select result failed", &[tidb_logutil::zap_error(error)]);
    }
}

/// The logs of a table worker's failures, silent once the reader has ended
/// (Go `ctx.Err() != context.Canceled`).
fn log_table_worker_failure(shared: &Shared, level: tidb_log::Level, messages: &[&str], error: &ExecError) {
    if shared.finished.load(Ordering::Acquire) {
        return;
    }
    let logger = shared.ctx.logger();
    for message in messages {
        logger.log_at(level, message, &[tidb_logutil::zap_error(error.error_string())]);
    }
}

/// Go's `terror.Log(exec.Close(tableReader))`.
fn close_table_reader(reader: &mut crate::table_reader::TableReaderExecutor) {
    if let Err(error) = reader.close() {
        tidb_logutil::terror_log(error.error_string());
    }
}

/// Go `tableWorker.executeTask`: the rows of `handles` through a table read
/// (`buildTableReaderFromHandles`), sorted back into index order when the
/// read keeps order.
fn execute_table_task(
    shared: &Shared,
    table_request: &crate::cop_reader::PreparedTableReadDag,
    task: LookupTask,
) -> Result<TaskRows, ExecError> {
    let LookupTask { id, mut handles, handles_cap, partition, idx_rows, done: _ } = task;
    // Go `buildTableTask` under `checkIndexValue`: every index position of
    // each handle, taken in the index's order before the table reader sorts
    // the handles, of which it reads each once -- a multi-valued index
    // repeats them, and the region splitter needs ranges that do not overlap.
    let check_index_order = shared.check_index_value.as_ref().map(|_| {
        let mut index_order = tidb_kv::HandleMap::<Vec<usize>>::new();
        let mut distinct = Vec::with_capacity(handles.len());
        for (i, handle) in std::mem::take(&mut handles).into_iter().enumerate() {
            let mut offsets = index_order.delete(&handle).unwrap_or_default();
            offsets.push(i);
            if offsets.len() == 1 {
                distinct.push(handle.clone());
            }
            index_order.set(handle, offsets);
        }
        handles = distinct;
        index_order
    });
    // Go `execTableTask`: the task's tracker under `memTracker`.
    let mem_tracker = tidb_memory::Tracker::new(id, -1);
    mem_tracker.attach_to(&shared.mem_tracker);
    let index_order: Option<tidb_kv::HandleMap<usize>> = shared.keep_order.then(|| {
        let mut order = tidb_kv::HandleMap::new();
        for (i, handle) in handles.iter().enumerate() {
            order.set(handle.clone(), i);
        }
        order
    });
    // Go `buildTableReader`: the task's `TableReaderExecutor` over its
    // handles (`buildTableReaderFromHandles(..., canReorderHandles=true)`).
    let physical_table_id = partition.unwrap_or(shared.physical_table_id);
    let mut reader = crate::table_reader::TableReaderExecutor::build_table_reader_from_handles(
        crate::table_reader::TableReaderForHandles {
            meta: shared.table_reader_meta.clone(),
            ctx: &shared.ctx,
            client: Arc::clone(&shared.client),
            table_plan: shared.table_plans.last().ok_or_else(|| ExecError::Internal("the lookup has no table plans".into()))?,
            plan_ids: shared.table_plan_ids.clone(),
            dag: table_request,
            physical_table_id,
            is_common_handle: shared.table_info.read().is_common_handle,
            columns: shared.columns.clone(),
            start_ts: shared.start_ts,
            net_data_size: shared.avg_row_size * handles.len() as f64,
        },
        &mut handles,
    )
    .inspect_err(|error| {
        let messages = ["build table reader from handles failed", "build table reader failed"];
        log_table_worker_failure(shared, tidb_log::Level::Error, &messages, error);
    })?;
    if let (Some(check), Some(index_order)) = (shared.check_index_value.as_ref(), check_index_order) {
        let compared = compare_data(
            shared,
            check,
            &mut reader,
            index_order,
            idx_rows.as_ref(),
        );
        close_table_reader(&mut reader);
        compared?;
        return Ok(TaskRows { chunks: Vec::new(), order: Vec::new(), mem_usage: 0, mem_tracker });
    }
    // Go `executeTask`'s first charge: `cap(task.handles)`, the table
    // reader's `memUsage()`, each handle, `indexOrder` and `idxRows`.
    let mut mem_usage = (handles_cap * SIZEOF_INTERFACE) as i64
        + reader.mem_usage()
        + handles.iter().map(Handle::mem_usage).sum::<u64>() as i64
        + index_order.as_ref().map_or(0, tidb_kv::HandleMap::mem_usage);
    mem_tracker.consume(mem_usage)?;
    let mut chunks = Vec::new();
    let mut order = Vec::new();
    // Go `task.rows = make([]chunk.Row, 0, handleCnt)`.
    let mut rows_cap = handles.len();
    loop {
        // Go `exec.TryNewCacheChunk(tableReader)` and `exec.Next`.
        let mut chk = shared.table_reader_meta.new_chunk();
        let next = reader.next(&mut chk);
        if let Err(error) = next {
            log_table_worker_failure(shared, tidb_log::Level::Warn, &["table reader fetch next chunk failed"], &error);
            close_table_reader(&mut reader);
            return Err(error);
        }
        if chk.num_rows() == 0 {
            break;
        }
        // Go: each filled chunk's `MemoryUsage`.
        let chunk_usage = chk.memory_usage();
        mem_usage += chunk_usage;
        mem_tracker.consume(chunk_usage)?;
        let index = chunks.len();
        order.extend((0..chk.num_rows()).map(|row| (index, row)));
        rows_cap = go_append_cap(order.len(), rows_cap, SIZEOF_CHUNK_ROW);
        chunks.push(chk);
    }
    close_table_reader(&mut reader);
    let rows_usage = (rows_cap * SIZEOF_CHUNK_ROW) as i64;
    mem_usage += rows_usage;
    mem_tracker.consume(rows_usage)?;
    // Go `executeTask`: a handle the table did not answer is a lookup
    // inconsistency (`consistency.Reporter.ReportLookupInconsistent`).
    let handle_cnt = handles.len();
    if handle_cnt != order.len() && !shared.ctx.weak_consistency() && shared.table_plans.len() == 1 {
        let mut obtained_handles_map = tidb_kv::HandleMap::new();
        for &(chunk, row) in &order {
            let handle = get_handle(shared, chunks[chunk].get_row(row), &shared.handle_idx, GetHandleType::FromTable)?;
            obtained_handles_map.set(handle, true);
        }
        // Go `GetLackHandles`.
        let miss_hds: Vec<Handle> =
            handles.iter().filter(|handle| obtained_handles_map.get(handle).is_none()).cloned().collect();
        let error = with_reporter(shared, None, &|reporter| {
            reporter.report_lookup_inconsistent(handle_cnt, order.len(), &miss_hds, &handles, &[])
        });
        return Err(ExecError::from(error));
    }
    if let Some(index_order) = index_order {
        // Go `task.rowIdx = make([]int, 0, len(task.rows))`.
        let row_idx_usage = (order.len() * SIZEOF_INT) as i64;
        mem_usage += row_idx_usage;
        mem_tracker.consume(row_idx_usage)?;
        // Go `sort.Sort(task)` by each row's index position.
        let mut keyed = Vec::with_capacity(order.len());
        for (chunk, row) in order {
            let handle = get_handle(
                shared,
                chunks[chunk].get_row(row),
                &shared.handle_idx,
                GetHandleType::FromTable,
            )?;
            let position = index_order.get(&handle).copied().unwrap_or(usize::MAX);
            keyed.push((position, (chunk, row)));
        }
        keyed.sort_by_key(|(position, _)| *position);
        order = keyed.into_iter().map(|(_, at)| at).collect();
    }
    Ok(TaskRows { chunks, order, mem_usage, mem_tracker })
}

/// Go `tableWorker.compareData`: each table row of the task against the
/// index rows that named it -- a handle no row answers, or an indexed column
/// whose stored value differs from the row's, is an inconsistency.
fn compare_data(
    shared: &Shared,
    check: &CheckIndexValue,
    reader: &mut crate::table_reader::TableReaderExecutor,
    mut index_order: tidb_kv::HandleMap<Vec<usize>>,
    idx_rows: Option<&Chunk>,
) -> Result<(), ExecError> {
    let idx_row_values = |offset: usize| -> Vec<Datum> {
        idx_rows.map_or_else(Vec::new, |rows| {
            let row = rows.get_row(offset);
            check.idx_col_tps.iter().enumerate().map(|(i, tp)| row.get_datum(i, tp)).collect()
        })
    };
    loop {
        let mut chk = shared.table_reader_meta.new_chunk();
        reader.next(&mut chk)?;
        if chk.num_rows() == 0 {
            // Go `task.indexOrder.Range`: the first handle no row answered.
            let mut first = None;
            index_order.range(|handle, offsets| {
                first = Some((handle.clone(), offsets[0]));
                false
            });
            if let Some((handle, offset)) = first {
                let idx_row = tidb_logutil_consistency::RecordData { handle: handle.clone(), values: idx_row_values(offset) };
                let error = with_reporter(shared, Some(check), &|reporter| {
                    reporter.report_admin_check_inconsistent(&handle, Some(&idx_row), None)
                });
                return Err(ExecError::from(error));
            }
            return Ok(());
        }
        for i in 0..chk.num_rows() {
            let row = chk.get_row(i);
            let handle = get_handle(shared, row, &shared.handle_idx, GetHandleType::FromTable)?;
            let offsets = index_order.delete(&handle).unwrap_or_default();
            let mut vals: Vec<Datum> = check
                .idx_tbl_cols
                .iter()
                .enumerate()
                .map(|(i, col)| row.get_datum(i, &col.read().field_type))
                .collect();
            // Go `tablecodec.TruncateIndexValues(tblInfo, w.idxLookup.index,
            // vals)`: each value cut to its index column's prefix length.
            for (i, val) in vals.iter_mut().enumerate() {
                tidb_tablecodec::cut_datum_by_prefix_len(
                    val,
                    shared.index.read().columns.get(i).map_or(tidb_datatype::UNSPECIFIED_LENGTH, |c| c.read().length),
                    &check.idx_tbl_cols[i].read().field_type,
                );
            }
            for offset in offsets {
                let idx_row = idx_rows.map(|rows| rows.get_row(offset));
                for (i, val) in vals.iter().enumerate() {
                    let col = check.idx_tbl_cols[i].read();
                    let mut idx_val = idx_row.map_or(Datum::Null, |row| row.get_datum(i, &check.idx_col_tps[i]));
                    tidb_tablecodec::cut_datum_by_prefix_len(
                        &mut idx_val,
                        shared.index.read().columns.get(i).map_or(tidb_datatype::UNSPECIFIED_LENGTH, |c| c.read().length),
                        &col.field_type,
                    );
                    let cmp_mv_index = col.field_type.is_array() && matches!(val, Datum::Json(_));
                    let compared = tidb_table::tables::mutation_checker::compare_index_and_val(
                        val,
                        &idx_val,
                        check.idx_col_tps[i].collation(),
                        cmp_mv_index,
                    );
                    let mismatch = |compare_error: Option<String>, reported: &Datum| {
                        let idx_row = tidb_logutil_consistency::RecordData {
                            handle: handle.clone(),
                            values: idx_row_values(offset),
                        };
                        ExecError::from(with_reporter(shared, Some(check), &|reporter| {
                            reporter.report_admin_check_inconsistent_with_col_info(
                                &handle,
                                col.name.original(),
                                &reported.string(),
                                &val.string(),
                                compare_error.as_deref(),
                                Some(&idx_row),
                            )
                        }))
                    };
                    match compared {
                        // Go prints the comparison's error (`%v`).
                        Err(tidb_table::tables::KvTableError::Decode(message)) => return Err(mismatch(Some(message), &idx_val)),
                        Err(error) => return Err(mismatch(Some(format!("{error:?}")), &idx_val)),
                        Ok(std::cmp::Ordering::Equal) => {}
                        Ok(_) => {
                            let reported = idx_row.map_or(Datum::Null, |row| row.get_datum(i, &check.idx_col_tps[i]));
                            return Err(mismatch(None, &reported));
                        }
                    }
                }
            }
        }
    }
}

/// Go `compareData`'s `ir()` and `executeTask`'s reporter: the table's record
/// keys, and, comparing index values (`check`), the index's keys of a
/// record's values (`w.idxLookup.table.Indices()`' `GenIndexKey`).
fn with_reporter(
    shared: &Shared,
    check: Option<&CheckIndexValue>,
    run: &dyn Fn(&tidb_logutil_consistency::Reporter<'_>) -> tidb_terror::TerrorError,
) -> tidb_terror::TerrorError {
    let physical_table_id = shared.physical_table_id;
    let handle_encode = |handle: &Handle| {
        Some(tidb_tablecodec::table_key::encode_row_key_with_handle(
            physical_table_id,
            &tidb_table::tables::TableHandle::from(handle).record_handle(),
        ))
    };
    let table = check.and_then(|_| {
        tidb_table::table_from_meta::table_from_meta(&shared.table_info.read(), &tidb_table::table_from_meta::AutoIdSource::Unavailable).ok()
    });
    let zone = shared.ctx.session_zone();
    let index_encode = |idx_row: &tidb_logutil_consistency::RecordData| {
        let table = table.as_ref()?;
        let values = idx_row.values[..shared.index.read().columns.len().min(idx_row.values.len())].to_vec();
        table
            .gen_index_key(
                shared.index.read().id,
                values,
                Some(&tidb_table::tables::TableHandle::from(&idx_row.handle)),
                physical_table_id,
                &zone,
            )
            .ok()
            .map(|(key, _)| key)
    };
    let index_encode: Option<&dyn Fn(&tidb_logutil_consistency::RecordData) -> Option<Vec<u8>>> =
        check.map(|_| &index_encode as &dyn Fn(&tidb_logutil_consistency::RecordData) -> Option<Vec<u8>>);
    run(&tidb_logutil_consistency::Reporter {
        handle_encode: &handle_encode,
        index_encode,
        tbl: &shared.table_info.read(),
        idx: &shared.index.read(),
        enable_redact_log: shared.ctx.enable_redact_log().to_owned(),
        storage: Some(shared.ctx.region_store().clone()),
    })
}

/// One index select result as an executor, which the merge reads.
struct SelectResultExec {
    meta: ExecutorMeta,
    result: tidb_distsql::select_response::SelectResponseIter,
}

impl SelectResultExec {
    fn new(meta: ExecutorMeta, result: tidb_distsql::select_response::SelectResponseIter) -> Self {
        Self { meta, result }
    }
}

impl Executor for SelectResultExec {
    fn open(&mut self) -> Result<(), ExecError> {
        Ok(())
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        let required = req.required_rows().max(1);
        if !self
            .result
            .fill_chunk_with_required_rows(required, req)
            .map_err(|error| ExecError::from(tidb_distsql::select_response::select_response_error(error)))?
        {
            req.reset();
        }
        Ok(())
    }

    fn close(&mut self) -> Result<(), ExecError> {
        self.result
            .close()
            .map_err(|error| ExecError::from(tidb_distsql::select_response::select_response_error(error)))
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

/// Go `indexUsageReporter.reportCopIndexUsageForTable(e.table, e.index.ID,
/// e.idxPlans[0].ID())`'s source.
impl tidb_executor_internal_exec::table_access::TableAccess for IndexLookUpExecutor {
    fn index_usage_plan_id(&self) -> Option<i64> {
        Some(self.shared.index_scan_plan_id as i64)
    }
}

impl Executor for IndexLookUpExecutor {
    fn table_access(&mut self) -> Option<&mut dyn tidb_executor_internal_exec::table_access::TableAccess> {
        Some(self)
    }

    /// Go `IndexLookUpExecutor.Detach`: its context becomes static; it has no child.
    fn detach(&mut self) -> bool {
        true
    }

    fn union_scan_reader(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }

    fn adaptive_limit_node(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }

    /// Go `IndexLookUpExecutor.Open`: `memTracker` attached to the
    /// statement's, the key ranges built (charging it), then `open`'s reset
    /// and attach again; the workers start at the first `Next`.
    fn open(&mut self) -> Result<(), ExecError> {
        self.shared.mem_tracker.reset();
        self.shared.mem_tracker.attach_to(&self.stmt_mem_tracker);
        self.kv_ranges = self.build_table_key_ranges()?;
        if self.dummy {
            return Ok(());
        }
        self.open_inner()
    }

    /// Go `IndexLookUpExecutor.Next`.
    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        if self.dummy {
            req.reset();
            return Ok(());
        }
        if self.workers.is_none() {
            self.start_workers(req.required_rows())?;
        }
        req.reset();
        loop {
            if !self.get_result_task()? {
                return Ok(());
            }
            let Some(task) = self.result_curr.as_mut() else {
                return Ok(());
            };
            let num_to_append = (task.rows.order.len() - task.cursor).min(req.required_rows() - req.num_rows());
            for &(chunk, row) in &task.rows.order[task.cursor..task.cursor + num_to_append] {
                req.append_row(task.rows.chunks[chunk].get_row(row));
            }
            task.cursor += num_to_append;
            self.complete_adaptive_lookup_task();
            if req.is_full() {
                return Ok(());
            }
        }
    }

    /// Go `IndexLookUpExecutor.Close`.
    fn close(&mut self) -> Result<(), ExecError> {
        self.shared.finished.store(true, Ordering::Release);
        // Go `e.cancelFunc()`: wakes an index worker waiting for adaptive
        // admission.
        if let Some(cancel) = self.worker_cancel.take() {
            cancel.cancel();
        }
        // Go `channel.Clear(e.resultCh)`: drain so the index worker ends.
        if let Some(result_ch) = self.result_ch.take() {
            while result_ch.recv().is_ok() {}
        }
        if let Some(workers) = self.workers.take() {
            workers.wait();
        }
        self.result_curr = None;
        // Go `RegisterStats(e.ID(), e.stats)`, with the direct lookup's
        // adaptive snapshot.
        if let Some(stats) = self.shared.stats.as_ref() {
            let mut snapshot = stats.stats.snapshot();
            if self.report_adaptive_limit_stats {
                snapshot.adaptive_limit_snapshot =
                    self.adaptive_limit_controller.as_deref().map(|controller| controller.snapshot());
            }
            stats.source.register_stats(stats.plan_id, Box::new(snapshot));
            self.observe_close_metrics(stats);
        }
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

#[cfg(test)]
#[path = "index_lookup_adaptive_tests.rs"]
mod adaptive_tests;
