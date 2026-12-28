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

//! Go `pkg/executor/point_get.go`: `PointGetExecutor`, one row read by its
//! handle, or by the handle a unique index entry names, with the lock a
//! locking read takes and the inconsistency a missing row reports; and the
//! row decoding `DecodeRowValToChunk` / `fillRowChecksum` share with
//! `BatchPointGetExec`.

use tidb_hack::collect::CollectResults;
use tidb_planner::stmt_ctx::PlannerStmtCtx as _;
use std::sync::Arc;
use tidb_executor_internal_exec::index_usage_reporter::PointCommand;
use tidb_executor_internal_exec::index_usage_reporter::PointIndexUsageExec;
use tidb_table::tables::RowDecodeContext;
use crate::projection::ProjectionExec;
use crate::table_dual::TableDualExec;
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_hack::GoCaseCompare;
use tidb_planner_core_operator_physicalop::PhysicalPlan;
use tidb_planner_core_operator_physicalop::PointGetPlan;
use tidb_infoschema::SessionExtendedInfoSchema;
use crate::driver::DriverError;
use crate::batch_point_get::{batch_partition_routes, partition_ids_named};
use crate::builder::{cached_table_data, get_snapshot_ts, locked_table, meta, plan_schema, resolve_expressions, select_lock_executor, table_output_columns, table_with_plan_index, validate_cached_table_schema};
use crate::adapter::exec_stmt::build;
use tidb_chunk::chunk::Chunk;
use tidb_datatype::{Datum, FieldType};
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::schema::Schema;
use tidb_table::tables::{TableCommon, TableHandle};

use crate::access_path::{HandleOutputColumn, PointLock};

/// Go `isCommonHandleRead`: a clustered PRIMARY has metadata but no separate
/// index entries; its values encode the record handle itself.
pub(crate) fn is_common_handle_read(table: &TableCommon, index_id: i64) -> bool {
    !table.common_handle_offsets().is_empty()
        && table.plan_indexes().any(|index| index.read().id == index_id && index.clustered_primary)
}

/// Go `tblInfo.GetPartitionInfo().IDsInDDLToIgnore()`; empty for an
/// unpartitioned table.
pub(crate) fn ids_in_ddl_to_ignore(table: &TableCommon) -> Vec<i64> {
    match table.read_meta().get_partition_info() {
        Some(partition) => partition.read().ids_in_ddl_to_ignore().snapshot(),
        None => Vec::new(),
    }
}

/// Go `idxInfo.Global`.
pub(crate) fn index_is_global(table: &TableCommon, index_id: i64) -> bool {
    table.read_meta().find_index_by_id(index_id).is_some_and(|index| index.read().global)
}

/// Go `matchPartitionNames(pid, partitionNames, pi)` for a global index
/// entry; a local entry carries no partition and is already confined.
pub(crate) fn match_partition_names(allowed: Option<&[i64]>, partition: Option<i64>) -> bool {
    match (allowed, partition) {
        (Some(allowed), Some(id)) => allowed.contains(&id),
        _ => true,
    }
}

/// The stored columns the plan reads.
pub(crate) fn stored_columns(output_columns: &[HandleOutputColumn]) -> impl Iterator<Item = usize> + '_ {
    output_columns.iter().filter_map(|column| match column {
        HandleOutputColumn::Stored(offset) => Some(*offset),
        _ => None,
    })
}

/// Go `DecodeRowValToChunk` + `fillRowChecksum` for one row: the physical
/// plan's output columns of `row`, the row `handle` names on `physical_id`.
#[allow(clippy::too_many_arguments)]
fn append_point_row(
    table: &TableCommon,
    output_columns: &[HandleOutputColumn],
    physical_id: Option<i64>,
    decode_context: &tidb_table::tables::RowDecodeContext,
    req: &mut Chunk,
    handle: &TableHandle,
    row: &[Datum],
    stored_value: &[u8],
) -> Result<(), ExecError> {
    for (output, source) in output_columns.iter().copied().enumerate() {
        match source {
            HandleOutputColumn::Stored(source) => {
                // The physical schema may request a hidden generated column
                // for an UPDATE/index key. Stored offsets address the full
                // decoded row, not the wildcard's visible-column prefix.
                let value = row
                    .get(source)
                    .ok_or_else(|| ExecError::unsupported("point-get output column is outside the row"))?;
                req.append_datum(output, value);
            }
            HandleOutputColumn::ExtraHandle => match handle {
                TableHandle::Int(value) => req.append_datum(output, &Datum::Int(*value)),
                _ => return Err(ExecError::unsupported("an extra row handle is not an integer handle")),
            },
            HandleOutputColumn::PhysicalTableId => {
                let physical_id = physical_id
                    .or_else(|| match table.record_physical_ids().as_slice() {
                        [id] => Some(*id),
                        _ => None,
                    })
                    .ok_or_else(|| ExecError::internal("physical-table ID output lost its record partition"))?;
                req.append_int64(output, physical_id);
            }
            HandleOutputColumn::RowChecksum => {
                let checksum = tidb_table::tables::fill_row_checksum(table, handle, stored_value, decode_context)
                    .map_err(ExecError::from)?;
                req.append_datum(output, &checksum);
            }
        }
    }
    Ok(())
}

/// Go `PointGetExecutor`.
pub struct PointGetExecutor {
    meta: ExecutorMeta,
    /// Go `tblInfo` with its columns and indexes.
    table: std::sync::Arc<TableCommon>,
    /// The snapshot this reader reads (Go's `txn` / `snapshot`); `None`
    /// (as the statement's other loans below) while the executor is kept
    /// between executions ([`Executor::kept_for_reuse`]).
    store: Option<std::sync::Arc<dyn tidb_kv::storage::TableStorage>>,
    /// Go `handle`, set by a handle plan.
    handle: Option<TableHandle>,
    /// Go `idxInfo`'s id and `idxVals`, set by a unique-index plan.
    idx: Option<(i64, Vec<Datum>)>,
    /// Go `partitionNames` resolved to physical ids.
    partition_names: Option<Vec<i64>>,
    /// Go `lock` with its `lockWaitTime`.
    lock: Option<PointLock>,
    /// Go `!StmtCtx.WeakConsistency`: the reporter a missing row answers.
    consistency_report: Option<crate::admin_check::ReportContext>,
    /// The plan's output columns (Go `Schema()` / `columns`) and their compiled
    /// slots for the direct Row V2 path.
    output: std::sync::Arc<PointOutput>,
    /// The statement's row-decode flags and time zone (Go `rowDecoder`'s).
    decode_context: Option<tidb_table::tables::RowDecodeContext>,
    /// Go `done`.
    done: bool,
    produced: tidb_executor_internal_exec::RowCount,
    /// Go `MaskingExprs`.
    masking: Option<PointMasking>,
}

/// What the builder hands a kept point-get tree for its next execution
/// ([`Executor::recreated`]), one part per layer it built.
pub(crate) struct PointGetRecreate {
    /// The statement-kill check over the reader (the builder's `meter`).
    pub(crate) killer: Option<KillerCheckRecreate>,
    /// The snapshot stats the reader registers at `Close`, when the
    /// statement collects runtime stats.
    pub(crate) registration: Option<crate::runtime_stats_groups::PointSnapshotRegistration>,
    /// Go `Recreated`'s `Init(p)` of the reader itself.
    pub(crate) point: Option<PointGetInit>,
}

impl PointGetRecreate {
    /// Whether every layer took its part.
    pub(crate) fn all_taken(&self) -> bool {
        self.killer.is_none() && self.registration.is_none() && self.point.is_none()
    }
}

/// The statement-kill check's per-execution state.
pub(crate) struct KillerCheckRecreate {
    pub(crate) memory: crate::StatementMemory,
    pub(crate) runtime_stats: Option<std::sync::Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStats>>,
    pub(crate) top_profiling: Option<std::sync::Arc<dyn tidb_sessionctx::StatementHooks>>,
}

/// Go `PointGetExecutor.Init(p)` plus `InitSnapshotWithSessCtx`: what the
/// rebound plan and the statement give the kept reader.
pub(crate) struct PointGetInit {
    /// Which table the plan reads, as the statement's catalog has it: only
    /// compared with the table the kept reader holds; a reader kept over
    /// another one is not reused.
    pub(crate) table: *const TableCommon,
    pub(crate) alloc_pool: Option<std::sync::Arc<dyn tidb_chunk::alloc::Allocator>>,
    pub(crate) store: std::sync::Arc<dyn tidb_kv::storage::TableStorage>,
    pub(crate) handle: Option<TableHandle>,
    pub(crate) idx: Option<(i64, Vec<Datum>)>,
    pub(crate) lock: Option<PointLock>,
    pub(crate) consistency_report: Option<crate::admin_check::ReportContext>,
    pub(crate) decode_context: tidb_table::tables::RowDecodeContext,
    pub(crate) masking: Option<PointMasking>,
}

/// A kept point get runs only once recreated.
fn released() -> ExecError {
    ExecError::internal("a kept point get runs before it is recreated")
}

/// Go `PointGetExecutor.MaskingExprs` / `BatchPointGetExec.MaskingExprs`,
/// with the statement context they are evaluated in.
pub(crate) struct PointMasking {
    exprs: Vec<tidb_expr::expression::Expression>,
    ctx: crate::StmtContext,
}

impl PointMasking {
    pub(crate) fn new(exprs: Vec<tidb_expr::expression::Expression>, ctx: crate::StmtContext) -> Self {
        Self { exprs, ctx }
    }
}

/// Go `applyMaskingExprs`: evaluates the masking expressions for each row in
/// the chunk and replaces the original column values with masked values. A
/// locking read's schema goes on with the handle columns its lock needs,
/// which stay as they are.
pub(crate) fn apply_masking_exprs(
    masking: &PointMasking,
    schema: &Schema,
    req: &mut Chunk,
) -> Result<(), ExecError> {
    if masking.exprs.len() > schema.columns.len() {
        return Err(ExecError::internal(format!(
            "masking expr count mismatch: got {}, schema has {} columns",
            masking.exprs.len(),
            schema.columns.len()
        )));
    }
    let field_types: Vec<tidb_datatype::FieldType> = schema
        .columns
        .iter()
        .map(|col| col.ret_type.as_deref().map_or_else(|| tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Null), tidb_datatype::FieldType::clone))
        .collect();
    let mut masked = Chunk::new_chunk_with_capacity(&field_types, req.num_rows());
    for row_idx in 0..req.num_rows() {
        let row = req.get_row(row_idx);
        for (col_idx, expr) in masking.exprs.iter().enumerate() {
            let result = expr.eval(&masking.ctx, row)?;
            masked.append_datum(col_idx, &result);
        }
        for (col_idx, field_type) in field_types.iter().enumerate().skip(masking.exprs.len()) {
            masked.append_datum(col_idx, &row.get_datum(col_idx, field_type));
        }
    }
    req.swap_columns(&mut masked);
    Ok(())
}

impl PointGetExecutor {
    /// Go `buildPointGet` over a handle plan.
    #[must_use]
    pub(crate) fn new_by_handle(
        meta: ExecutorMeta,
        table: std::sync::Arc<TableCommon>,
        store: std::sync::Arc<dyn tidb_kv::storage::TableStorage>,
        handle: TableHandle,
        output: std::sync::Arc<PointOutput>,
        decode_context: tidb_table::tables::RowDecodeContext,
    ) -> Self {
        Self::new(meta, table, store, Some(handle), None, output, decode_context)
    }

    /// Go `buildPointGet` over a unique-index plan.
    #[must_use]
    pub(crate) fn new_by_unique_index(
        meta: ExecutorMeta,
        table: std::sync::Arc<TableCommon>,
        store: std::sync::Arc<dyn tidb_kv::storage::TableStorage>,
        index_id: i64,
        index_values: Vec<Datum>,
        output: std::sync::Arc<PointOutput>,
        decode_context: tidb_table::tables::RowDecodeContext,
    ) -> Self {
        Self::new(meta, table, store, None, Some((index_id, index_values)), output, decode_context)
    }

    #[allow(clippy::too_many_arguments)]
    fn new(
        meta: ExecutorMeta,
        table: std::sync::Arc<TableCommon>,
        store: std::sync::Arc<dyn tidb_kv::storage::TableStorage>,
        handle: Option<TableHandle>,
        idx: Option<(i64, Vec<Datum>)>,
        output: std::sync::Arc<PointOutput>,
        decode_context: tidb_table::tables::RowDecodeContext,
    ) -> Self {
        Self {
            meta,
            table,
            store: Some(store),
            handle,
            idx,
            partition_names: None,
            lock: None,
            consistency_report: None,
            output,
            decode_context: Some(decode_context),
            done: false,
            produced: tidb_executor_internal_exec::RowCount::default(),
            masking: None,
        }
    }

    /// Go `partitionNames`: a global index entry whose row lives elsewhere
    /// answers nothing.
    #[must_use]
    pub(crate) fn with_partition_names(mut self, ids: Option<Vec<i64>>) -> Self {
        self.partition_names = ids;
        self
    }

    /// Go `lock`: the index and record keys this read names are locked
    /// inside `Next`.
    #[must_use]
    pub(crate) fn with_lock(mut self, lock: Option<PointLock>) -> Self {
        self.lock = lock;
        self
    }

    /// Go `e.MaskingExprs = p.MaskingExprs`.
    #[must_use]
    pub(crate) fn with_masking(mut self, masking: Option<PointMasking>) -> Self {
        self.masking = masking;
        self
    }

    /// Go `!StmtCtx.WeakConsistency`: the reporter a missing row answers.
    #[must_use]
    pub(crate) fn with_consistency_report(mut self, report: Option<crate::admin_check::ReportContext>) -> Self {
        self.consistency_report = report;
        self
    }

    /// Go `Next`'s unique-index half: the handle the entry names, with the
    /// index key it was read under (none for a clustered PRIMARY), or no row.
    #[inline(never)] // seldom run: kept out of its hot caller
    fn handle_from_index(
        &mut self,
        index_id: i64,
        index_values: &[Datum],
    ) -> Result<Option<(TableHandle, Option<Vec<u8>>, Option<i64>)>, ExecError> {
        let zone = self.decode_context.as_ref().ok_or_else(released)?.zone().clone();
        if is_common_handle_read(&self.table, index_id) {
            // Go `EncodeUniqueIndexValuesForKey`: a NULL value names no row.
            if index_values.iter().any(Datum::is_null) {
                return Ok(None);
            }
            let handle = self
                .table
                .common_handle_from_values(index_values, &zone)
                .map_err(|error| ExecError::unsupported(format!("common primary key encoding failed: {error:?}")))?;
            return Ok(Some((handle, None, None)));
        }
        // Go `EncodeUniqueIndexKey`.
        let idx_keys = match self.table.encode_unique_index_key(index_id, index_values, &zone) {
            Ok(keys) => Some(keys),
            Err(error) if self.lock.is_some() => {
                return Err(ExecError::unsupported(format!("unique index key encoding failed: {error:?}")));
            }
            Err(_) => None,
        };
        let ignored = if index_is_global(&self.table, index_id) {
            ids_in_ddl_to_ignore(&self.table)
        } else {
            Vec::new()
        };
        // Go: under repeatable read, a global-index key whose snapshot entry
        // already belongs to a partition the running DDL hides
        // (`IDsInDDLToIgnore`) is not locked; under read committed the
        // locking read always runs.
        if !ignored.is_empty() && self.lock.as_ref().is_some_and(|lock| !lock.read_committed) {
            let snapshot = self
                .table
                .lookup_unique_with_partition(self.store.as_deref().ok_or_else(released)?, index_id, index_values, &zone)
                .map_err(|error| ExecError::unsupported(format!("unique index lookup failed: {error:?}")))?;
            if snapshot.is_some_and(|(_, partition)| partition.is_some_and(|pid| ignored.contains(&pid))) {
                return Ok(None);
            }
        }
        // Go: repeatable read locks the index key whether or not it exists
        // (`lockKeyIfNeeded`) and reads it from the lock cache; read
        // committed locks it only if it exists (`lockKeyIfExists`).
        if let (Some(lock), Some(keys)) = (self.lock.clone(), idx_keys.as_ref()) {
            lock.lock(self.store.as_deref().ok_or_else(released)?, keys, lock.read_committed)?;
        }
        let idx_key = idx_keys.and_then(|keys| keys.into_iter().next()).map(|key| key.as_bytes().to_vec());
        let found = self
            .table
            .lookup_unique_with_partition(self.store.as_deref().ok_or_else(released)?, index_id, index_values, &zone)
            .map_err(|error| ExecError::unsupported(format!("unique index lookup failed: {error:?}")))?;
        if found.is_some() {
            // Go: "The injection is used to simulate following scenario: 1.
            // Session A create a point get query but pause before second time
            // `GET` kv from backend 2. Session B create an UPDATE query to
            // update the record that will be obtained in step 1 3. Then point
            // get retrieve data from backend after step 2 finished". Go closes
            // the channel the statement's ctx carries; here the test registers
            // that signal as step1's call.
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/pointGetRepeatableReadTest-step1", |_| {
                tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/executor/pointGetRepeatableReadTest-step1", &mut ());
                // Go: "Wait `UPDATE` finished".
                tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/pointGetRepeatableReadTest-step2", |_| {});
            });
        }
        // Go `checkGlobalIndexPartition`: the entry's partition must be one
        // the statement names and one the running DDL does not hide.
        Ok(found
            .filter(|(_, partition)| {
                match_partition_names(self.partition_names.as_deref(), *partition)
                    && match_partition_names(self.table.read_partitions(), *partition)
                    && !partition.is_some_and(|pid| ignored.contains(&pid))
            })
            .map(|(handle, partition)| (handle, idx_key, partition)))
    }

    /// Go `ReportLookupInconsistent(ctx, 1, 0, []Handle{e.handle},
    /// []Handle{e.handle}, []RecordData{{}})`.
    fn report_missing_row(
        &self,
        report: &crate::admin_check::ReportContext,
        index_id: i64,
        handle: &TableHandle,
        record_key: Option<Vec<u8>>,
        idx_key: Option<Vec<u8>>,
    ) -> ExecError {
        let kv_handle = match crate::admin_check::kv_handle_of(handle) {
            Ok(handle) => handle,
            Err(error) => return ExecError::unsupported(format!("{error:?}")),
        };
        let Some(index) = self.table.plan_indexes().find(|index| index.read().id == index_id) else {
            return ExecError::internal("a unique-index point get lost its index");
        };
        let tbl = self.table.read_meta().clone();
        let idx = index.read().clone();
        let handle_encode = |_: &tidb_kv::Handle| record_key.clone();
        let index_encode = |_: &tidb_logutil_consistency::RecordData| idx_key.clone();
        let reporter = tidb_logutil_consistency::Reporter {
            handle_encode: &handle_encode,
            index_encode: Some(&index_encode),
            tbl: &tbl,
            idx: &idx,
            enable_redact_log: report.enable_redact_log.clone(),
            storage: report.storage.clone(),
        };
        let empty = tidb_logutil_consistency::RecordData { handle: kv_handle.clone(), values: Vec::new() };
        let handles = [kv_handle];
        ExecError::from(reporter.report_lookup_inconsistent(1, 0, &handles, &handles, &[empty]))
    }
}

impl PointGetExecutor {
    /// The row Go `PointGetExecutor.Next` reads, before `applyMaskingExprs`.
    fn next_row(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        if std::mem::replace(&mut self.done, true) {
            return Ok(());
        }
        let (handle, idx_key, partition) = match self.idx.clone() {
            None => {
                // Go: a handle read of a partition the running DDL hides
                // (`IDsInDDLToIgnore`) finds no row.
                let ignored = ids_in_ddl_to_ignore(&self.table);
                if !ignored.is_empty() {
                    let kept: Vec<i64> =
                        self.table.record_physical_ids().into_iter().filter(|id| !ignored.contains(id)).collect();
                    if kept.is_empty() {
                        return Ok(());
                    }
                    std::sync::Arc::make_mut(&mut self.table).restrict_read_to_partitions(&kept);
                }
                let handle = self.handle.clone()
                    .ok_or_else(|| ExecError::unsupported("a point get lost its retained handle"))?;
                (handle, None, None)
            }
            Some((index_id, index_values)) => match self.handle_from_index(index_id, &index_values)? {
                Some(found) => found,
                None => return Ok(()),
            },
        };
        // Go `getAndLock`: "Lock the key before get in RR isolation, then get
        // will get the value from the cache"; read committed locks the key
        // only if it exists (`lockKeyIfExists`).
        // Go uses the partition encoded in a global index entry for both
        // the lock and the read. Keep this route local to this execution.
        let physical_ids = partition.as_ref().map(std::slice::from_ref);
        let record_keys = self.table.record_lock_keys(std::slice::from_ref(&handle), physical_ids);
        if let (Some(lock), Some(keys)) = (self.lock.clone(), record_keys.as_ref()) {
            lock.lock(self.store.as_deref().ok_or_else(released)?, keys, lock.read_committed)?;
        }
        let store = self.store.as_deref().ok_or_else(released)?;
        let value = match partition {
            Some(id) => self.table.stored_record_in_partition(store, id, &handle),
            None => self.table.stored_record(store, &handle),
        }
        .map_err(ExecError::from)?
        .map(|(_, bytes)| bytes);
        let Some(value) = value else {
            // Go: a unique index entry that is not a clustered PRIMARY named
            // a row the table does not hold.
            if let (Some((index_id, _)), Some(report)) = (&self.idx, &self.consistency_report) {
                if !is_common_handle_read(&self.table, *index_id) {
                    let record_key = record_keys
                        .or_else(|| self.table.record_lock_keys(std::slice::from_ref(&handle), None))
                        .and_then(|keys| keys.into_iter().next())
                        .map(|key| key.as_bytes().to_vec());
                    return Err(self.report_missing_row(report, *index_id, &handle, record_key, idx_key));
                }
            }
            return Ok(());
        };
        let decode_context = self.decode_context.as_ref().ok_or_else(released)?;
        self.output.append_row(&mut None, &self.table, partition, decode_context, req, &handle, &value)?;
        self.produced.set(self.produced.get() + 1);
        Ok(())
    }
}

impl Executor for PointGetExecutor {
    fn open(&mut self) -> Result<(), ExecError> {
        self.done = false;
        self.produced.set(0);
        Ok(())
    }

    /// Go `PointGetExecutor.Next`.
    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        self.next_row(req)?;
        if let Some(masking) = &self.masking {
            if req.num_rows() > 0 {
                apply_masking_exprs(masking, self.meta.schema(), req)?;
            }
        }
        Ok(())
    }

    fn close(&mut self) -> Result<(), ExecError> {
        self.done = true;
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

    /// Go `PointGetExecutor.Recreated` -> `Init(p)`: the rebound plan's
    /// handle or index values, its lock, the statement's decoder flags and
    /// snapshot; what the plan alone derives (the output columns and their
    /// decoder) is kept.
    fn recreated(&mut self, recreate: &mut tidb_executor_internal_exec::Recreate<'_>) -> bool {
        let Some(parts) = recreate.builder.downcast_mut::<PointGetRecreate>() else {
            return false;
        };
        let Some(init) = parts.point.take() else {
            return false;
        };
        let PointGetInit { table, alloc_pool, store, handle, idx, lock, consistency_report, decode_context, masking } = init;
        let same_key_kind = match (&self.idx, &idx) {
            (Some((kept, _)), Some((index_id, _))) => kept == index_id,
            (None, None) => self.handle.is_some() && handle.is_some(),
            _ => false,
        };
        if !same_key_kind || !std::ptr::eq(std::sync::Arc::as_ptr(&self.table), table) || self.partition_names.is_some() {
            return false;
        }
        self.meta.set_alloc_pool(alloc_pool);
        self.store = Some(store);
        self.handle = handle;
        self.idx = idx;
        self.lock = lock;
        self.consistency_report = consistency_report;
        self.decode_context = Some(decode_context);
        self.masking = masking;
        self.done = false;
        self.produced.set(0);
        true
    }

    fn kept_for_reuse(&mut self) -> bool {
        if self.partition_names.is_some() {
            return false;
        }
        self.meta.set_alloc_pool(None);
        self.store = None;
        self.lock = None;
        self.consistency_report = None;
        self.decode_context = None;
        self.masking = None;
        true
    }
}


/// What a point or batch point executor reads its rows through, derived from
/// the plan and the table alone: the output columns and Go's
/// `BatchPointGetExec.rowDecoder`. A cached plan keeps it, so its executions
/// share one.
pub struct PointOutput {
    columns: Box<[HandleOutputColumn]>,
    decoder: Option<tidb_table::tables::ChunkDecoder>,
}

impl PointOutput {
    /// The output of `columns` over `table`.
    #[must_use]
    pub fn new(table: &TableCommon, columns: Vec<HandleOutputColumn>) -> Self {
        let decoder = columns
            .iter()
            .map(|output| match output {
                HandleOutputColumn::Stored(offset) => Some(Some(*offset)),
                HandleOutputColumn::ExtraHandle => Some(None),
                HandleOutputColumn::PhysicalTableId | HandleOutputColumn::RowChecksum => None,
            })
            .collect::<Option<Box<[_]>>>()
            .and_then(|outputs| table.chunk_decoder(outputs));
        Self { columns: columns.into(), decoder }
    }

    /// Go `DecodeRowValToChunk`: appends the row `handle` names, stored as
    /// `value`. A row the chunk decoder cannot write (the old format, a
    /// virtual or an extra column) is decoded to datums by `datums` first.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn append_row(
        &self,
        datums: &mut Option<tidb_table::tables::PointRowDecoder>,
        table: &TableCommon,
        physical_id: Option<i64>,
        context: &tidb_table::tables::RowDecodeContext,
        req: &mut Chunk,
        handle: &TableHandle,
        value: &[u8],
    ) -> Result<(), ExecError> {
        if let Some(decoder) = self.decoder.as_ref().filter(|_| tidb_rowcodec::is_new_format(value)) {
            return decoder.decode_to_chunk(table, value, handle, context, req).map_err(ExecError::from);
        }
        let row = datums
            .get_or_insert_with(|| tidb_table::tables::PointRowDecoder::new(table, stored_columns(&self.columns)))
            .decode(table, handle, value, context)
            .map_err(ExecError::from)?;
        append_point_row(table, &self.columns, physical_id, context, req, handle, &row, value)
    }
}

/// The plan's [`crate::point_get::PointOutput`], kept in its memo for the
/// table it was derived over: an execution over the same table shares it.
pub(crate) fn point_output(
    memo: &tidb_planner_core_operator_physicalop::ExecMemo,
    schema: &Schema,
    table: &Arc<crate::TableCommon>,
) -> Result<Arc<crate::point_get::PointOutput>, DriverError> {
    let kept = memo.read(|kept: &PointGetMemo| Arc::ptr_eq(&kept.table, table).then(|| Arc::clone(&kept.output)));
    if let Some(output) = kept.flatten() {
        return Ok(output);
    }
    Ok(Arc::clone(&compile_point_get_memo(memo, schema, table)?.output))
}

/// What a point plan's executor derives from the plan and its table, kept
/// with the (cached) plan: the output columns and their decoder, and Go's
/// `PlanCacheStmt.PointGet.Executor`.
pub(crate) struct PointGetMemo {
    table: Arc<crate::TableCommon>,
    output: Arc<crate::point_get::PointOutput>,
    /// Go `PsStmt.PointGet.Executor`: the tree a clean execution returned,
    /// taken by the next one.
    executor: std::sync::Mutex<Option<Box<dyn Executor>>>,
    /// The result's columns (Go `recordSet.Fields()`), which the plan fixes.
    pub(crate) columns: std::sync::OnceLock<crate::driver::ResultColumns>,
}

impl PointGetMemo {
    fn take_executor(&self) -> Option<Box<dyn Executor>> {
        self.executor.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take()
    }

    /// Keeps `executor`, closed cleanly, for the plan's next execution.
    pub(crate) fn keep_executor(&self, executor: Box<dyn Executor>) {
        *self.executor.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(executor);
    }
}

fn point_get_memo(
    memo: &tidb_planner_core_operator_physicalop::ExecMemo,
    schema: &Schema,
    table: &Arc<crate::TableCommon>,
) -> Result<Arc<PointGetMemo>, DriverError> {
    if let Some(kept) = memo.get::<PointGetMemo>() {
        if Arc::ptr_eq(&kept.table, table) {
            return Ok(kept);
        }
    }
    compile_point_get_memo(memo, schema, table)
}

/// [`point_get_memo`] of a plan's first execution over `table`.
#[inline(never)] // seldom run: kept out of its hot caller
fn compile_point_get_memo(
    memo: &tidb_planner_core_operator_physicalop::ExecMemo,
    schema: &Schema,
    table: &Arc<crate::TableCommon>,
) -> Result<Arc<PointGetMemo>, DriverError> {
    let output = Arc::new(crate::point_get::PointOutput::new(table, table_output_columns(schema, table)?));
    let kept = Arc::new(PointGetMemo {
        table: Arc::clone(table),
        output,
        executor: std::sync::Mutex::new(None),
        columns: std::sync::OnceLock::new(),
    });
    memo.set(Arc::clone(&kept));
    Ok(kept)
}

pub(crate) fn point_range_values(
    range: &tidb_ranger::types::Range,
) -> Result<&[tidb_datatype::Datum], DriverError> {
    if range.low_exclude || range.high_exclude || range.low_val != range.high_val {
        return Err(DriverError::unsupported(
            "a retained point-get range is not one closed key",
        ));
    }
    Ok(&range.low_val)
}

pub(crate) fn point_handles(
    table: &crate::TableCommon,
    ranges: &tidb_ranger::types::Ranges,
    ctx: &crate::StmtContext,
) -> Result<Vec<tidb_table::tables::TableHandle>, DriverError> {
    ranges
        .iter()
        .map(|range| {
            let values = point_range_values(range)?;
            if !table.common_handle_offsets().is_empty() {
                if values.len() != table.common_handle_offsets().len()
                    || values.iter().any(tidb_datatype::Datum::is_null)
                {
                    return Err(DriverError::unsupported(
                        "a retained point-get range does not name one common handle",
                    ));
                }
                let encoded = tidb_codec::encode_key_in_timezone(&ctx.session_zone(), values)
                    .map_err(|_| {
                        DriverError::unsupported(
                            "a retained point-get common handle cannot be encoded",
                        )
                    })?;
                let handle = tidb_kv::CommonHandle::new(encoded).map_err(|_| {
                    DriverError::unsupported("a retained point-get common handle is invalid")
                })?;
                return Ok(tidb_table::tables::TableHandle::Common(
                    handle.encoded().to_vec(),
                ));
            }
            match values {
                [tidb_datatype::Datum::Int(value)] => Ok(tidb_table::tables::TableHandle::Int(*value)),
                [tidb_datatype::Datum::UInt(value)] => {
                    Ok(tidb_table::tables::TableHandle::Int(*value as i64))
                }
                _ => Err(DriverError::unsupported(
                    "a retained point-get range does not name one integer handle",
                )),
            }
        })
        .collect_results()
}

/// The casts of Go `EncodeUniqueIndexValuesForKey`: each key value in its
/// column's type. `false` is Go's `kv.ErrNotExist`: a value its column cannot
/// hold is in no index entry, as a NULL is in none.
fn cast_index_values_for_key(
    table: &crate::TableCommon,
    offsets: &[usize],
    values: &mut [tidb_datatype::Datum],
    ctx: &crate::StmtContext,
) -> Result<bool, DriverError> {
    use tidb_datatype::{Datum, FieldTypeCode};
    for (&offset, value) in offsets.iter().zip(values) {
        let column = table.columns()[offset].read();
        let code = column.field_type.code();
        if matches!(code, FieldTypeCode::String | FieldTypeCode::VarString | FieldTypeCode::Varchar) {
            // `table.CastValue` pads a short BINARY value, which the index
            // entry's own value already is.
            continue;
        }
        let names_enum = code == FieldTypeCode::Enum
            && matches!(value, Datum::String(_) | Datum::Bytes(_) | Datum::BinaryLiteral(_));
        match tidb_table::column::cast_value_or_err(value.clone(), &column.field_type, column.name.original(), ctx) {
            Ok(cast) => *value = cast,
            Err(_) if names_enum => return Ok(false),
            Err(error) => {
                let error = error.to_mysql_error();
                if matches!(
                    error.code,
                    tidb_errno::errcode::ErrDataOutOfRange
                        | tidb_errno::errcode::ErrDataTooLong
                        | tidb_errno::errcode::WarnDataTruncated
                        | tidb_errno::errcode::ErrTruncatedWrongValue
                ) {
                    return Ok(false);
                }
                return Err(error.into());
            }
        }
    }
    Ok(true)
}

pub(crate) fn unique_index_point_values(
    table: &crate::TableCommon,
    index_id: i64,
    ranges: &tidb_ranger::types::Ranges,
    ctx: &crate::StmtContext,
    skip_null: bool,
    keep_order: bool,
    desc: bool,
) -> Result<Vec<Vec<tidb_datatype::Datum>>, DriverError> {
    let index = table
        .plan_indexes()
        .find(|index| index.read().id == index_id)
        .ok_or_else(|| DriverError::unsupported("physical point-get index ID is absent"))?;
    if !index.read().unique || index.has_prefix() {
        return Err(DriverError::unsupported(
            "a retained index point-get requires a non-prefix unique index",
        ));
    }
    let mut encoded_values = Vec::with_capacity(ranges.len());
    let mut seen = std::collections::HashSet::with_capacity(ranges.len());
    let mut kept_null = false;
    for range in ranges {
        let mut values = point_range_values(range)?.to_vec();
        if values.len() != index.column_offsets.len() {
            return Err(DriverError::unsupported(
                "a retained point-get key has the wrong unique-index width",
            ));
        }
        if values.iter().any(tidb_datatype::Datum::is_null)
            || !cast_index_values_for_key(table, &index.column_offsets, &mut values, ctx)?
        {
            if !skip_null && !kept_null {
                kept_null = true;
                encoded_values.push((None, vec![tidb_datatype::Datum::Null; values.len()]));
            }
            continue;
        }
        let encoded = tidb_codec::Encoder::new(table.use_new_collation())
            .encode_key_in_timezone(&ctx.session_zone(), &values)
            .map_err(|_| {
                DriverError::unsupported("a retained unique point-get key cannot be encoded")
            })?;
        if seen.insert(encoded.clone()) {
            encoded_values.push((Some(encoded), values));
        }
    }
    if keep_order {
        encoded_values.sort_by(|left, right| {
            let order = left.0.cmp(&right.0);
            if desc {
                order.reverse()
            } else {
                order
            }
        });
    }
    Ok(encoded_values
        .into_iter()
        .map(|(_, values)| values)
        .collect())
}

/// The physical table a point get reads, or `None` when Go's
/// `PrunePartitions` turns it into a TableDual.
fn point_partition_id(
    point: &PointGetPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Option<i64>, DriverError> {
    let (is_table_dual, partition_idx) = point_prune_partitions(point, catalog, ctx)?;
    if is_table_dual {
        return Ok(None);
    }
    // Go `GetPhysID(tblInfo, PartitionIdx)`.
    let Some(idx) = partition_idx.and_then(|idx| usize::try_from(idx).ok()) else {
        return Ok(Some(point.table_id));
    };
    let table = catalog
        .physical_kv_table_by_id(point.table_id)
        .ok_or_else(|| DriverError::unsupported("point partition logical table is absent"))?;
    let pi = table
        .meta()
        .read()
        .get_partition_info()
        .ok_or_else(|| DriverError::unsupported("point partition metadata is absent"))?;
    let id = pi.read().definitions.snapshot().get(idx).map(|definition| definition.id);
    id.map(Some).ok_or_else(|| DriverError::unsupported("point partition ordinal is out of range"))
}

/// Go `PointGetPlan.PrunePartitions`: `(isTableDual, PartitionIdx)`.
pub(crate) fn point_prune_partitions(
    point: &PointGetPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(bool, Option<isize>), DriverError> {
    let Some(routing) = &point.partition else {
        return Ok((false, None));
    };
    let table = catalog
        .physical_kv_table_by_id(point.table_id)
        .ok_or_else(|| DriverError::unsupported("point partition logical table is absent"))?;
    table
        .partition()
        .ok_or_else(|| DriverError::unsupported("point partition metadata is absent"))?;
    // Go: `_tidb_rowid` + one named partition reads that partition, or
    // nothing while the running DDL hides it (`IDsInDDLToIgnore`).
    if point.index_id.is_none() && !table.read_meta().has_clustered_index() && routing.names.len() == 1 {
        let pi = table
            .meta()
            .read()
            .get_partition_info()
            .ok_or_else(|| DriverError::unsupported("point partition metadata is absent"))?;
        let pi = pi.read();
        for (idx, definition) in pi.definitions.snapshot().iter().enumerate() {
            if definition.name.original().go_lower_eq(&routing.names[0]) {
                if pi.ids_in_ddl_to_ignore().snapshot().contains(&definition.id) {
                    return Ok((true, None));
                }
                return Ok((false, isize::try_from(idx).ok()));
            }
        }
        return Ok((false, None));
    }
    // A GLOBAL index entry names its row's partition, which the source checks
    // against the PARTITION clause; a LOCAL unique index is routed by its key
    // values, as Go's `PointGetPlan.PrunePartitions` does.
    let local_index = match point.index_id {
        Some(index_id) => {
            let index = table
                .plan_indexes()
                .find(|index| index.read().id == index_id)
                .ok_or_else(|| DriverError::unsupported("point partition index is absent"))?;
            if index.read().global {
                return Ok((false, None));
            }
            Some(index.column_offsets.clone())
        }
        None => None,
    };
    // Go `PointGetPlan.PrunePartitions` (`physical_batch_point_get.go:397-412`):
    // only rebuild non-sort-key values when at least one key column uses a
    // non-binary string collation; binary-collated values are already SQL
    // inputs. Flatten top-level CNF items (`AND(...)` from a single surviving
    // DNF arm) before calling `detach_cond_and_build_range_for_partition_in`.
    let needs_partition_rebuild = |columns: &[tidb_expr::column::Column]| {
        columns.iter().any(|column| {
            column.ret_type.as_deref().is_some_and(|ft| {
                ft.eval_type() == tidb_datatype::EvalType::String
                    && !tidb_datatype::is_bin_collation(ft.collation_name())
            })
        })
    };
    let flatten_access_conditions = |conditions: &[tidb_expr::expression::Expression]| {
        conditions
            .iter()
            .flat_map(tidb_expr::expr_util::normal_form::split_cnf_items)
            .collect::<Vec<_>>()
    };
    let route = if let Some(offsets) = local_index {
        let values = match &point.range_rebuild {
            // Original values, not collation sort keys, are the partition
            // expression's inputs.
            Some(tidb_planner_core_operator_physicalop::range_rebuild::PointRangeRebuild::Index(rebuild))
                if needs_partition_rebuild(&rebuild.index_columns) =>
            {
                let access_conditions = flatten_access_conditions(&rebuild.access_conditions);
                let result =
                    tidb_ranger::detacher::detach_cond_and_build_range_for_partition_in(
                        &access_conditions,
                        &rebuild.index_columns,
                        &rebuild.index_column_lengths,
                        0,
                        &tidb_ranger::points::StatementRangerEvaluator(ctx),
                        ctx.ranger_options(),
                    )
                    .map_err(|error| {
                        DriverError::unsupported(format!("point partition range: {error:?}"))
                    })?;
                let [range] = result.ranges.as_slice() else {
                    return Err(DriverError::unsupported(
                        "partition point must rebuild one key",
                    ));
                };
                point_range_values(range)?.to_vec()
            }
            _ => {
                let [range] = point.ranges.as_slice() else {
                    return Err(DriverError::unsupported(
                        "partition point must retain one key",
                    ));
                };
                point_range_values(range)?.to_vec()
            }
        };
        if values.len() != offsets.len() {
            return Err(DriverError::unsupported(
                "partition point key width is invalid",
            ));
        }
        let mut row = vec![tidb_datatype::Datum::Null; table.columns().len()];
        for (&offset, value) in offsets.iter().zip(values) {
            row[offset] = value;
        }
        table.row_partition_route(&row, ctx).map_err(tidb_driver_error::ExecError::from)?
    } else if table.common_handle_offsets().is_empty() {
        let handles = point_handles(&table, &point.ranges, ctx)?;
        if handles.len() != 1 {
            return Err(DriverError::unsupported(
                "partition point must retain one handle",
            ));
        }
        table.handle_partition_routes(&handles, &ctx.session_zone(), ctx).map_err(tidb_driver_error::ExecError::from)?[0]
    } else {
        // Go PointGetPlan.PrunePartitions rebuilds original values only when a
        // key column uses a non-binary collation (whose range values are sort
        // keys rather than SQL partition expression inputs).
        let values = match &point.range_rebuild {
            Some(tidb_planner_core_operator_physicalop::range_rebuild::PointRangeRebuild::Table(rebuild))
                if needs_partition_rebuild(&rebuild.common_handle_columns) =>
            {
                let access_conditions = flatten_access_conditions(&rebuild.access_conditions);
                let result = tidb_ranger::detacher::detach_cond_and_build_range_for_partition_in(
                    &access_conditions,
                    &rebuild.common_handle_columns,
                    &rebuild.common_handle_lengths,
                    0,
                    &tidb_ranger::points::StatementRangerEvaluator(ctx),
                    ctx.ranger_options(),
                )
                .map_err(|error| DriverError::unsupported(format!("point partition range: {error:?}")))?;
                let [range] = result.ranges.as_slice() else {
                    return Err(DriverError::unsupported(
                        "partition point must rebuild one key",
                    ));
                };
                point_range_values(range)?.to_vec()
            }
            _ => {
                let [range] = point.ranges.as_slice() else {
                    return Err(DriverError::unsupported(
                        "partition point must retain one key",
                    ));
                };
                point_range_values(range)?.to_vec()
            }
        };
        if values.len() != table.common_handle_offsets().len() {
            return Err(DriverError::unsupported(
                "partition point key width is invalid",
            ));
        }
        let mut row = vec![tidb_datatype::Datum::Null; table.columns().len()];
        for (&offset, value) in table.common_handle_offsets().iter().zip(values) {
            row[offset] = value;
        }
        table.row_partition_route(&row, ctx).map_err(tidb_driver_error::ExecError::from)?
    };
    // Go: no partition, or one outside the PARTITION clause, is a
    // TableDual with `PartitionIdx` -1.
    Ok(match route.and_then(|(ordinal, _)| {
        (routing.names.is_empty()
            || routing
                .names
                .iter()
                .any(|name| {
                    table.read_meta().get_partition_info().is_some_and(|pi| {
                        pi.read()
                            .definitions
                            .get(ordinal)
                            .name
                            .original()
                            .go_lower_eq(name)
                    })
                }))
        .then_some(ordinal)
    }) {
        Some(ordinal) => (false, isize::try_from(ordinal).ok()),
        None => (true, Some(-1)),
    })
}

/// Go's `PointGetExecutor` / `BatchPointGetExec` with `lock` set: a locking
/// SELECT inside a transaction locks the row each point read returns. The
/// read is built over a schema that also carries the record handle (and the
/// partition id of a partitioned table), `SelectLockExec` takes the locks
/// from those columns, and a projection restores the plan's own columns.
pub(crate) fn with_select_lock(
    plan: &PhysicalPlan,
    select_lock: Option<(tidb_planner_core_operator_logicalop::SelectLockType, u64)>,
    table_id: i64,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    build: impl FnOnce(&PhysicalPlan) -> Result<Box<dyn Executor>, DriverError>,
) -> Result<Box<dyn Executor>, DriverError> {
    use tidb_datatype::{FieldType, FieldTypeCode};
    let Some((lock_type, wait_sec)) = select_lock else {
        return build(plan);
    };
    let Some(selected) = ctx.selected_lock_keys() else {
        return build(plan);
    };
    let (table, single_partition) = locked_table(catalog, table_id).ok_or_else(|| {
        DriverError::unsupported("a locking point read's table ID is absent from the catalog")
    })?;
    let schema = plan_schema(plan)?;
    let mut widened = Schema::clone(&schema);
    let mut next_unique_id = i64::MAX;
    let mut synthetic = |id: i64, field_type: FieldType| {
        let mut column = Column::new(next_unique_id, field_type);
        next_unique_id -= 1;
        column.id = id;
        column
    };
    let mut handle_columns = Vec::new();
    if table.common_handle_offsets().is_empty() {
        handle_columns.push(synthetic(
            tidb_model::column::EXTRA_HANDLE_ID,
            FieldType::new(FieldTypeCode::LongLong),
        ));
    } else {
        for offset in table.common_handle_offsets() {
            let stored = table.columns().get(*offset).ok_or_else(|| {
                DriverError::unsupported("a common handle column is outside its table")
            })?;
            handle_columns.push(synthetic(stored.read().id, stored.read().field_type.clone()));
        }
    }
    let phys_column = (table.partition().is_some() && !single_partition).then(|| {
        synthetic(
            tidb_model::column::EXTRA_PHYS_TBL_ID,
            FieldType::new(FieldTypeCode::LongLong),
        )
    });
    widened.columns.extend(handle_columns.iter().cloned());
    widened.columns.extend(phys_column.iter().cloned());
    let mut widened_plan = plan.clone();
    widened_plan
        .base_mut()
        .base
        .set_schema(Some(widened.clone()));
    let child = build(&widened_plan)?;
    // Go's lock reads the handle by its resolved index (`ResolveIndices`).
    let handle_cols = if table.common_handle_offsets().is_empty() {
        tidb_planner_util::handle_cols::HandleCols::Int(tidb_planner_util::handle_cols::IntHandleCols {
            col: handle_columns[0].clone(),
        })
    } else {
        let tbl_info = table.meta().clone();
        let idx_info = tidb_table::tables::scan_from_infos::find_primary_index(&tbl_info.read())
            .ok_or_else(|| DriverError::unsupported("a common handle table has no primary index"))?;
        tidb_planner_util::handle_cols::HandleCols::Common(tidb_planner_util::handle_cols::CommonHandleCols {
            tbl_info,
            idx_info,
            columns: handle_columns,
        })
    }
    .resolve_indices(&widened)
    .map_err(DriverError::unsupported)?;
    let lock = tidb_planner_core_operator_physicalop::PhysicalLock {
        base: tidb_planner_core_operator_physicalop::BasePhysicalPlan::default(),
        lock: tidb_planner_core_operator_logicalop::lock::SelectLockInfo { lock_type, wait_sec, tables: Vec::new() },
        tbl_id2_handle: std::collections::BTreeMap::from([(table_id, vec![handle_cols])]),
        tbl_id2_phys_tbl_id_col: phys_column
            .into_iter()
            .map(|column| (table_id, column))
            .collect(),
    };
    let locked = select_lock_executor(&lock, child, selected, catalog, ctx)?;
    let expressions = resolve_expressions(
        &schema
            .columns
            .iter()
            .cloned()
            .map(Expression::Column)
            .collect::<Vec<_>>(),
        locked.schema(),
    )?;
    // Id 0 keeps the wrapper out of the runtime statistics: they belong to
    // the point read the plan names.
    let (init_cap, max_chunk_size) = ctx.executor_chunk_sizes();
    let restored = ExecutorMeta::new_shared(schema, 0, init_cap, max_chunk_size);
    Ok(Box::new(ProjectionExec::new(restored, expressions, locked, ctx.clone())))
}

/// Go `PointGetExecutor.lock` / `BatchPointGetExec.lock`: the wait a locking
/// point plan locks its record keys with inside `Next`, before reading them.
/// `None` outside a pessimistic transaction's statement (which has no
/// selected-lock owner) and for a plan that does not lock. A locking
/// SELECT's own `NOWAIT` / `WAIT n` choose the wait. A temporary table's
/// keys are never locked: its rows are this session's alone, and a local
/// one's are not in the store at all.
pub(crate) fn point_lock(
    table: &tidb_table::tables::TableCommon,
    lock: bool,
    select_lock: Option<(tidb_planner_core_operator_logicalop::SelectLockType, u64)>,
    ctx: &crate::StmtContext,
) -> Option<crate::access_path::PointLock> {
    if !lock || table.is_temporary() {
        return None;
    }
    let selected = ctx.selected_lock_keys()?;
    Some(crate::access_path::PointLock {
        wait: select_lock.map_or(selected.default_wait(), |(lock_type, wait_sec)| {
            crate::builder::lock_wait_time(lock_type, wait_sec, selected.default_wait())
        }),
        read_committed: selected.read_committed(),
        lock_state: selected.lock_state(),
        temporary_tables: std::sync::Arc::clone(ctx.txn_temporary_tables()),
        kv_context: ctx.statement_kv_context(),
    })
}

/// Go `buildPointGet` / `buildBatchPointGet`: a cached table read inside
/// its lease reads through `cacheTableSnapshot`.
pub(crate) fn point_store(
    table: &tidb_table::tables::TableCommon,
    ctx: &crate::StmtContext,
) -> std::sync::Arc<dyn tidb_kv::storage::TableStorage> {
    let store = crate::statement_store(ctx);
    match cached_table_data(table, ctx, false) {
        Some(cache) => store.with_cache_table_snapshot(cache).map_or(store, std::sync::Arc::from),
        None => store,
    }
}

/// Go `prefetchPointPlanKeys`' `handlePlan`: the unique-index keys and row
/// keys a point plan reads, after its partition pruning (nothing for a plan
/// whose key matches no partition).
pub(super) fn point_plan_prefetch_keys(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(Vec<Vec<u8>>, Vec<Vec<u8>>), DriverError> {
    let key_error = |error| DriverError::unsupported(format!("unique index key encoding failed: {error:?}"));
    let row_key = |physical_id: i64, handle: &TableHandle| {
        let handle = match handle {
            TableHandle::Int(value) => tidb_tablecodec::table_key::RecordHandle::Int(*value),
            TableHandle::Common(bytes) => tidb_tablecodec::table_key::RecordHandle::Common(bytes.clone()),
        };
        tidb_tablecodec::table_key::encode_row_key_with_handle(physical_id, &handle)
    };
    let mut idx_keys = Vec::new();
    let mut row_keys = Vec::new();
    match plan {
        PhysicalPlan::PointGet(point) => {
            let Some(physical_id) = point_partition_id(point, catalog, ctx)? else {
                return Ok((idx_keys, row_keys));
            };
            let table = catalog
                .physical_kv_table_ref_by_id(physical_id)
                .ok_or_else(|| DriverError::unsupported("physical point-get table ID is absent"))?;
            let table = table_with_plan_index(table, point.index_id, ctx)?;
            if let Some(index_id) = point.index_id {
                for values in unique_index_point_values(&table, index_id, &point.ranges, ctx, false, false, false)? {
                    let keys = table
                        .encode_unique_index_key(index_id, &values, &ctx.session_zone())
                        .map_err(key_error)?;
                    idx_keys.extend(keys.iter().map(|key| key.as_bytes().to_vec()));
                }
            } else {
                for handle in point_handles(&table, &point.ranges, ctx)? {
                    row_keys.push(row_key(physical_id, &handle));
                }
            }
        }
        PhysicalPlan::BatchPointGet(batch) => {
            let table = catalog
                .physical_kv_table_ref_by_id(batch.table_id)
                .ok_or_else(|| DriverError::unsupported("physical batch-point table ID is absent"))?;
            let table = table_with_plan_index(table, batch.index_id, ctx)?;
            if let Some(index_id) = batch.index_id {
                let values = unique_index_point_values(&table, index_id, &batch.ranges, ctx, true, false, false)?;
                let keys = table
                    .unique_batch_index_keys(index_id, &values, &ctx.session_zone(), Some(ctx))
                    .map_err(key_error)?;
                idx_keys.extend(keys.into_iter().flatten().map(|(key, _)| key.as_bytes().to_vec()));
            } else {
                let handles = point_handles(&table, &batch.ranges, ctx)?;
                let routes = batch_partition_routes(batch, &table, ctx)?;
                for (i, handle) in handles.iter().enumerate() {
                    if let Some(physical_id) = routes.as_ref().map_or(Some(batch.table_id), |routes| routes[i]) {
                        row_keys.push(row_key(physical_id, handle));
                    }
                }
            }
        }
        _ => {}
    }
    Ok((idx_keys, row_keys))
}

/// The context a point read decodes its rows under. An error of a virtual
/// generated column names the columns `schema.table.column`, as Go's
/// `ColumnInfos2ColumnsAndNames` names them; a table without one reads no name.
pub(crate) fn point_row_decode_context(
    table: &crate::TableCommon,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> RowDecodeContext {
    let decode = RowDecodeContext::for_query(ctx);
    if table.columns().iter().any(|column| column.generated.as_ref().is_some_and(|generated| !generated.stored)) {
        if let Some((database, name)) = catalog.table_names_by_id(table.meta().read().id) {
            return decode.with_qualifier(&database, &name);
        }
    }
    decode
}

/// What `buildPointGet` and `buildBatchPointGet` do alike before the keys:
/// the table read, the output columns and the snapshot's options.
pub(crate) struct PointRead {
    pub(crate) table: Arc<crate::TableCommon>,
    pub(crate) schema: Arc<Schema>,
    pub(crate) output: Arc<PointOutput>,
    pub(crate) snapshot_stats: Option<tidb_executor_internal_exec::index_usage_reporter::PointSnapshotStats>,
}

impl PointRead {
    pub(crate) fn new(
        plan: &PhysicalPlan,
        table_id: i64,
        index_id: Option<i64>,
        exec_memo: &tidb_planner_core_operator_physicalop::ExecMemo,
        catalog: &SessionExtendedInfoSchema,
        ctx: &crate::StmtContext,
        snapshot_stats: Option<Arc<tikv_client::SnapshotRuntimeStats>>,
    ) -> Result<Self, DriverError> {
        let table = catalog
            .physical_kv_table_ref_by_id(table_id)
            .ok_or_else(|| DriverError::unsupported("a point read's table ID is absent"))?;
        let table = table_with_plan_index(table, index_id, ctx)?.into_owned();
        let snapshot_stats = configure_point_snapshot_read(ctx, plan.point_avg_row_size(true), snapshot_stats);
        let schema = plan_schema(plan)?;
        // A cached table cannot return the commit timestamp.
        if table.cache_status() == tidb_model::TableCacheStatusType::ENABLE {
            validate_cached_table_schema(&schema)?;
        }
        let output = point_output(exec_memo, &schema, &table)?;
        Ok(Self { table, schema, output, snapshot_stats })
    }
}

pub(crate) fn point_get_executor(
    plan: &PhysicalPlan,
    point: &PointGetPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    snapshot_stats: Option<Arc<tikv_client::SnapshotRuntimeStats>>,
) -> Result<Box<dyn Executor>, DriverError> {
    let Some(physical_id) = point_partition_id(point, catalog, ctx)? else {
        return Ok(Box::new(TableDualExec::new(
            meta(ctx, plan, plan_schema(plan)?),
            0,
        )));
    };
    let PointRead { table, schema, output, snapshot_stats } =
        PointRead::new(plan, physical_id, point.index_id, &point.exec_memo, catalog, ctx, snapshot_stats)?;
    if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/assertPointReplicaOption") {
        let assert_scope = val.string();
        if ctx.replica_read().is_closest_read() && assert_scope != ctx.read_replica_scope() {
            panic!("point get replica option fail");
        }
    }
    let executor_meta = ExecutorMeta::new_shared(schema, i64::from(plan.base().base.id()), 1, 1)
        .with_alloc_pool(ctx.chunk_allocator());
    if let Some(index_id) = point.index_id {
        let index_values =
            unique_index_point_values(&table, index_id, &point.ranges, ctx, false, false, false)?;
        if index_values.len() != 1 {
            return Err(DriverError::unsupported(
                "a physical unique-index PointGet does not retain exactly one key",
            ));
        }
        let allowed = point
            .partition
            .as_ref()
            .and_then(|partition| partition_ids_named(&table, &partition.names));
        let child = Box::new(
            PointGetExecutor::new_by_unique_index(
                executor_meta,
                std::sync::Arc::clone(&table),
                point_store(&table, ctx),
                index_id,
                index_values.into_iter().next().expect("checked one key"),
                output.clone(),
                point_row_decode_context(&table, catalog, ctx),
            )
            .with_partition_names(allowed)
            .with_lock(point_lock(&table, point.lock, point.select_lock, ctx))
            .with_masking(point.masking_exprs.clone().map(|exprs| crate::point_get::PointMasking::new(exprs, ctx.clone())))
            .with_consistency_report((!ctx.weak_consistency()).then(|| crate::admin_check::ReportContext::of(ctx))),
        );
        return Ok(wrap_point_index_usage(
            child,
            table,
            catalog,
            ctx,
            Some(index_id),
            PointCommand::Get,
            snapshot_stats,
        ));
    }
    let handles = point_handles(&table, &point.ranges, ctx)?;
    if handles.len() != 1 {
        return Err(DriverError::unsupported(
            "a physical PointGet does not retain exactly one key",
        ));
    }
    let child = Box::new(
        PointGetExecutor::new_by_handle(
            executor_meta,
            std::sync::Arc::clone(&table),
            point_store(&table, ctx),
            handles.into_iter().next().expect("checked one handle"),
            output.clone(),
            point_row_decode_context(&table, catalog, ctx),
        )
        .with_lock(point_lock(&table, point.lock, point.select_lock, ctx))
            .with_masking(point.masking_exprs.clone().map(|exprs| crate::point_get::PointMasking::new(exprs, ctx.clone()))),
    );
    Ok(wrap_point_index_usage(
        child,
        table,
        catalog,
        ctx,
        None,
        PointCommand::Get,
        snapshot_stats,
    ))
}

/// Go `snapshot.SetOption(kv.CollectRuntimeStats, snapshotStats)` beside the
/// point reader's other snapshot options; the reader clears it when it
/// closes.
pub(crate) fn configure_point_snapshot_read(
    ctx: &crate::StmtContext,
    avg_row_bytes: f64,
    snapshot_stats: Option<Arc<tikv_client::SnapshotRuntimeStats>>,
) -> Option<tidb_executor_internal_exec::index_usage_reporter::PointSnapshotStats> {
    let mut options = ctx.snapshot_read_options(avg_row_bytes);
    options.runtime_stats = snapshot_stats.clone().map(tidb_kv::SnapshotRuntimeStatsHandle);
    ctx.txn_store_ref().expect("a statement runs over its session's transaction store").set_snapshot_read_options(options);
    snapshot_stats.map(|stats| tidb_executor_internal_exec::index_usage_reporter::PointSnapshotStats {
        stats,
        sql_cpu_usages: ctx.sql_cpu_usages().cloned(),
    })
}

pub(crate) fn wrap_point_index_usage(
    child: Box<dyn Executor>,
    table: std::sync::Arc<tidb_table::tables::TableCommon>,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    index_id: Option<i64>,
    command: PointCommand,
    snapshot_stats: Option<tidb_executor_internal_exec::index_usage_reporter::PointSnapshotStats>,
) -> Box<dyn Executor> {
    // Go `buildIndexUsageReporter(p, false)` for a PointGet loads nothing,
    // so its read counts against `math.MaxInt32` rows; a BatchPointGet's
    // `LoadTableStats` loads the logical table's, whatever partitions it reads.
    let stats = match command {
        PointCommand::Get => None,
        PointCommand::BatchGet => crate::access_cost::load_table_stats(ctx, catalog, table.table_id()),
    };
    let store = crate::statement_store(ctx);
    Box::new(PointIndexUsageExec::new(
        child,
        table,
        store,
        stats,
        ctx.index_usage_collector().cloned(),
        index_id,
        command,
        snapshot_stats,
    ))
}

/// Go `PointGetExecutor.Close` / `BatchPointGetExec.Close`'s
/// `RuntimeStatsColl.RegisterStats(e.ID(), e.stats)` of the reader's
/// snapshot stats.
pub(crate) fn register_snapshot_stats_on_close(
    executor: Box<dyn Executor>,
    ctx: &crate::StmtContext,
    plan: &PhysicalPlan,
    snapshot_stats: Option<&Arc<tikv_client::SnapshotRuntimeStats>>,
) -> Box<dyn Executor> {
    match point_snapshot_registration(ctx, snapshot_stats) {
        Some(registration) => crate::runtime_stats_groups::RegisterStatsOnClose::wrap_point_snapshot(
            executor,
            i64::from(plan.id()),
            registration,
        ),
        None => executor,
    }
}

/// What a point reader registers at `Close` (Go `e.stats`), when the
/// statement collects runtime stats.
fn point_snapshot_registration(
    ctx: &crate::StmtContext,
    snapshot_stats: Option<&Arc<tikv_client::SnapshotRuntimeStats>>,
) -> Option<crate::runtime_stats_groups::PointSnapshotRegistration> {
    let stats = Arc::clone(snapshot_stats?);
    let source = ctx.executor_runtime_stats_source()?.clone();
    Some(crate::runtime_stats_groups::PointSnapshotRegistration { source, dist_sql_stats: ctx.dist_sql_stats(), stats })
}

/// Go `ExecStmt.PointGet`'s executor: with `useMaxTS` (an autocommit point
/// read at `math.MaxUint64`), the tree a previous execution of the cached
/// plan kept (`PsStmt.PointGet.Executor`), `Recreated` for this one;
/// otherwise a new tree, and the memo to keep it in when Go keeps it (a
/// `PointGetExecutor`, not a table dual, over an unpartitioned table, read
/// at `math.MaxUint64`).
pub(crate) fn build_short_point_get(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(Box<dyn Executor>, Option<Arc<PointGetMemo>>), DriverError> {
    let PhysicalPlan::PointGet(point) = plan else {
        return Ok((build(plan, catalog, ctx)?, None));
    };
    // Go `GetStmtReadTS`, as `build` reads it; a locking read builds the
    // lock around the reader, which is never kept.
    let use_max_ts = point.select_lock.is_none()
        && ctx.txn_store_ref().map(|store| store.stmt_read_ts()).transpose()? == Some(u64::MAX);
    if !use_max_ts {
        return Ok((build(plan, catalog, ctx)?, None));
    }
    let read_ctx = ctx.statement_read_view();
    let read = read_ctx.as_ref().unwrap_or(ctx);
    build_kept_point_get(plan, point, catalog, ctx, read)
}

/// A prepared point get inside a transaction, which Go builds anew every
/// execution (its `ExecStmt.PointGet` is autocommit's): the tree the
/// previous execution of the cached plan kept, recreated for this one over
/// the transaction's snapshot -- the same parts `build` derives from the
/// plan and `ctx` -- or a new tree, kept when it closes. A locking read
/// builds the lock around the reader, which is never kept.
pub(crate) fn build_txn_point_get(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(Box<dyn Executor>, Option<Arc<PointGetMemo>>), DriverError> {
    let PhysicalPlan::PointGet(point) = plan else {
        return Ok((build(plan, catalog, ctx)?, None));
    };
    if point.select_lock.is_some() {
        return Ok((build(plan, catalog, ctx)?, None));
    }
    // Go `buildPointGet`'s `b.getSnapshot()`.
    get_snapshot_ts(ctx)?;
    build_kept_point_get(plan, point, catalog, ctx, ctx)
}

/// The kept tree of `point`'s cached plan recreated over `read`, or a new
/// tree and the memo to keep it in (an unpartitioned table's reader).
fn build_kept_point_get(
    plan: &PhysicalPlan,
    point: &PointGetPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    read: &crate::StmtContext,
) -> Result<(Box<dyn Executor>, Option<Arc<PointGetMemo>>), DriverError> {
    let memo = match catalog.physical_kv_table_ref_by_id(point.table_id) {
        Some(table) if table.read_meta().get_partition_info().is_none() => {
            let table = table_with_plan_index(table, point.index_id, read)?;
            Some((point_get_memo(&point.exec_memo, &*plan_schema(plan)?, &table)?, table))
        }
        _ => None,
    };
    let Some((memo, table)) = memo else {
        return Ok((build(plan, catalog, ctx)?, None));
    };
    if let Some(mut kept) = memo.take_executor() {
        if recreate_point_get(kept.as_mut(), plan, point, &table, catalog, read)? {
            #[cfg(any(test, feature = "test-util"))]
            POINT_GET_EXECUTORS_RECREATED.with(|count| count.set(count.get() + 1));
            return Ok((kept, Some(memo)));
        }
    }
    Ok((build(plan, catalog, ctx)?, Some(memo)))
}

#[cfg(any(test, feature = "test-util"))]
thread_local! {
    /// How many prepared point gets this thread ran on a kept executor.
    pub static POINT_GET_EXECUTORS_RECREATED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Go `PointGetExecutor.Recreated(p, ctx)`: `NewBaseExecutor`,
/// `buildIndexUsageReporter`, `Init(p)` and `InitSnapshotWithSessCtx`,
/// handed to the kept tree's layers; `false` when the tree is not the one
/// `build` makes for `plan` now.
fn recreate_point_get(
    kept: &mut dyn Executor,
    plan: &PhysicalPlan,
    point: &PointGetPlan,
    table: &Arc<crate::TableCommon>,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<bool, DriverError> {
    let source = ctx.executor_runtime_stats_source().cloned();
    let snapshot_stats = source.is_some().then(|| Arc::new(tikv_client::SnapshotRuntimeStats::default()));
    let point_snapshot = configure_point_snapshot_read(ctx, plan.point_avg_row_size(true), snapshot_stats.clone());
    if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/assertPointReplicaOption") {
        let assert_scope = val.string();
        if ctx.replica_read().is_closest_read() && assert_scope != ctx.read_replica_scope() {
            panic!("point get replica option fail");
        }
    }
    let (handle, idx) = match point.index_id {
        Some(index_id) => {
            let mut values = unique_index_point_values(table, index_id, &point.ranges, ctx, false, false, false)?;
            if values.len() != 1 {
                return Err(DriverError::unsupported(
                    "a physical unique-index PointGet does not retain exactly one key",
                ));
            }
            (None, values.pop().map(|values| (index_id, values)))
        }
        None => {
            let mut handles = point_handles(table, &point.ranges, ctx)?;
            if handles.len() != 1 {
                return Err(DriverError::unsupported(
                    "a physical PointGet does not retain exactly one key",
                ));
            }
            (handles.pop(), None)
        }
    };
    let plan_id = i64::from(plan.base().base.id());
    let mut parts = crate::point_get::PointGetRecreate {
        killer: Some(crate::point_get::KillerCheckRecreate {
            memory: ctx.statement_memory(),
            runtime_stats: (plan_id > 0)
                .then(|| source.as_ref().and_then(|source| source.for_executor(plan_id)))
                .flatten(),
            top_profiling: ctx.statement_hooks(),
        }),
        registration: point_snapshot_registration(ctx, snapshot_stats.as_ref()),
        point: Some(crate::point_get::PointGetInit {
            alloc_pool: ctx.chunk_allocator(),
            store: point_store(table, ctx),
            consistency_report: (point.index_id.is_some() && !ctx.weak_consistency())
                .then(|| crate::admin_check::ReportContext::of(ctx)),
            table: Arc::as_ptr(table),
            handle,
            idx,
            lock: point_lock(table, point.lock, point.select_lock, ctx),
            decode_context: point_row_decode_context(table, catalog, ctx),
            masking: point.masking_exprs.clone().map(|exprs| crate::point_get::PointMasking::new(exprs, ctx.clone())),
        }),
    };
    let mut recreate = tidb_executor_internal_exec::Recreate {
        index_usage: Some(tidb_executor_internal_exec::index_usage_reporter::PointIndexUsageRecreate {
            store: crate::statement_store(ctx),
            collector: ctx.index_usage_collector().cloned(),
            snapshot_stats: point_snapshot,
        }),
        builder: &mut parts,
    };
    let recreated = kept.recreated(&mut recreate);
    Ok(recreated && recreate.index_usage.is_none() && parts.all_taken())
}
