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
        self.table.note_keys_read(1).map_err(ExecError::from)?;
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

    fn table_access(&mut self) -> Option<&mut dyn tidb_executor_internal_exec::table_access::TableAccess> {
        Some(self)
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

/// A point get refuses every offer by taking the fail-closed defaults: its
/// key is fixed by the statement text and nothing is scanned.
impl tidb_executor_internal_exec::table_access::TableAccess for PointGetExecutor {}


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
