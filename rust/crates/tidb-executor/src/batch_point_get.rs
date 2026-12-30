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

//! Go `pkg/executor/batch_point_get.go`: `BatchPointGetExec`, the rows of a
//! handle list or of the handles a unique index's entries name, read with
//! one `BatchGet` on the first `Next` (`initialize`) and decoded a chunk at a
//! time.

use tidb_hack::collect::CollectResults;
use std::sync::Arc;
use tidb_executor_internal_exec::index_usage_reporter::PointCommand;
use crate::table_dual::TableDualExec;
use tidb_hack::GoCaseCompare;
use tidb_planner_core_operator_physicalop::BatchPointGetPlan;
use tidb_planner_core_operator_physicalop::PhysicalPlan;
use tidb_infoschema::SessionExtendedInfoSchema;
use crate::driver::DriverError;
use crate::builder::{meta, plan_schema, table_with_plan_index};
use crate::point_get::{point_handles, point_lock, PointRead, point_range_values, point_row_decode_context, point_store, unique_index_point_values, wrap_point_index_usage};
use tidb_chunk::chunk::Chunk;
use tidb_datatype::{Datum, FieldType};
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::schema::Schema;
use tidb_table::tables::{TableCommon, TableHandle};

use crate::access_path::PointLock;
use crate::point_get::{is_common_handle_read, match_partition_names, PointOutput};

/// Go `BatchPointGetExec`.
pub struct BatchPointGetExec {
    meta: ExecutorMeta,
    /// Go `tblInfo` with its columns and indexes.
    table: std::sync::Arc<TableCommon>,
    /// The snapshot this reader reads (Go's `txn` / `snapshot`).
    store: std::sync::Arc<dyn tidb_kv::storage::TableStorage>,
    /// Go `handles`: a handle plan's list, or the handles `initialize`
    /// resolved from the index.
    handles: Vec<TableHandle>,
    /// Go `planPhysIDs`: one physical partition per handle, when routed.
    partition_ids: Option<Vec<i64>>,
    /// Go `idxInfo`'s id and `idxVals`, set by a unique-index plan.
    idx: Option<(i64, Vec<Vec<Datum>>)>,
    /// Go `partitionNames` resolved to physical ids.
    partition_names: Option<Vec<i64>>,
    /// Go `lock` with its `waitTime`.
    lock: Option<PointLock>,
    /// Go `!StmtCtx.WeakConsistency`: the reporter a missing row answers.
    consistency_report: Option<crate::admin_check::ReportContext>,
    /// The plan's output columns with Go's `rowDecoder`.
    output: std::sync::Arc<PointOutput>,
    decode_context: tidb_table::tables::RowDecodeContext,
    /// Go `values`: the rows read by `initialize`, aligned with `handles`.
    values: Option<tidb_table::tables::PointReadValues>,
    /// Decodes the rows `output` cannot write straight into the chunk.
    datums: Option<tidb_table::tables::PointRowDecoder>,
    /// Go `index`: the next handle `Next` emits.
    index: usize,
    initialized: bool,
    produced: tidb_executor_internal_exec::RowCount,
    /// Go `MaskingExprs`.
    masking: Option<crate::point_get::PointMasking>,
}

impl BatchPointGetExec {
    /// Go `buildBatchPointGet` over a handle plan.
    #[must_use]
    pub fn new_by_handles(
        meta: ExecutorMeta,
        table: std::sync::Arc<TableCommon>,
        store: std::sync::Arc<dyn tidb_kv::storage::TableStorage>,
        handles: Vec<TableHandle>,
        output: std::sync::Arc<PointOutput>,
        decode_context: tidb_table::tables::RowDecodeContext,
    ) -> Self {
        Self::new(meta, table, store, handles, None, output, decode_context)
    }

    /// Go `buildBatchPointGet` over a unique-index plan.
    #[must_use]
    pub(crate) fn new_by_unique_index(
        meta: ExecutorMeta,
        table: std::sync::Arc<TableCommon>,
        store: std::sync::Arc<dyn tidb_kv::storage::TableStorage>,
        index_id: i64,
        index_values: Vec<Vec<Datum>>,
        output: std::sync::Arc<PointOutput>,
        decode_context: tidb_table::tables::RowDecodeContext,
    ) -> Self {
        Self::new(meta, table, store, Vec::new(), Some((index_id, index_values)), output, decode_context)
    }

    fn new(
        meta: ExecutorMeta,
        table: std::sync::Arc<TableCommon>,
        store: std::sync::Arc<dyn tidb_kv::storage::TableStorage>,
        handles: Vec<TableHandle>,
        idx: Option<(i64, Vec<Vec<Datum>>)>,
        output: std::sync::Arc<PointOutput>,
        decode_context: tidb_table::tables::RowDecodeContext,
    ) -> Self {
        Self {
            meta,
            table,
            store,
            handles,
            partition_ids: None,
            idx,
            partition_names: None,
            lock: None,
            consistency_report: None,
            output,
            decode_context,
            values: None,
            datums: None,
            index: 0,
            initialized: false,
            produced: tidb_executor_internal_exec::RowCount::default(),
            masking: None,
        }
    }

    /// Go `planPhysIDs`.
    #[must_use]
    pub(crate) fn with_partition_ids(mut self, ids: Option<Vec<i64>>) -> Self {
        self.partition_ids = ids;
        self
    }

    /// Go `partitionNames`.
    #[must_use]
    pub(crate) fn with_partition_names(mut self, ids: Option<Vec<i64>>) -> Self {
        self.partition_names = ids;
        self
    }

    /// Go `e.MaskingExprs = plan.MaskingExprs`.
    #[must_use]
    pub(crate) fn with_masking(mut self, masking: Option<crate::point_get::PointMasking>) -> Self {
        self.masking = masking;
        self
    }

    /// Go `lock` with its `waitTime`.
    #[must_use]
    pub(crate) fn with_lock(mut self, lock: Option<PointLock>) -> Self {
        self.lock = lock;
        self
    }

    /// Go `!StmtCtx.WeakConsistency`: the reporter a missing row answers.
    #[must_use]
    pub(crate) fn with_consistency_report(mut self, report: Option<crate::admin_check::ReportContext>) -> Self {
        self.consistency_report = report;
        self
    }

    /// Go `initialize`'s unique-index half: the handles the entries name
    /// (`indexKeys` aligned with them), and the index keys that named no row.
    #[allow(clippy::type_complexity)]
    fn handles_from_index(
        &mut self,
        index_id: i64,
        index_values: &[Vec<Datum>],
    ) -> Result<(Vec<TableHandle>, Vec<Option<tidb_kv::Key>>, Vec<tidb_kv::Key>), ExecError> {
        let zone = self.decode_context.zone().clone();
        if is_common_handle_read(&self.table, index_id) {
            let handles = index_values
                .iter()
                .filter(|values| !values.iter().any(Datum::is_null))
                .map(|values| crate::point_get::common_handle_of(&self.table, values, &zone))
                .collect::<Result<Vec<_>, _>>()?;
            return Ok((handles, Vec::new(), Vec::new()));
        }
        let keys = self
            .table
            .unique_batch_index_keys(index_id, index_values, &zone, Some(self.decode_context.expression()))
            .map_err(|error| ExecError::unsupported(format!("unique index batch lookup failed: {error:?}")))?;
        let looked_up = self
            .table
            .lookup_unique_index_keys(&*self.store, &keys)
            .map_err(|error| ExecError::unsupported(format!("unique index batch lookup failed: {error:?}")))?;
        // Go: a global index's entries for partitions the running DDL hides
        // (`IDsInDDLToIgnore`) name no row; repeatable read still locks their
        // keys, as those of the other entries that name none.
        let ignored_partition_ids = if crate::point_get::index_is_global(&self.table, index_id) {
            crate::point_get::ids_in_ddl_to_ignore(&self.table)
        } else {
            Vec::new()
        };
        let mut found = Vec::new();
        let mut index_keys = Vec::new();
        let mut missing_index_keys = Vec::new();
        for (key, entry) in keys.into_iter().zip(looked_up) {
            let key = key.map(|(key, _)| key);
            match entry {
                Some((_, Some(partition))) if ignored_partition_ids.contains(&partition) => missing_index_keys.extend(key),
                Some((handle, partition)) if match_partition_names(self.partition_names.as_deref(), partition) => {
                    found.push((handle, partition));
                    index_keys.push(key);
                }
                _ => missing_index_keys.extend(key),
            }
        }
        // Each row reads from the partition its key routed to (or its global
        // entry recorded), as Go's second BatchGet does.
        if self.table.partition().is_some() && found.iter().all(|(_, partition)| partition.is_some()) {
            self.partition_ids = Some(found.iter().filter_map(|(_, id)| *id).collect());
        }
        if let Some(lock) = &self.lock {
            self.partition_ids.iter().flatten().for_each(|pid| lock.update_delta_for_table_id(*pid));
        }
        Ok((found.into_iter().map(|(handle, _)| handle).collect(), index_keys, missing_index_keys))
    }

    /// The record keys of the handles at `positions`, then their index keys.
    fn lock_keys_at(
        record_keys: &[tidb_kv::Key],
        index_keys: &[Option<tidb_kv::Key>],
        positions: &[usize],
    ) -> Vec<tidb_kv::Key> {
        let mut keys: Vec<tidb_kv::Key> =
            positions.iter().filter_map(|position| record_keys.get(*position).cloned()).collect();
        keys.extend(positions.iter().filter_map(|position| index_keys.get(*position).cloned().flatten()));
        keys
    }

    /// Go `BatchPointGetExec.initialize`.
    fn initialize(&mut self) -> Result<(), ExecError> {
        let mut index_keys = Vec::new();
        let mut missing_index_keys = Vec::new();
        let mut common_handle_read = true;
        if let Some((index_id, index_values)) = self.idx.clone() {
            common_handle_read = is_common_handle_read(&self.table, index_id);
            let (handles, keys, missing) = self.handles_from_index(index_id, &index_values)?;
            self.handles = handles;
            index_keys = keys;
            missing_index_keys = missing;
            if !common_handle_read {
                // Go: "The injection is used to simulate following scenario:
                // 1. Session A create a point get query but pause before second
                // time `GET` kv from backend 2. Session B create an UPDATE query
                // to update the record that will be obtained in step 1 3. Then
                // point get retrieve data from backend after step 2 finished".
                // Go closes the channel the statement's ctx carries; here the
                // test registers that signal as step1's call.
                tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/batchPointGetRepeatableReadTest-step1", |_| {
                    tidb_failpoint::inject_call(
                        "github.com/pingcap/tidb/pkg/executor/batchPointGetRepeatableReadTest-step1",
                        &mut (),
                    );
                    // Go: "Wait `UPDATE` finished".
                    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/batchPointGetRepeatableReadTest-step2", |_| {});
                });
            }
            if self.handles.is_empty() {
                // Go: with no row found, repeatable read still locks every
                // named index key.
                if let Some(lock) = self.lock.clone().filter(|lock| !lock.read_committed) {
                    lock.lock(&*self.store, &missing_index_keys, false)?;
                }
                return Ok(());
            }
        }
        if self.partition_ids.as_ref().is_some_and(|ids| ids.len() != self.handles.len()) {
            return Err(ExecError::unsupported("batch point partition routes lost alignment"));
        }
        // Go: "Lock all keys in repeatable read isolation. For read
        // consistency, only lock exist keys", after reading them.
        let record_keys = self.lock.as_ref().and_then(|_| self.table.record_lock_keys(&self.handles, self.partition_ids.as_deref()));
        let mut locked_before_read = false;
        if let (Some(lock), Some(record_keys)) = (self.lock.clone(), record_keys.as_ref()) {
            if !lock.read_committed {
                let positions: Vec<usize> = (0..self.handles.len()).collect();
                let mut keys = Self::lock_keys_at(record_keys, &index_keys, &positions);
                keys.extend(missing_index_keys.iter().cloned());
                lock.lock(&*self.store, &keys, false)?;
                locked_before_read = true;
            }
        }
        // Go's second `BatchGet`: every handle's row at once, so the storage
        // layer can schedule regions concurrently.
        let rows = self
            .table
            .stored_records_batched(&*self.store, &self.handles, self.partition_ids.as_deref())
            .map_err(ExecError::from)?;
        let tidb_table::tables::PointReadValues::Batch { keys: found_keys, .. } = &rows else {
            return Err(ExecError::internal("a batch point read answered a single row"));
        };
        // Go: the first handle a unique index (not a clustered PRIMARY) named
        // whose row is empty is a lookup inconsistency. A handle's key is
        // kept only when its row was found.
        if let (Some((index_id, _)), Some(report), false) = (&self.idx, &self.consistency_report, common_handle_read) {
            if let Some(i) = found_keys.iter().position(Option::is_none) {
                let record_key = self
                    .table
                    .record_lock_keys(&self.handles, self.partition_ids.as_deref())
                    .and_then(|keys| keys.into_iter().nth(i))
                    .map(|key| key.as_bytes().to_vec());
                let idx_key = index_keys.get(i).cloned().flatten().map(|key| key.as_bytes().to_vec());
                return Err(self.report_missing_row(report, *index_id, i, record_key, idx_key));
            }
        }
        // Go `initialize` under read committed: "Lock exists keys only", the
        // found rows and their index keys. A partitioned read whose handles
        // were not routed to one partition could name no key before reading
        // and locks what it found.
        if let Some(lock) = self.lock.clone().filter(|_| !locked_before_read) {
            let mut lock_record_keys = vec![tidb_kv::Key::default(); found_keys.len()];
            let mut positions = Vec::new();
            for (position, key) in found_keys.iter().enumerate() {
                if let Some(key) = key {
                    lock_record_keys[position] = key.clone();
                    positions.push(position);
                }
            }
            let keys = Self::lock_keys_at(&lock_record_keys, &index_keys, &positions);
            lock.lock(&*self.store, &keys, false)?;
        }
        self.values = Some(rows);
        Ok(())
    }

    /// Go `ReportLookupInconsistent(ctx, 1, 0, e.handles[i:i+1], e.handles,
    /// []RecordData{{}})`.
    fn report_missing_row(
        &self,
        report: &crate::admin_check::ReportContext,
        index_id: i64,
        i: usize,
        record_key: Option<Vec<u8>>,
        idx_key: Option<Vec<u8>>,
    ) -> ExecError {
        let handles: Vec<tidb_kv::Handle> =
            match self.handles.iter().map(crate::admin_check::kv_handle_of).collect() {
                Ok(handles) => handles,
                Err(error) => return ExecError::unsupported(format!("{error:?}")),
            };
        let Some(index) = self.table.plan_indexes().find(|index| index.read().id == index_id) else {
            return ExecError::internal("a unique-index batch point get lost its index");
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
        let empty = tidb_logutil_consistency::RecordData { handle: handles[i].clone(), values: Vec::new() };
        ExecError::from(reporter.report_lookup_inconsistent(1, 0, &handles[i..=i], &handles, &[empty]))
    }
}

impl Executor for BatchPointGetExec {
    fn open(&mut self) -> Result<(), ExecError> {
        self.index = 0;
        self.produced.set(0);
        self.values = None;
        self.datums = None;
        self.initialized = false;
        if self.idx.is_some() {
            self.handles.clear();
            self.partition_ids = None;
        }
        Ok(())
    }

    /// Go `BatchPointGetExec.Next`.
    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        if !std::mem::replace(&mut self.initialized, true) {
            self.initialize()?;
            if let Some(lock) = &self.lock {
                lock.update_delta_for_table_id(self.table.table_id());
            }
        }
        while !req.is_full() && self.index < self.handles.len() {
            let index = self.index;
            // A handle with no row is simply absent from the answer.
            let value = self.values.as_ref().and_then(|values| values.get(index));
            if let Some(value) = value {
                let handle = &self.handles[index];
                let physical_id = self.partition_ids.as_ref().and_then(|ids| ids.get(index)).copied();
                self.output.append_row(&mut self.datums, &self.table, physical_id, &self.decode_context, req, handle, value)?;
                self.produced.set(self.produced.get() + 1);
            }
            // Go advances only after successfully decoding the current value.
            self.index += 1;
        }
        if let Some(masking) = &self.masking {
            if req.num_rows() > 0 {
                crate::point_get::apply_masking_exprs(masking, self.meta.schema(), req)?;
            }
        }
        Ok(())
    }

    fn close(&mut self) -> Result<(), ExecError> {
        self.values = None;
        self.datums = None;
        self.initialized = true;
        self.index = self.handles.len();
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

/// Go `BatchPointGetExec.initialize`'s `slices.SortFunc(e.handles, less)`.
/// Unsigned integer handles compare their stored bits, while signed and
/// common handles use their natural order.
pub(crate) fn sort_handles_for_keep_order(
    handles: &mut [TableHandle],
    desc: bool,
    unsigned_pk_is_handle: bool,
) {
    handles.sort_by(|left, right| {
        let ordering = if unsigned_pk_is_handle {
            match (left, right) {
                (TableHandle::Int(left), TableHandle::Int(right)) => {
                    (*left as u64).cmp(&(*right as u64))
                }
                _ => left.cmp(right),
            }
        } else {
            left.cmp(right)
        };
        if desc {
            ordering.reverse()
        } else {
            ordering
        }
    });
}

/// The routing half of Go `BatchPointGetPlan.PrunePartitionsAndValues`: the
/// partition each range's key reads (`None`: it has none), or `None` for a
/// batch that is not routed: an ordinary table, one partition of a statically
/// pruned read, or a global index, whose entries name their rows' partitions.
pub(crate) fn batch_partition_routes(
    batch: &BatchPointGetPlan,
    table: &crate::TableCommon,
    ctx: &crate::StmtContext,
) -> Result<Option<Vec<Option<i64>>>, DriverError> {
    if table.partition().is_none() || table.read_meta().id != batch.table_id {
        return Ok(None);
    }
    let offsets = match batch.index_id {
        Some(index_id) => {
            let index = table
                .plan_indexes()
                .find(|index| index.read().id == index_id)
                .ok_or_else(|| DriverError::unsupported("batch point partition index is absent"))?;
            if index.read().global {
                return Ok(None);
            }
            index.column_offsets.as_slice()
        }
        None if table.common_handle_offsets().is_empty() => {
            // An integer handle routes as the handle column's value.
            let handles = point_handles(table, &batch.ranges, ctx)?;
            let routes = table
                .handle_partition_routes(&handles, &ctx.session_zone(), ctx)
                .map_err(tidb_driver_error::ExecError::from)?;
            return Ok(Some(routes.into_iter().map(|route| route.map(|(_, id)| id)).collect()));
        }
        None => table.common_handle_offsets(),
    };
    // Go `getPartitionIdxs`.
    batch
        .ranges
        .iter()
        .map(|range| {
            let mut row = vec![tidb_datatype::Datum::Null; table.columns().len()];
            for (&offset, value) in offsets.iter().zip(point_range_values(range)?) {
                row[offset] = value.clone();
            }
            // "Skip on any error, like: No matching partition, overflow etc."
            Ok(table.row_partition_route(&row, ctx).ok().flatten().map(|(_, id)| id))
        })
        .collect_results()
        .map(Some)
}

/// Go `BatchPointGetPlan.PrunePartitionsAndValues`: keeps the keys that have
/// a partition beside the partitions they read. When none has one the keys
/// stay and the partitions are empty (Go's TableDual answer).
pub(crate) fn prune_batch_partitions(
    batch: &mut BatchPointGetPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(), DriverError> {
    let table = batch_table(batch, catalog)?;
    if table.partition().is_none() {
        return Ok(());
    }
    let table = table_with_plan_index(table, batch.index_id, ctx)?;
    let Some(routes) = batch_partition_routes(batch, &table, ctx)? else {
        batch.partition_ids = None;
        return Ok(());
    };
    let ids: Vec<i64> = routes.iter().flatten().copied().collect();
    if !ids.is_empty() && ids.len() != routes.len() {
        let mut routes = routes.iter();
        batch.ranges.retain(|_| routes.next().is_some_and(Option::is_some));
    }
    batch.partition_ids = Some(ids);
    Ok(())
}

/// Go `matchPartitionNames`' id set: the physical ids the PARTITION clause
/// names, or `None` when it names none.
pub(crate) fn partition_ids_named(table: &tidb_table::tables::TableCommon, names: &[String]) -> Option<Vec<i64>> {
    if names.is_empty() {
        return None;
    }
    let pi = table.read_meta().get_partition_info()?;
    let definitions = pi.read().definitions.snapshot();
    Some(
        definitions
            .iter()
            .filter(|definition| {
                names.iter().any(|name| definition.name.original().go_lower_eq(name))
            })
            .map(|definition| definition.id)
            .collect(),
    )
}

pub(crate) fn batch_point_get_executor(
    plan: &PhysicalPlan,
    batch: &BatchPointGetPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    snapshot_stats: Option<Arc<tikv_client::SnapshotRuntimeStats>>,
) -> Result<Box<dyn Executor>, DriverError> {
    if batch.partition_ids.as_ref().is_some_and(Vec::is_empty) {
        return Ok(Box::new(TableDualExec::new(
            meta(ctx, plan, plan_schema(plan)?),
            0,
        )));
    }
    let PointRead { table, schema, output, snapshot_stats } =
        PointRead::new(plan, batch.table_id, batch.index_id, &batch.exec_memo, catalog, ctx, snapshot_stats)?;
    if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/assertBatchPointReplicaOption") {
        let assert_scope = val.string();
        if ctx.replica_read().is_closest_read() && assert_scope != ctx.read_replica_scope() {
            panic!("batch point get replica option fail");
        }
    }
    // Go buildBatchPointGet sizes both capacities to the retained access keys.
    let capacity = batch.ranges.len();
    let executor_meta =
        ExecutorMeta::new_shared(schema, i64::from(plan.base().base.id()), capacity, capacity)
            .with_alloc_pool(ctx.get_chunk_allocator());
    if let Some(index_id) = batch.index_id {
        let index_values = unique_index_point_values(
            &table,
            index_id,
            &batch.ranges,
            ctx,
            true,
            batch.keep_order,
            batch.desc,
        )?;
        let allowed = partition_ids_named(&table, &batch.partition_names);
        let child = Box::new(
            BatchPointGetExec::new_by_unique_index(
                executor_meta,
                std::sync::Arc::clone(&table),
                point_store(&table, ctx, batch.lock),
                index_id,
                index_values,
                output,
                point_row_decode_context(&table, catalog, ctx),
            )
            .with_partition_names(allowed)
            .with_lock(point_lock(&table, batch.lock, batch.select_lock, ctx))
            .with_masking(batch.masking_exprs.clone().map(|exprs| crate::point_get::PointMasking::new(exprs, ctx.clone())))
            .with_consistency_report((!ctx.weak_consistency()).then(|| crate::admin_check::ReportContext::of(ctx))),
        );
        return Ok(wrap_point_index_usage(
            child,
            table,
            catalog,
            ctx,
            Some(index_id),
            PointCommand::BatchGet,
            snapshot_stats,
        ));
    }
    let mut handles = point_handles(&table, &batch.ranges, ctx)?;
    let routes = if let Some(ids) = &batch.partition_ids {
        if ids.len() != handles.len() {
            return Err(DriverError::unsupported(
                "batch point partition routes lost alignment",
            ));
        }
        Some(
            handles
                .iter()
                .cloned()
                .zip(ids.iter().copied())
                .collect::<std::collections::HashMap<_, _>>(),
        )
    } else {
        None
    };
    let mut seen = std::collections::HashSet::with_capacity(handles.len());
    handles.retain(|handle| seen.insert(handle.clone()));
    if batch.keep_order {
        let unsigned_pk_is_handle = table
            .pk_handle_offset()
            .and_then(|offset| table.columns().get(offset))
            .is_some_and(|column| column.read().field_type.is_unsigned());
        sort_handles_for_keep_order(&mut handles, batch.desc, unsigned_pk_is_handle);
    }
    let partition_ids = routes.map(|routes| handles.iter().map(|handle| routes[handle]).collect());
    let child = Box::new(
        BatchPointGetExec::new_by_handles(
            executor_meta,
            std::sync::Arc::clone(&table),
            point_store(&table, ctx, batch.lock),
            handles,
            output,
            point_row_decode_context(&table, catalog, ctx),
        )
        .with_partition_ids(partition_ids)
        .with_lock(point_lock(&table, batch.lock, batch.select_lock, ctx))
            .with_masking(batch.masking_exprs.clone().map(|exprs| crate::point_get::PointMasking::new(exprs, ctx.clone()))),
    );
    Ok(wrap_point_index_usage(
        child,
        table,
        catalog,
        ctx,
        None,
        PointCommand::BatchGet,
        snapshot_stats,
    ))
}

pub(crate) fn batch_table<'a>(
    batch: &BatchPointGetPlan,
    catalog: &'a SessionExtendedInfoSchema,
) -> Result<std::borrow::Cow<'a, std::sync::Arc<TableCommon>>, DriverError> {
    catalog
        .physical_kv_table_ref_by_id(batch.table_id)
        .ok_or_else(|| DriverError::unsupported("physical batch-point table ID is absent"))
}
