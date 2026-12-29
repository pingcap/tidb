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

//! Go `pkg/executor/check_table_mv_index.go`: the fast check of a
//! multi-valued index. Both sides are read by coprocessor scans, every index
//! key a row files is hashed, and the hashes are compared as a whole, then by
//! bucket, then key by key for the handles of one bucket. TiKV hashes the
//! handles that choose the bucket when it can, so that a bucketed scan answers
//! only the bucket's rows, and several workers process a scan's chunks.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_chunk::row::Row;
use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_ddl_copr::{new_cop_context_single_index, CopContextBase, CopContextSingleIndex, ExprContext};
use tidb_distsql::remote_scan::PushdownStatementContext;
use tidb_distsql::select_response::SelectResponseIter;
use tidb_driver_error::panic_recovery::ErrorGroupWithRecover;
use tidb_driver_error::ExecError;
use tidb_expr::column::Column;
use tidb_expr::constant::Constant;
use tidb_expr::expression::Expression;
use tidb_kv::{Handle, KeyRange, PartitionHandle};
use tidb_logutil_consistency::RecordData;
use tidb_memory::Tracker;
use tidb_model::{ColumnInfo, GoShared, IndexInfo, TableInfo};
use tidb_murmur3::{sum64, Hash128, Hasher128};
use tidb_planner_util::handle_cols::{new_int_handle_cols, CommonHandleCols, HandleCols};
use tidb_proto::tipb;
use tidb_table::tables::{Index, TableCommon};
use tidb_terror::MysqlError;

use crate::fast_check_table::FastCheckTableExec;
use crate::range_group_merge::SelectResult;
use crate::{DriverError, StmtContext};

/// Go `mvCheckBucket`.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct MvCheckBucket {
    xor: Hash128,
    count: i64,
}

impl MvCheckBucket {
    /// Go `mvCheckBucket.add`.
    fn add(&mut self, hash: Hash128) {
        self.xor.h1 ^= hash.h1;
        self.xor.h2 ^= hash.h2;
        self.count += 1;
    }
}

/// Go `mvHandleEntries`: the values of every index key one handle files.
struct MvHandleEntries {
    handle: Handle,
    entries: BTreeMap<Vec<u8>, Vec<Datum>>,
}

/// One side's handles, by [`mv_handle_map_key`], which orders them as Go's
/// `Handle.Compare` does.
type MvEntries = BTreeMap<Vec<u8>, MvHandleEntries>;

/// Go `mvCheckTarget`.
struct MvCheckTarget {
    /// Go `phyTables`: the physical tables of the table side. One for a table
    /// without partitions or a partition's own index, every partition for a
    /// global index.
    phy_tables: Vec<i64>,
    /// Go `indexPhyID`: the physical table ID of the index scan.
    index_phy_id: i64,
}

/// Go `mvIndexEntryHash`: a 128-bit digest of the key, the handle and, for a
/// global index, the partition. It is not linear, so two rows whose entries
/// were swapped do not cancel out under XOR.
fn mv_index_entry_hash(key: &[u8], handle_encoded: &[u8], global_phy_id: Option<i64>) -> Hash128 {
    let mut hash = Hasher128::default();
    hash.write(&(key.len() as u32).to_be_bytes());
    hash.write(key);
    hash.write(&(handle_encoded.len() as u32).to_be_bytes());
    hash.write(handle_encoded);
    if let Some(phy_id) = global_phy_id {
        hash.write(&phy_id.to_be_bytes());
    }
    hash.finish()
}

/// Go `mvIndexHandleHash`.
fn mv_index_handle_hash(handle_encoded: &[u8], global_phy_id: Option<i64>) -> u64 {
    match global_phy_id {
        None => sum64(handle_encoded),
        Some(phy_id) => {
            let mut hash = Hasher128::default();
            hash.write(handle_encoded);
            hash.write(&phy_id.to_be_bytes());
            hash.finish().h1
        }
    }
}

/// Go `handlePhysicalID`.
fn handle_physical_id(handle: &Handle, default_phy_id: i64) -> i64 {
    handle.partition_id().unwrap_or(default_phy_id)
}

/// Go `mvHandleMapKey`.
fn mv_handle_map_key(handle: &Handle) -> Vec<u8> {
    let mut key = handle.partition_id().map_or_else(Vec::new, |id| id.to_be_bytes().to_vec());
    key.extend_from_slice(&handle.encoded());
    key
}

/// Go `recordMVEntry`.
fn record_mv_entry(entries: &mut MvEntries, handle: &Handle, key: Vec<u8>, values: &[Datum]) {
    entries
        .entry(mv_handle_map_key(handle))
        .or_insert_with(|| MvHandleEntries { handle: handle.clone(), entries: BTreeMap::new() })
        .entries
        .insert(key, values.to_vec());
}

/// Go `mvScanResult`: what one side of a pass, or one worker's part of it,
/// comes to.
enum MvScanResult {
    /// Go `buckets`: a digest of each bucket's entries.
    Buckets(Vec<MvCheckBucket>),
    /// Go `entries`, under `collectEntries`: the entries themselves.
    Entries(MvEntries),
}

impl MvScanResult {
    /// Go `newMVBucketResult`.
    fn new_mv_bucket_result(bucket_count: usize) -> Self {
        Self::Buckets(vec![MvCheckBucket::default(); bucket_count])
    }

    /// Go `newLocal`.
    fn new_local(&self) -> Self {
        match self {
            Self::Buckets(buckets) => Self::new_mv_bucket_result(buckets.len()),
            Self::Entries(_) => Self::Entries(MvEntries::new()),
        }
    }

    /// Go `merge`, of a worker's own result.
    fn merge(&mut self, other: Self) {
        match (self, other) {
            (Self::Buckets(buckets), Self::Buckets(other)) => {
                for (bucket, other) in buckets.iter_mut().zip(other) {
                    bucket.xor.h1 ^= other.xor.h1;
                    bucket.xor.h2 ^= other.xor.h2;
                    bucket.count += other.count;
                }
            }
            (Self::Entries(entries), Self::Entries(other)) => {
                // Index entries for one handle can span multiple chunks.
                for (handle, other) in other {
                    match entries.entry(handle) {
                        std::collections::btree_map::Entry::Occupied(mut existing) => {
                            existing.get_mut().entries.extend(other.entries);
                        }
                        std::collections::btree_map::Entry::Vacant(vacant) => {
                            vacant.insert(other);
                        }
                    }
                }
            }
            _ => unreachable!("a worker's result is of the scan's kind"),
        }
    }

    /// Go `buckets`, of a pass over buckets.
    fn buckets(&self) -> &[MvCheckBucket] {
        match self {
            Self::Buckets(buckets) => buckets,
            Self::Entries(_) => &[],
        }
    }
}

/// Go `mvHashPushdown`: the handle hash one side's scan answers as its last
/// column.
struct MvHashPushdown {
    /// The scan's whole projection, the hash last.
    projection: Vec<tipb::Expr>,
    /// The pass's rows, unless it reads them all.
    selection: Option<tipb::Expr>,
    field_type: FieldType,
}

/// Go `canPushMVHash`: whether the index scan and the table scan hash the same
/// handle values. Prefix keys, and version 0 common handles of non-binary
/// strings under new collations, are hashed here: the index scan has only
/// truncated bytes or collation weights.
fn can_push_mv_hash(tbl: &TableInfo, idx: &IndexInfo) -> bool {
    // Global handles also need the partition ID, a special trailing IndexScan
    // column.
    if idx.global {
        return false;
    }
    if !tbl.is_common_handle {
        return true;
    }
    let pk = tidb_table::tables::scan_from_infos::find_primary_index(tbl).expect("a clustered primary key");
    let pk = pk.read();
    let whole_values = pk.columns.iter_deref().all(|pk| {
        let pk = pk.read();
        let column = tbl.columns.get(pk.offset as usize).expect("a key column");
        let column = column.read();
        let ft = &column.field_type;
        pk.length == tidb_datatype::UNSPECIFIED_LENGTH
            && !(tbl.common_handle_version == 0
                && tidb_datatype::new_collation_enabled()
                && ft.eval_type() == tidb_datatype::EvalType::String
                && ft.flags() & tidb_datatype::FieldTypeFlags::BINARY == 0)
    });
    whole_values
}

/// Go `buildMVHashPushdown`: `crc32(md5(concat_ws(0x2, handles)))` beside the
/// scan's columns -- `projection` when it has one, else its `fields` -- and
/// the condition that keeps the rows of `offset` modulo `modulus`; `None` when
/// TiKV cannot evaluate them.
fn build_mv_hash_pushdown(
    se: &StmtContext,
    handles: impl Iterator<Item = Column>,
    fields: &[FieldType],
    projection: &[tipb::Expr],
    modulus: u64,
    offset: u64,
) -> Option<MvHashPushdown> {
    let var_string = || FieldType::new(FieldTypeCode::VarString);
    let new_function = |name: &str, ret_type: FieldType, args: Vec<Expression>| {
        tidb_expr::new_function::new_function(se, name, ret_type, args).ok()
    };
    let mut separator_type = var_string();
    separator_type.set_flen(1);
    let separator = Constant::new(Datum::new_string_datum("\x02"), separator_type);
    let args = std::iter::once(Expression::Constant(separator)).chain(handles.map(Expression::Column)).collect();
    let joined = new_function("concat_ws", var_string(), args)?;
    let digest = new_function("md5", var_string(), vec![joined])?;
    let hash = new_function("crc32", FieldType::new(FieldTypeCode::LongLong), vec![digest])?;
    let ft = hash.static_type()?.clone();
    let uint = |value: u64| Expression::Constant(Constant::new(Datum::UInt(value), ft.clone()));
    // Validate the entire predicate even in the first round, before choosing a
    // hash.
    let remainder = new_function("mod", ft.clone(), vec![hash.clone(), uint(modulus.max(2))])?;
    let cond = new_function("eq", FieldType::new(FieldTypeCode::Tiny), vec![remainder, uint(offset)])?;
    let mut exprs = vec![cond];
    if projection.is_empty() {
        exprs.extend(fields.iter().enumerate().map(|(i, field)| Expression::Column(handle_column(0, i, field))));
    }
    if !tidb_expr::infer_pushdown::can_exprs_push_down(
        &exprs,
        tidb_kv::store_type::StoreType::TiKv,
        se.expr_pushdown_blacklist(),
    ) {
        return None;
    }
    exprs.push(hash);
    let zone = tidb_exprctx::Columns::time_zone(se);
    let converter = tidb_expr::expr_to_pb::PbConverter::new(se, false, &zone);
    let mut pb = tidb_expr::expr_to_pb::expressions_to_pb_list(&converter, &exprs).ok()?.into_iter();
    let selection = pb.next().filter(|_| modulus > 1);
    Some(MvHashPushdown { projection: projection.iter().cloned().chain(pb).collect(), selection, field_type: ft })
}

/// Go `applyMVScanPushdown`: adds the pass's condition and projection to a
/// scan, and answers the types of the columns the scan answers.
fn apply_mv_scan_pushdown(
    dag: &mut tipb::DagRequest,
    fields: &[FieldType],
    base_projection: &[tipb::Expr],
    pushdown: Option<&MvHashPushdown>,
) -> Vec<FieldType> {
    let mut fields = fields.to_vec();
    let mut projection = base_projection;
    let child = |dag: &tipb::DagRequest| dag.executors.last().cloned().map(Box::new);
    if let Some(pushdown) = pushdown {
        if let Some(condition) = &pushdown.selection {
            if dag.executors.last().is_some_and(|last| last.selection.is_none()) {
                dag.executors.push(tipb::Executor {
                    selection: Some(Box::new(tipb::Selection { child: child(dag), ..tipb::Selection::default() })),
                    ..crate::dag_request::go_executor(tipb::ExecType::TypeSelection)
                });
            }
            let selection = dag.executors.last_mut().and_then(|last| last.selection.as_mut()).expect("a selection");
            selection.conditions.push(condition.clone());
        }
        projection = &pushdown.projection;
        dag.output_offsets.push(fields.len() as u32);
        fields.push(pushdown.field_type.clone());
    }
    if !projection.is_empty() {
        dag.executors.push(tipb::Executor {
            projection: Some(Box::new(tipb::Projection {
                exprs: projection.to_vec(),
                child: child(dag),
                ..tipb::Projection::default()
            })),
            ..crate::dag_request::go_executor(tipb::ExecType::TypeProjection)
        });
    }
    fields
}

/// Go `mvScanPass`, once `active`: the handles whose hash is `offset` modulo
/// `modulus`. The first pass, one digest of each side, has none.
struct MvScanPass {
    modulus: u64,
    offset: u64,
    /// Go `tableHash` and `indexHash`: both sides push the hash or neither
    /// does, since the hash computed here partitions the handles differently.
    hashes: Option<(MvHashPushdown, MvHashPushdown)>,
}

/// What the passes over one target share: Go's `mvScan`, without what
/// [`ChunkScan`] holds of it.
struct MvScan<'a> {
    target: &'a MvCheckTarget,
    chunks: ChunkScan<'a>,
    cop: CopContextSingleIndex,
    idx_cols: Vec<GoShared<ColumnInfo>>,
    idx_fields: Vec<FieldType>,
    idx_handles: HandleCols,
}

impl MvScan<'_> {
    /// Go `mvScan.bucketPass`.
    fn bucket_pass(&self, modulus: u64, offset: u64, push: bool) -> MvScanPass {
        let hashes = push.then(|| {
            let base = self.cop.base();
            let handles = build_mv_handle_cols_from_cop_base(base);
            // Both Selection and Projection consume scan offsets, before JSON
            // projection pruning.
            let table_handles = iter_columns(&handles).map(|mut col| {
                if !base.projection_pb_exprs.is_empty() {
                    let scanned = base.scan_column_infos.iter().position(|info| info.read().id == col.id);
                    col.index = scanned.expect("a handle column is scanned") as i64;
                }
                col
            });
            let se = self.chunks.se;
            Some((
                build_mv_hash_pushdown(se, table_handles, &base.field_types, &base.projection_pb_exprs, modulus, offset)?,
                build_mv_hash_pushdown(se, iter_columns(&self.idx_handles), &self.idx_fields, &[], modulus, offset)?,
            ))
        });
        MvScanPass { modulus, offset, hashes: hashes.flatten() }
    }
}

/// Go `HandleCols.IterColumns`.
fn iter_columns(handles: &HandleCols) -> impl Iterator<Item = Column> + '_ {
    (0..handles.num_cols()).map(|i| handles.get_col(i).clone())
}

/// Reads a scan's chunks and hands them to its workers: the part of Go's
/// `mvScan` that `processChunks` reads.
struct ChunkScan<'a> {
    /// Go `se.GetSessionVars()`.
    se: &'a StmtContext,
    /// Go `concurrentIndexes`.
    concurrent_indexes: usize,
    /// Go `memTracker`: the user statement's.
    mem_tracker: &'a Arc<Tracker>,
}

impl ChunkScan<'_> {
    /// Go `chunkWorkerConcurrency`: rounded up, to keep CPU workers busy
    /// across indexes.
    fn chunk_worker_concurrency(&self) -> usize {
        self.se.executor_concurrency().clamp(1, 16).div_ceil(self.concurrent_indexes.max(1))
    }

    /// Go `distSQLScanConcurrency`: rounded down, because prefetched responses
    /// share the statement memory quota.
    fn dist_sql_scan_concurrency(&self) -> u64 {
        (self.se.dist_sql_scan_concurrency().max(1) / self.concurrent_indexes.max(1) as u64).max(1)
    }

    /// Go `processChunks`: every chunk of `result` through `process_chunk`, by
    /// several workers with results of their own when the session has them.
    fn process_chunks(
        &self,
        mut result: impl SelectResult,
        fields: &[FieldType],
        pass: Option<&MvScanPass>,
        out: &mut MvScanResult,
        process_chunk: &(dyn Fn(&mut MvChunkWorker<'_>, &mut Chunk) -> Result<(), DriverError> + Sync),
    ) -> Result<(), DriverError> {
        let processed = self.process_opened_chunks(&mut result, fields, pass, out, process_chunk);
        tidb_terror::call(|| result.close().map_err(DriverError::from));
        processed
    }

    fn process_opened_chunks(
        &self,
        result: &mut impl SelectResult,
        fields: &[FieldType],
        pass: Option<&MvScanPass>,
        out: &mut MvScanResult,
        process_chunk: &(dyn Fn(&mut MvChunkWorker<'_>, &mut Chunk) -> Result<(), DriverError> + Sync),
    ) -> Result<(), DriverError> {
        let new_chunk = || {
            let (init_cap, max_chunk_size) = self.se.executor_chunk_sizes();
            Chunk::new(fields, init_cap, max_chunk_size)
        };
        let new_worker = |ctx, out, chunk_memory| MvChunkWorker {
            chunk_memory,
            ctx,
            pass,
            out,
            row_seen_keys: MvRowKeySet::new(self.mem_tracker),
        };
        let n = self.chunk_worker_concurrency();
        if n == 1 {
            let mut worker = new_worker(self.se.clone(), out, None);
            let mut chk = new_chunk();
            loop {
                result.next(&mut chk)?;
                if chk.num_rows() == 0 {
                    return Ok(());
                }
                process_chunk(&mut worker, &mut chk)?;
            }
        }

        let (group, ctx) = ErrorGroupWithRecover::with_ctx(&tidb_gocontext::Context::background(), DriverError::from);
        // The scan, until it is drained or has failed.
        let result = tidb_goruntime::sync::Mutex::new(Some(result));
        let next_chunk = |chk: &mut Chunk, memory: &mut ChunkMemory| -> Result<bool, DriverError> {
            let mut open = result.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if ctx.is_canceled() {
                return Ok(false);
            }
            let Some(result) = open.as_mut() else { return Ok(false) };
            let read = result.next(chk);
            if read.is_err() || chk.num_rows() == 0 {
                *open = None;
                return Ok(read.map(|()| false)?);
            }
            // Charge retained columns before another worker can release the
            // DistSQL response.
            memory.track(chk.memory_usage())?;
            Ok(true)
        };
        let mut locals: Vec<_> = (0..n).map(|_| (self.se.with_isolated_warnings(), out.new_local())).collect();
        tidb_goruntime::thread::scope(|scope| {
            for (sc, local) in &mut locals {
                let (group, next_chunk, new_chunk, new_worker) = (&group, &next_chunk, &new_chunk, &new_worker);
                scope.spawn(tidb_cpuprofile::labels::inherit(move || {
                    group.run(|| {
                        let mut chk = new_chunk();
                        let memory = ChunkMemory { tracker: self.mem_tracker, tracked: 0 };
                        let mut worker = new_worker(sc.clone(), local, Some(memory));
                        while next_chunk(&mut chk, worker.chunk_memory.as_mut().expect("this worker's"))? {
                            process_chunk(&mut worker, &mut chk)?;
                        }
                        Ok(())
                    });
                }));
            }
        });
        group.wait()?;
        for (sc, local) in locals {
            out.merge(local);
            self.se.extend_warnings(sc.take_warnings());
        }
        Ok(())
    }
}

/// Go `trackChunk`: what one worker's chunk is charged to the statement.
struct ChunkMemory<'a> {
    tracker: &'a Arc<Tracker>,
    tracked: i64,
}

impl ChunkMemory<'_> {
    fn track(&mut self, usage: i64) -> Result<(), ExecError> {
        // Consume can fail on quota after applying the delta.
        let previous = std::mem::replace(&mut self.tracked, usage);
        Ok(self.tracker.consume(usage - previous)?)
    }
}

impl Drop for ChunkMemory<'_> {
    fn drop(&mut self) {
        self.tracker.release(self.tracked);
    }
}

/// Go `mvChunkWorker`.
struct MvChunkWorker<'a> {
    /// Go `trackChunk`; a lone worker's chunk is not charged.
    chunk_memory: Option<ChunkMemory<'a>>,
    /// Go `sc`: the session's statement context, with warnings of its own when
    /// the scan has several workers.
    ctx: StmtContext,
    pass: Option<&'a MvScanPass>,
    out: &'a mut MvScanResult,
    /// Go `rowSeenKeys` of the table side.
    row_seen_keys: MvRowKeySet<'a>,
}

impl MvChunkWorker<'_> {
    /// Go `mvChunkWorker.bucket`: the bucket of a row's entries, `None` for a
    /// row outside the pass.
    fn bucket(&self, row: Row<'_>, handle_encoded: &[u8], global_phy_id: Option<i64>) -> Option<usize> {
        let Some(pass) = self.pass else { return Some(0) };
        let hash = if pass.hashes.is_some() {
            row.get_uint64(row.len() - 1)
        } else {
            let hash = mv_index_handle_hash(handle_encoded, global_phy_id);
            if hash % pass.modulus != pass.offset {
                return None;
            }
            hash
        };
        match &*self.out {
            MvScanResult::Buckets(buckets) => Some((hash / pass.modulus % buckets.len() as u64) as usize),
            MvScanResult::Entries(_) => Some(0),
        }
    }

    /// Go `mvScanResult.add`.
    fn add(
        &mut self,
        bucket: usize,
        (handle, handle_encoded): (&Handle, &[u8]),
        key: Vec<u8>,
        values: &[Datum],
        global_phy_id: Option<i64>,
    ) {
        match self.out {
            MvScanResult::Buckets(buckets) => {
                buckets[bucket].add(mv_index_entry_hash(&key, handle_encoded, global_phy_id));
            }
            MvScanResult::Entries(entries) => record_mv_entry(entries, handle, key, values),
        }
    }
}

/// Go `mvRowSeenKeysMemBatch`.
const MV_ROW_SEEN_KEYS_MEM_BATCH: i64 = 64 << 10;

/// Go `mvRowKeySet`: the keys one row has filed. A row's JSON array can hold
/// values that differ and still file the same key (-0.0 and 0.0, strings equal
/// under the collation).
struct MvRowKeySet<'a> {
    keys: HashSet<Vec<u8>>,
    tracker: &'a Arc<Tracker>,
    pending: i64,
    charged: i64,
}

impl<'a> MvRowKeySet<'a> {
    /// Go `newMVRowKeySet`.
    fn new(tracker: &'a Arc<Tracker>) -> Self {
        Self { keys: HashSet::new(), tracker, pending: 0, charged: 0 }
    }

    /// Go `add`: whether the row had not filed `key` yet.
    fn add(&mut self, key: &[u8]) -> Result<bool, ExecError> {
        if self.keys.contains(key) {
            return Ok(false);
        }
        self.keys.insert(key.to_vec());
        self.pending += key.len() as i64;
        if self.pending >= MV_ROW_SEEN_KEYS_MEM_BATCH {
            // Consume can fail after charging the tracker.
            let delta = std::mem::take(&mut self.pending);
            self.charged += delta;
            self.tracker.consume(delta)?;
        }
        Ok(true)
    }

    /// Go `reset`.
    fn reset(&mut self) {
        // Avoid retaining oversized map buckets in every worker after a large
        // array.
        if self.keys.len() > 1024 {
            self.keys = HashSet::new();
        } else {
            self.keys.clear();
        }
        self.pending = 0;
        self.tracker.release(std::mem::take(&mut self.charged));
    }
}

impl Drop for MvRowKeySet<'_> {
    fn drop(&mut self) {
        self.reset();
    }
}

/// Go `checkIndexWorker` with the index it checks and what the system session
/// `se` gives both scans.
struct MvIndexChecker<'a> {
    exec: &'a FastCheckTableExec,
    /// Go `se.GetSessionVars().StmtCtx`.
    se: &'a StmtContext,
    statement: PushdownStatementContext,
    idx_info: GoShared<IndexInfo>,
    /// Go `w.table` and `target.idx`.
    table: TableCommon,
    idx: Index,
}

/// Go `checkIndexWorker.checkMVIndex`.
pub(crate) fn check_mv_index(
    exec: &FastCheckTableExec,
    se: &StmtContext,
    idx_info: &GoShared<IndexInfo>,
) -> Result<(), DriverError> {
    let tbl_meta = exec.table.read();
    // The stored membership may depend on the writer's time zone (Go issue
    // 70099).
    let condition_columns = tidb_table::tables::extract_columns_from_condition(&idx_info.read(), &tbl_meta, false)
        .map_err(MysqlError::unknown)?;
    for column in condition_columns {
        let column = tbl_meta.columns.get(column.read().offset as usize).expect("a condition's column");
        let code = column.read().field_type.code();
        if code.is_type_temporal() || code == FieldTypeCode::Year {
            return Err(DriverError::from(tidb_plannererrors::ERR_NOT_SUPPORTED_YET.gen_with_stack_by_args(&[
                "fast check of multi-valued indexes with temporal columns in the index condition".into(),
            ])));
        }
    }
    let table = tidb_table::table_from_meta::table_from_meta(
        &tbl_meta,
        &tidb_table::table_from_meta::AutoIdSource::Unavailable,
    )
    .map_err(|error| MysqlError::unknown(error.to_string()))?;
    let idx_id = idx_info.read().id;
    let idx = table
        .index_list_for_check()
        .into_iter()
        .find(|idx| idx.read().id == idx_id)
        .ok_or_else(|| MysqlError::unknown("no such index"))?;
    let checker = MvIndexChecker {
        exec,
        se,
        statement: crate::remote_scan::pushdown_statement_context(se),
        idx_info: idx_info.clone(),
        table,
        idx,
    };
    build_mv_check_targets(&tbl_meta, &idx_info.read())
        .iter()
        .try_for_each(|target| checker.check_mv_index_target(target))
}

/// Go `checkIndexWorker.buildMVCheckTargets`.
fn build_mv_check_targets(tbl_meta: &TableInfo, idx_info: &IndexInfo) -> Vec<MvCheckTarget> {
    let Some(partition) = tbl_meta.get_partition_info() else {
        return vec![MvCheckTarget { phy_tables: vec![tbl_meta.id], index_phy_id: tbl_meta.id }];
    };
    let definitions: Vec<i64> = partition.read().definitions.snapshot().iter().map(|def| def.id).collect();
    if idx_info.global {
        return vec![MvCheckTarget { phy_tables: definitions, index_phy_id: tbl_meta.id }];
    }
    definitions.into_iter().map(|id| MvCheckTarget { phy_tables: vec![id], index_phy_id: id }).collect()
}

impl MvIndexChecker<'_> {
    /// Go `checkIndexWorker.checkMVIndexTarget`.
    fn check_mv_index_target(&self, target: &MvCheckTarget) -> Result<(), DriverError> {
        let cop = new_cop_context_single_index(
            Arc::new(ExprContext::new(Arc::new(self.se.clone()))),
            self.statement.push_down_flags,
            self.exec.table.clone(),
            self.idx_info.clone(),
            tidb_kv::INTERNAL_TXN_ADMIN,
        )
        .map_err(cop_error)?;
        let (idx_cols, idx_handles) = build_mv_index_scan_cols(&self.exec.table, &self.idx_info.read());
        let scan = MvScan {
            target,
            chunks: ChunkScan {
                se: self.se,
                concurrent_indexes: self
                    .exec
                    .index_infos
                    .len()
                    .clamp(1, crate::fast_check_table::FAST_CHECK_TABLE_INDEX_CONCURRENCY),
                mem_tracker: &self.exec.mem_tracker,
            },
            cop,
            idx_fields: idx_cols.iter().map(|col| col.read().field_type.array_type()).collect(),
            idx_cols,
            idx_handles,
        };

        // The global checksum needs no handle hash.
        let mut table_result = MvScanResult::new_mv_bucket_result(1);
        let mut index_result = table_result.new_local();
        self.scan_mv_both_sides(&scan, None, &mut table_result, &mut index_result)?;
        let mut matched = table_result.buckets() == index_result.buckets();
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/forceAdminCheckBucketed").is_some() {
            matched = false;
        }
        if matched {
            return Ok(());
        }
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockFastCheckTableBucketedCalled").is_some() {
            return Err(DriverError::unsupported("mock fast check table bucketed called"));
        }

        let bucket_size =
            crate::fast_check_table::CHECK_TABLE_FAST_BUCKET_SIZE.load(std::sync::atomic::Ordering::Relaxed).max(2) as u64;
        let push = can_push_mv_hash(&self.exec.table.read(), &self.idx_info.read());
        let Some(pass) = self.refine_mv_buckets(&scan, bucket_size, scan.bucket_pass(1, 0, push))? else {
            return Ok(());
        };

        let mut table_result = MvScanResult::Entries(MvEntries::new());
        let mut index_result = table_result.new_local();
        self.scan_mv_both_sides(&scan, Some(&pass), &mut table_result, &mut index_result)?;
        let (MvScanResult::Entries(table_entries), MvScanResult::Entries(index_entries)) = (table_result, index_result)
        else {
            unreachable!("the scans collected entries")
        };
        Err(self.report_mv_inconsistency(target, &table_entries, &index_entries))
    }

    /// Go `checkIndexWorker.refineMVBuckets`: a fixed number of buckets,
    /// narrowed to one that differs; `None` when none does.
    fn refine_mv_buckets(
        &self,
        scan: &MvScan<'_>,
        bucket_size: u64,
        mut pass: MvScanPass,
    ) -> Result<Option<MvScanPass>, DriverError> {
        const LOOKUP_CHECK_THRESHOLD: i64 = 100;
        const MAX_TIMES: i64 = 10;
        let mut entries = 0;
        let mut round = 0;
        while (round == 0 || entries > LOOKUP_CHECK_THRESHOLD)
            && pass.modulus <= u64::MAX / bucket_size
            && (pass.hashes.is_none() || pass.modulus <= u64::from(u32::MAX))
        {
            let mut table_result = MvScanResult::new_mv_bucket_result(bucket_size as usize);
            let mut index_result = table_result.new_local();
            self.scan_mv_both_sides(scan, Some(&pass), &mut table_result, &mut index_result)?;
            let mut buckets = table_result.buckets().iter().zip(index_result.buckets());
            let Some(b) = buckets.position(|(table, index)| table != index) else {
                return Ok(None);
            };
            entries = table_result.buckets()[b].count.max(index_result.buckets()[b].count);
            // Both move together, so `offset < modulus` always holds.
            let pushed = pass.hashes.is_some();
            let next = scan.bucket_pass(pass.modulus * bucket_size, pass.offset + b as u64 * pass.modulus, pushed);
            if pushed && next.hashes.is_none() {
                // Local hashing partitions handles differently, so restart once
                // over the full range.
                return self.refine_mv_buckets(scan, bucket_size, scan.bucket_pass(1, 0, false));
            }
            pass = next;
            round += 1;
            if round == MAX_TIMES && entries > LOOKUP_CHECK_THRESHOLD {
                tidb_logutil::bg_logger().warn(
                    "compare mv-index checksum by bucket reaches time limit",
                    &[
                        tidb_log::Field::string("table", self.exec.table.read().name.original()),
                        tidb_log::Field::string("index", self.idx_info.read().name.original()),
                        tidb_log::Field::new("times", tidb_log::Value::I64(MAX_TIMES)),
                    ],
                );
                break;
            }
        }
        Ok(Some(pass))
    }

    /// Go `checkIndexWorker.scanMVBothSides`.
    fn scan_mv_both_sides(
        &self,
        scan: &MvScan<'_>,
        pass: Option<&MvScanPass>,
        table_result: &mut MvScanResult,
        index_result: &mut MvScanResult,
    ) -> Result<(), DriverError> {
        self.scan_mv_table_side(scan, pass, table_result)?;
        self.scan_mv_index_side(scan, pass, index_result)
    }

    /// Go `checkIndexWorker.reportMVInconsistency`: the first handle, in
    /// handle order, whose keys differ.
    fn report_mv_inconsistency(
        &self,
        target: &MvCheckTarget,
        table_entries: &MvEntries,
        index_entries: &MvEntries,
    ) -> DriverError {
        let tbl_meta = self.exec.table.read();
        let idx_info = self.idx_info.read();
        let handle_encode = |handle: &Handle| {
            Some(tidb_tablecodec::table_key::encode_row_key_with_handle(
                handle_physical_id(handle, target.index_phy_id),
                &tidb_table::tables::TableHandle::from(handle).record_handle(),
            ))
        };
        let index_encode = |idx_row: &RecordData| self.gen_index_key(target, &idx_row.values, &idx_row.handle).ok();
        let reporter = tidb_logutil_consistency::Reporter {
            handle_encode: &handle_encode,
            index_encode: Some(&index_encode),
            tbl: &tbl_meta,
            idx: &idx_info,
            enable_redact_log: self.exec.report.enable_redact_log.clone(),
            storage: self.exec.report.storage.clone(),
        };
        let handles: std::collections::BTreeSet<_> = table_entries.keys().chain(index_entries.keys()).collect();
        for key in handles {
            let (table, index) = (table_entries.get(key), index_entries.get(key));
            // The smallest key one side files and the other does not.
            let only_in = |one: Option<&MvHandleEntries>, other: Option<&MvHandleEntries>| {
                let one = one?;
                one.entries
                    .iter()
                    .find(|(key, _)| !other.is_some_and(|other| other.entries.contains_key(*key)))
                    .map(|(_, values)| RecordData { handle: one.handle.clone(), values: values.clone() })
            };
            let (tbl_rec, idx_rec) = (only_in(table, index), only_in(index, table));
            if let Some(record) = tbl_rec.as_ref().or(idx_rec.as_ref()) {
                let error = reporter.report_admin_check_inconsistent(&record.handle, idx_rec.as_ref(), tbl_rec.as_ref());
                return crate::admin::admin_check_error(crate::admin_check::AdminCheckError::Report(error));
            }
        }
        DriverError::from(MysqlError::unknown(format!(
            "admin check detected checksum mismatch in table {} index {}, but found no inconsistent rows in narrowed bucket",
            tbl_meta.name.original(),
            idx_info.name.original()
        )))
    }

    /// Go `target.idx.GenIndexKey(sc.ErrCtx(), sc.TimeZone(), values, handle, nil)`.
    fn gen_index_key(&self, target: &MvCheckTarget, values: &[Datum], handle: &Handle) -> Result<Vec<u8>, DriverError> {
        self.table
            .gen_index_key(
                self.idx.read().id,
                values,
                Some(&tidb_table::tables::TableHandle::from(handle)),
                handle_physical_id(handle, target.index_phy_id),
                &self.statement.time_zone,
            )
            .map(|(key, _)| key)
            .map_err(internal_error)
    }

    /// Go `distsql.Select` over the builder's request: unordered, at the
    /// user statement's read timestamp, charged to that statement's memory.
    fn select(
        &self,
        scan: &MvScan<'_>,
        dag: tipb::DagRequest,
        key_ranges: Vec<KeyRange>,
        field_types: &[FieldType],
    ) -> Result<SelectResponseIter, DriverError> {
        Ok(crate::admin_index_exec::admin_select(
            self.exec.client.as_ref(),
            &self.statement,
            dag,
            key_ranges,
            self.exec.read_ts,
            field_types,
            |read| {
                read.mem_tracker = Some(Arc::clone(&self.exec.mem_tracker));
                read.concurrency = Some(scan.chunks.dist_sql_scan_concurrency());
            },
        )?)
    }

    /// Go `checkIndexWorker.scanMVTableSide`: every key the target's rows
    /// file under the index.
    fn scan_mv_table_side(
        &self,
        scan: &MvScan<'_>,
        pass: Option<&MvScanPass>,
        out: &mut MvScanResult,
    ) -> Result<(), DriverError> {
        let idx_info = self.idx_info.read();
        let base = scan.cop.base();
        let is_common_handle = self.exec.table.read().is_common_handle;
        let idx_offsets = scan.cop.index_column_output_offsets(idx_info.id);
        let push_down_cond_expr = scan.cop.condition().map_err(cop_error)?;
        let local_cond_expr = idx_info
            .has_condition()
            .then(|| base.expr_context.parse_simple_expr(&idx_info.condition_expr_string, base.get_schema_and_names()))
            .transpose()
            .map_err(|error| error.to_mysql_error())?;
        let ranges = if is_common_handle {
            tidb_ranger::points::full_not_null_range()
        } else {
            tidb_ranger::points::full_int_range(false)
        };
        let handle_cols = build_mv_handle_cols_from_cop_base(base);

        for &phy_id in &scan.target.phy_tables {
            let mut dag = self.build_mv_table_scan_dag_pb(phy_id, base)?;
            let condition_pushed =
                tidb_ddl::index_cop::try_push_down_selection(base, &mut dag, push_down_cond_expr.as_ref());
            let table_hash = pass.and_then(|pass| pass.hashes.as_ref()).map(|(table_hash, _)| table_hash);
            let fields = apply_mv_scan_pushdown(&mut dag, &base.field_types, &base.projection_pb_exprs, table_hash);
            let key_ranges = tidb_distsql::table_handle_ranges_to_kv_ranges(
                Some(&self.statement.time_zone),
                phy_id,
                is_common_handle,
                &ranges,
            )
            .map_err(internal_error)?;
            let result = self.select(scan, dag, key_ranges, &fields)?;
            let side = MvTableSide {
                checker: self,
                target: scan.target,
                base,
                handle_cols: &handle_cols,
                idx_offsets,
                cond: local_cond_expr.as_ref().filter(|_| !condition_pushed),
                global_phy_id: idx_info.global.then_some(phy_id),
            };
            scan.chunks.process_chunks(result, &fields, pass, out, &|worker, chk| side.process_chunk(worker, chk))?;
        }
        Ok(())
    }

    /// Go `buildMVTableScanDAGPB`.
    fn build_mv_table_scan_dag_pb(&self, phy_id: i64, base: &CopContextBase) -> Result<tipb::DagRequest, DriverError> {
        let scan = tidb_ddl::index_cop::construct_table_scan_pb(base, phy_id)?;
        Ok(crate::admin_index_exec::admin_dag(self.se, &self.statement, base.field_types.len(), vec![scan]))
    }

    /// Go `checkIndexWorker.scanMVIndexSide`: every entry stored in the index.
    fn scan_mv_index_side(
        &self,
        scan: &MvScan<'_>,
        pass: Option<&MvScanPass>,
        out: &mut MvScanResult,
    ) -> Result<(), DriverError> {
        let idx_info = self.idx_info.read();
        let index_phy_id = scan.target.index_phy_id;
        let mut dag = self.build_mv_index_scan_dag_pb(index_phy_id, &scan.idx_cols)?;
        let index_hash = pass.and_then(|pass| pass.hashes.as_ref()).map(|(_, index_hash)| index_hash);
        let col_field_types = apply_mv_scan_pushdown(&mut dag, &scan.idx_fields, &[], index_hash);
        let key_ranges = tidb_distsql::index_ranges_to_kv_ranges(
            Some(&self.statement.time_zone),
            &[index_phy_id],
            idx_info.id,
            &tidb_ranger::points::full_range(),
        )
        .map_err(internal_error)?
        .into_iter()
        .flatten()
        .collect();
        let result = self.select(scan, dag, key_ranges, &col_field_types)?;
        let side = MvIndexSide {
            checker: self,
            scan,
            idx_col_len: idx_info.columns.len(),
            global: idx_info.global,
            ignored_partitions: self
                .exec
                .table
                .read()
                .partition
                .as_ref()
                .map_or_else(Vec::new, |partition| partition.read().ids_in_ddl_to_ignore().snapshot()),
        };
        scan.chunks.process_chunks(result, &col_field_types, pass, out, &|worker, chk| side.process_chunk(worker, chk))
    }

    /// Go `buildMVIndexScanDAGPB`.
    fn build_mv_index_scan_dag_pb(
        &self,
        phy_id: i64,
        cols: &[GoShared<ColumnInfo>],
    ) -> Result<tipb::DagRequest, DriverError> {
        let tbl_info = self.exec.table.read();
        let mut idx_scan = tipb::IndexScan {
            table_id: Some(phy_id),
            index_id: Some(self.idx_info.read().id),
            columns: tidb_util::misc::columns_to_proto(cols, tbl_info.pk_is_handle, true, false),
            primary_column_ids: tidb_table::tables::scan_from_infos::try_get_common_pk_column_ids(&tbl_info),
            ..tipb::IndexScan::default()
        };
        tidb_table::tables::scan_from_infos::set_pb_columns_default_value(
            self.se,
            &mut idx_scan.columns,
            cols,
            tbl_info.name.original(),
        )?;
        let scan = tipb::Executor {
            idx_scan: Some(idx_scan),
            ..crate::dag_request::go_executor(tipb::ExecType::TypeIndexScan)
        };
        Ok(crate::admin_index_exec::admin_dag(self.se, &self.statement, cols.len(), vec![scan]))
    }
}

/// What Go `mvTableChunkWorker` holds that its workers share.
struct MvTableSide<'a> {
    checker: &'a MvIndexChecker<'a>,
    target: &'a MvCheckTarget,
    base: &'a CopContextBase,
    handle_cols: &'a HandleCols,
    idx_offsets: &'a [usize],
    /// Go `cond`: the index's condition, unless TiKV evaluates it.
    cond: Option<&'a Expression>,
    /// Go `phyID`, of a `global` index.
    global_phy_id: Option<i64>,
}

impl MvTableSide<'_> {
    /// Go `mvTableChunkWorker.processChunk`.
    fn process_chunk(&self, worker: &mut MvChunkWorker<'_>, chk: &mut Chunk) -> Result<(), DriverError> {
        let base = self.base;
        tidb_table::generated_column::fill_virtual_column_value(
            &base.virtual_columns_field_types,
            &base.virtual_columns_output_offsets,
            &base.expr_column_infos,
            |offset| base.column_infos[offset].as_ref().expect("a virtual column is a table column"),
            &worker.ctx,
            chk,
        )
        .map_err(tidb_table::column::CastError::to_mysql_error)?;
        if let Some(memory) = worker.chunk_memory.as_mut().filter(|_| !base.virtual_columns_output_offsets.is_empty()) {
            memory.track(chk.memory_usage())?;
        }
        for row in (0..chk.num_rows()).map(|i| chk.get_row(i)) {
            if let Some(cond) = self.cond {
                let holds = cond.eval(&worker.ctx, row).and_then(|value| tidb_expr::truthy_of(&value));
                if holds.map_err(ExecError::Eval)? != Some(true) {
                    continue;
                }
            }
            let handle = build_handle(self.handle_cols, &self.checker.statement, row, self.global_phy_id)?;
            let encoded = handle.encoded();
            let Some(bucket) = worker.bucket(row, &encoded, self.global_phy_id) else { continue };
            let values = self.idx_offsets.iter().map(|&off| row.get_datum(off, &base.field_types[off])).collect();
            self.process_row_keys(worker, (&handle, &encoded), values, bucket)?;
        }
        Ok(())
    }

    /// Go `mvTableChunkWorker.processRowKeys`.
    fn process_row_keys(
        &self,
        worker: &mut MvChunkWorker<'_>,
        (handle, encoded): (&Handle, &[u8]),
        values: Vec<Datum>,
        bucket: usize,
    ) -> Result<(), DriverError> {
        for values in self.checker.table.get_indexed_value(&self.checker.idx, values).map_err(internal_error)? {
            let key = self.checker.gen_index_key(self.target, &values, handle)?;
            // Distinct JSON values can encode to the same storage key within a
            // row.
            if worker.row_seen_keys.add(&key)? {
                worker.add(bucket, (handle, encoded), key, &values, self.global_phy_id);
            }
        }
        worker.row_seen_keys.reset();
        Ok(())
    }
}

/// What Go `mvIndexChunkWorker` holds that its workers share.
struct MvIndexSide<'a> {
    checker: &'a MvIndexChecker<'a>,
    scan: &'a MvScan<'a>,
    idx_col_len: usize,
    global: bool,
    /// Go `partition.IDsInDDLToIgnore()`.
    ignored_partitions: Vec<i64>,
}

impl MvIndexSide<'_> {
    /// Go `mvIndexChunkWorker.processChunk`.
    fn process_chunk(&self, worker: &mut MvChunkWorker<'_>, chk: &mut Chunk) -> Result<(), DriverError> {
        let fields = &self.scan.idx_fields;
        for row in (0..chk.num_rows()).map(|i| chk.get_row(i)) {
            // A global index's entry names its partition last.
            let global_phy_id = self.global.then(|| row.get_int64(fields.len() - 1));
            if global_phy_id.is_some_and(|id| self.ignored_partitions.contains(&id)) {
                continue;
            }
            let handle = build_handle(&self.scan.idx_handles, &self.checker.statement, row, global_phy_id)?;
            let encoded = handle.encoded();
            let Some(bucket) = worker.bucket(row, &encoded, global_phy_id) else { continue };
            let values: Vec<Datum> = (0..self.idx_col_len).map(|i| row.get_datum(i, &fields[i])).collect();
            let key = self.checker.gen_index_key(self.scan.target, &values, &handle)?;
            worker.add(bucket, (&handle, &encoded), key, &values, global_phy_id);
        }
        Ok(())
    }
}

fn cop_error(error: tidb_ddl_copr::Error) -> DriverError {
    DriverError::from(tidb_ddl::index_cop::cop_context_error(&error))
}

fn internal_error(error: impl std::fmt::Debug) -> DriverError {
    DriverError::from(ExecError::Internal(format!("{error:?}").into()))
}

/// Go `handleCols.BuildHandle(sc, row)`, with its partition for a global index.
fn build_handle(
    handle_cols: &HandleCols,
    statement: &PushdownStatementContext,
    row: Row<'_>,
    global_phy_id: Option<i64>,
) -> Result<Handle, DriverError> {
    let handle = handle_cols
        .build_handle(&statement.time_zone, row)
        .map_err(|error| MysqlError::unknown(error.to_string()))?;
    Ok(match global_phy_id {
        Some(phy_id) => PartitionHandle::new(phy_id, Some(handle)).into(),
        None => handle,
    })
}

/// Go `expression.Column{ID, Index, RetType}`.
fn handle_column(id: i64, index: usize, ret_type: &FieldType) -> Column {
    let mut column = Column::new(0, ret_type.clone());
    column.id = id;
    column.index = index as i64;
    column
}

/// Go `plannerutil.NewCommonHandleCols` over the primary key's columns, whose
/// positions in a row `index_of` gives by key part.
fn primary_key_handle_cols(
    tbl_info: &GoShared<TableInfo>,
    pk_idx: GoShared<IndexInfo>,
    index_of: impl Fn(usize) -> usize,
) -> HandleCols {
    let columns = {
        let table = tbl_info.read();
        let pk = pk_idx.read();
        pk.columns
            .iter_deref()
            .enumerate()
            .map(|(part, pk_col)| {
                let tbl_col = table.columns.get(pk_col.read().offset as usize).expect("a key column");
                let tbl_col = tbl_col.read();
                handle_column(tbl_col.id, index_of(part), &tbl_col.field_type)
            })
            .collect()
    };
    HandleCols::Common(CommonHandleCols { tbl_info: tbl_info.clone(), idx_info: pk_idx, columns })
}

/// Go `buildMVHandleColsFromCopBase`.
fn build_mv_handle_cols_from_cop_base(base: &CopContextBase) -> HandleCols {
    if let Some(pk_idx) = &base.primary_key_info {
        return primary_key_handle_cols(&base.table_info, pk_idx.clone(), |part| base.handle_output_offsets[part]);
    }
    let off = base.handle_output_offsets[0];
    new_int_handle_cols(handle_column(base.expr_column_infos[off].id, off, &base.field_types[off]))
}

/// Go `buildMVIndexScanCols`: the layout TiKV's index scan answers, the
/// index's columns, the handle's, and a global index's partition ID.
fn build_mv_index_scan_cols(
    tbl_info: &GoShared<TableInfo>,
    idx_info: &IndexInfo,
) -> (Vec<GoShared<ColumnInfo>>, HandleCols) {
    let table = tbl_info.read();
    let table_col = |offset: i64| table.columns.get(offset as usize).expect("an index column").clone();
    let mut cols: Vec<_> = idx_info.columns.iter_deref().map(|col| table_col(col.read().offset)).collect();
    let handle_start = cols.len();
    let handle_cols = if table.is_common_handle {
        let pk_idx = tidb_table::tables::scan_from_infos::find_primary_index(&table).expect("a clustered primary key");
        cols.extend(pk_idx.read().columns.iter_deref().map(|col| table_col(col.read().offset)));
        primary_key_handle_cols(tbl_info, pk_idx, |part| handle_start + part)
    } else {
        let handle = table.get_pk_col_info().filter(|_| table.pk_is_handle).unwrap_or_else(|| {
            let mut extra = ColumnInfo::new_extra_handle_col_info();
            extra.offset = handle_start as i64;
            GoShared::new(extra)
        });
        cols.push(handle.clone());
        let handle = handle.read();
        new_int_handle_cols(handle_column(handle.id, handle_start, &handle.field_type))
    };
    if idx_info.global {
        let mut extra = ColumnInfo::new_extra_phys_tbl_id_col_info();
        extra.offset = cols.len() as i64;
        cols.push(GoShared::new(extra));
    }
    (cols, handle_cols)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `oversizedChunkSelectResult`, of one row.
    struct OneRow(bool);

    impl SelectResult for OneRow {
        fn next(&mut self, chk: &mut Chunk) -> Result<(), ExecError> {
            chk.reset();
            if !std::mem::replace(&mut self.0, true) {
                chk.append_int64(0, 1);
            }
            Ok(())
        }

        fn close(&mut self) -> Result<(), ExecError> {
            Ok(())
        }
    }

    fn session(executor: usize, dist_sql_scan: u64) -> StmtContext {
        StmtContext::for_query()
            .with_vars(|vars| vars.dist_sql_scan_concurrency = dist_sql_scan)
            .with_optimizer_cost_env_any(
                Arc::new(()),
                tidb_sessionctx::CostSessionValues::default(),
                executor as f64,
            )
    }

    /// Go `TestMVScanParallelChunkMemory`.
    #[test]
    fn test_mv_scan_parallel_chunk_memory() {
        let tracker = Tracker::new(-1, -1);
        let se = session(5, 15);
        for (concurrent_indexes, workers, streams) in [(0, 5, 15), (1, 5, 15), (2, 3, 7), (3, 2, 5)] {
            let scan = ChunkScan { se: &se, concurrent_indexes, mem_tracker: &tracker };
            assert_eq!(scan.chunk_worker_concurrency(), workers, "indexes={concurrent_indexes}");
            assert_eq!(scan.dist_sql_scan_concurrency(), streams, "indexes={concurrent_indexes}");
        }

        let se = session(2, 15);
        let scan = ChunkScan { se: &se, concurrent_indexes: 0, mem_tracker: &tracker };
        let fields = [FieldType::new(FieldTypeCode::LongLong)];
        let seen = std::sync::Mutex::new([0; 4]);
        let run = || {
            let mut out = MvScanResult::new_mv_bucket_result(1);
            scan.process_chunks(OneRow(false), &fields, None, &mut out, &|worker, chk| {
                let (charged, usage) = (tracker.bytes_consumed(), chk.memory_usage());
                chk.column_mut(0).resize_int64(4096, false);
                let grown_usage = chk.memory_usage();
                *seen.lock().unwrap() = [charged, usage, 0, grown_usage];
                worker.chunk_memory.as_mut().expect("one of several workers").track(grown_usage)?;
                seen.lock().unwrap()[2] = tracker.bytes_consumed();
                Ok(())
            })
        };
        run().unwrap();
        let [charged, usage, grown_charge, grown_usage] = *seen.lock().unwrap();
        assert!(usage > 0);
        assert_eq!(charged, usage);
        assert!(grown_usage > usage);
        assert_eq!(grown_charge, grown_usage);
        assert_eq!(tracker.bytes_consumed(), 0);

        let panic_on_exceed = || {
            let killer = Arc::new(tidb_sqlkiller::SqlKiller::default());
            tracker.set_action_on_exceed(Some(Arc::new(tidb_memory::PanicOnExceed::new(killer))));
        };
        // Only the growth during processing should exceed the first quota.
        for quota in [grown_usage - 1, 1] {
            tracker.set_bytes_limit(quota);
            panic_on_exceed();
            assert!(run().is_err(), "quota {quota}");
            assert_eq!(tracker.bytes_consumed(), 0, "quota {quota}");
        }

        // A small row should stay below the reporting threshold even with a
        // one-byte quota.
        panic_on_exceed();
        let mut keys = MvRowKeySet::new(&tracker);
        assert!(keys.add(b"key").unwrap());
        assert!(!keys.add(b"key").unwrap());
        assert_eq!(tracker.bytes_consumed(), 0);
        keys.reset();
        assert_eq!((keys.charged, keys.pending, keys.keys.len()), (0, 0, 0));

        tracker.reset_max_consumed();
        let key = vec![0; MV_ROW_SEEN_KEYS_MEM_BATCH as usize];
        let added = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| keys.add(&key)));
        assert!(!matches!(added, Ok(Ok(_))), "the quota holds");
        assert!(tracker.max_consumed() >= MV_ROW_SEEN_KEYS_MEM_BATCH);
        assert_eq!(tracker.bytes_consumed(), MV_ROW_SEEN_KEYS_MEM_BATCH);
        keys.reset();
        assert_eq!(tracker.bytes_consumed(), 0);
        assert_eq!((keys.charged, keys.pending, keys.keys.len()), (0, 0, 0));
    }
}
