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
//! bucket, then key by key for the handles of one bucket.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_ddl_copr::{new_cop_context_single_index, CopContextBase, ExprContext};
use tidb_distsql::remote_scan::PushdownStatementContext;
use tidb_distsql::select_response::SelectResponseIter;
use tidb_driver_error::ExecError;
use tidb_kv::{Handle, KeyRange, PartitionHandle};
use tidb_logutil_consistency::RecordData;
use tidb_model::{ColumnInfo, GoShared, IndexInfo, TableInfo};
use tidb_murmur3::{sum64, Hash128, Hasher128};
use tidb_planner_util::handle_cols::{new_int_handle_cols, CommonHandleCols, HandleCols};
use tidb_proto::tipb;
use tidb_table::tables::{Index, TableCommon};
use tidb_terror::MysqlError;

use crate::admin_check::table_handle_of;
use crate::fast_check_table::FastCheckTableExec;
use crate::range_group_merge::SelectResult as _;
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

/// One index entry, as Go passes it to an `mvEntryCallback`.
struct MvEntry<'a> {
    handle: &'a Handle,
    /// Go `mvIndexHandleHash` of the handle.
    handle_hash: u64,
    /// Go `mvIndexEntryHash` of the entry.
    hash: Hash128,
    key: &'a [u8],
    values: &'a [Datum],
}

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
fn record_mv_entry(entries: &mut MvEntries, entry: &MvEntry<'_>) {
    entries
        .entry(mv_handle_map_key(entry.handle))
        .or_insert_with(|| MvHandleEntries { handle: entry.handle.clone(), entries: BTreeMap::new() })
        .entries
        .insert(entry.key.to_vec(), entry.values.to_vec());
}

/// Go `mvIndexHandleHash(...) % mod == offset`, and the entry's bucket.
fn bucket_of(handle_hash: u64, offset: u64, modulus: u64, bucket_size: u64) -> Option<usize> {
    (handle_hash % modulus == offset).then(|| (handle_hash / modulus % bucket_size) as usize)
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
        // Phase 1: one digest of each side.
        let (mut tbl_global, mut idx_global) = (MvCheckBucket::default(), MvCheckBucket::default());
        self.scan_mv_table_side(target, &mut |entry| tbl_global.add(entry.hash))?;
        self.scan_mv_index_side(target, &mut |entry| idx_global.add(entry.hash))?;
        let mut matched = tbl_global == idx_global;
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/forceAdminCheckBucketed").is_some() {
            matched = false;
        }
        if matched {
            return Ok(());
        }
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockFastCheckTableBucketedCalled").is_some() {
            return Err(DriverError::unsupported("mock fast check table bucketed called"));
        }

        // Phase 2: a fixed number of buckets, narrowed to one that differs.
        const LOOKUP_CHECK_THRESHOLD: i64 = 100;
        const MAX_TIMES: i64 = 10;
        let bucket_size =
            crate::fast_check_table::CHECK_TABLE_FAST_BUCKET_SIZE.load(std::sync::atomic::Ordering::Relaxed).max(2) as u64;
        let (mut offset, mut modulus) = (0_u64, 1_u64);
        let mut entries_to_check = 0;
        let mut meet_error = false;
        let mut check_once = false;
        let mut times = 0;
        while (entries_to_check > LOOKUP_CHECK_THRESHOLD || !check_once) && modulus <= u64::MAX / bucket_size {
            times += 1;
            if times > MAX_TIMES {
                tidb_logutil::bg_logger().warn(
                    "compare mv-index checksum by bucket reaches time limit",
                    &[
                        tidb_log::Field::string("table", self.exec.table.read().name.original()),
                        tidb_log::Field::string("index", self.idx_info.read().name.original()),
                        tidb_log::Field::new("times", tidb_log::Value::I64(times)),
                    ],
                );
                break;
            }
            check_once = true;
            let mut table_buckets = vec![MvCheckBucket::default(); bucket_size as usize];
            let mut index_buckets = table_buckets.clone();
            self.scan_mv_table_side(target, &mut |entry| {
                if let Some(bucket) = bucket_of(entry.handle_hash, offset, modulus, bucket_size) {
                    table_buckets[bucket].add(entry.hash);
                }
            })?;
            self.scan_mv_index_side(target, &mut |entry| {
                if let Some(bucket) = bucket_of(entry.handle_hash, offset, modulus, bucket_size) {
                    index_buckets[bucket].add(entry.hash);
                }
            })?;

            let differs = table_buckets.iter().zip(&index_buckets).position(|(table, index)| table != index);
            meet_error = differs.is_some();
            let Some(bucket) = differs else { break };
            // Both move together, so `offset < modulus` always holds.
            offset += bucket as u64 * modulus;
            modulus *= bucket_size;
            entries_to_check = table_buckets[bucket].count.max(index_buckets[bucket].count);
        }
        if !meet_error {
            return Ok(());
        }

        // Phase 3: the narrowed handles, key by key.
        let (mut table_entries, mut index_entries) = (MvEntries::new(), MvEntries::new());
        self.scan_mv_table_side(target, &mut |entry| {
            if entry.handle_hash % modulus == offset {
                record_mv_entry(&mut table_entries, entry);
            }
        })?;
        self.scan_mv_index_side(target, &mut |entry| {
            if entry.handle_hash % modulus == offset {
                record_mv_entry(&mut index_entries, entry);
            }
        })?;
        Err(self.report_mv_inconsistency(target, &table_entries, &index_entries))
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
                &table_handle_of(handle).record_handle(),
            ))
        };
        let index_encode = |idx_row: &RecordData| self.gen_index_key(target, idx_row.values.clone(), &idx_row.handle).ok();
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
    fn gen_index_key(&self, target: &MvCheckTarget, values: Vec<Datum>, handle: &Handle) -> Result<Vec<u8>, DriverError> {
        self.table
            .gen_index_key(
                self.idx.read().id,
                values,
                Some(&table_handle_of(handle)),
                handle_physical_id(handle, target.index_phy_id),
                &self.statement.time_zone,
            )
            .map(|(key, _)| key)
            .map_err(kv_error)
    }

    /// Go `distsql.Select` over the builder's request: unordered, at the
    /// user statement's read timestamp, charged to that statement's memory.
    fn select(
        &self,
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
            |read| read.mem_tracker = Some(Arc::clone(&self.exec.mem_tracker)),
        )?)
    }

    /// A chunk of the system session's sizes.
    fn new_chunk(&self, field_types: &[FieldType]) -> tidb_chunk::chunk::Chunk {
        let (init_cap, max_chunk_size) = self.se.executor_chunk_sizes();
        tidb_chunk::chunk::Chunk::new(field_types, init_cap, max_chunk_size)
    }

    /// Go `checkIndexWorker.scanMVTableSide`: every key the target's rows
    /// file under the index.
    fn scan_mv_table_side(&self, target: &MvCheckTarget, cb: &mut dyn FnMut(&MvEntry<'_>)) -> Result<(), DriverError> {
        let cop_error = |error: tidb_ddl_copr::Error| DriverError::from(tidb_ddl::index_cop::cop_context_error(&error));
        let idx_info = self.idx_info.read();
        let cop_ctx = new_cop_context_single_index(
            Arc::new(ExprContext::new(Arc::new(self.se.clone()))),
            self.statement.push_down_flags,
            self.exec.table.clone(),
            self.idx_info.clone(),
            tidb_kv::INTERNAL_TXN_ADMIN,
        )
        .map_err(cop_error)?;
        let base = cop_ctx.base();
        let eval_ctx = base.expr_context.eval_ctx();
        let is_common_handle = self.exec.table.read().is_common_handle;
        let idx_offsets = cop_ctx.index_column_output_offsets(idx_info.id);
        let handle_cols = build_mv_handle_cols_from_cop_base(base);
        let push_down_cond_expr = cop_ctx.condition().map_err(cop_error)?;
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
        let mut chk = self.new_chunk(&base.field_types);
        // One row's JSON array can hold values that differ and still file the
        // same key (-0.0 and 0.0, strings equal under the collation).
        let mut row_seen_keys = HashSet::new();

        for &phy_id in &target.phy_tables {
            let (dag, condition_pushed) = tidb_ddl::index_cop::build_dag_pb(
                base,
                phy_id,
                self.statement.request.enable_chunk_rpc,
                push_down_cond_expr.as_ref(),
            )?;
            let key_ranges = tidb_distsql::table_handle_ranges_to_kv_ranges(
                Some(&self.statement.time_zone),
                phy_id,
                is_common_handle,
                &ranges,
            )
            .map_err(range_error)?;
            let local_cond_expr = local_cond_expr.as_ref().filter(|_| !condition_pushed);
            let global_phy_id = idx_info.global.then_some(phy_id);
            let mut result = self.select(dag, key_ranges, &base.field_types)?;
            while !tidb_ddl::index_cop::fetch_table_scan_result(base, &mut result, &mut chk)? {
                for row in (0..chk.num_rows()).map(|i| chk.get_row(i)) {
                    if let Some(condition) = local_cond_expr {
                        let holds = condition.eval(eval_ctx, row).and_then(|value| tidb_expr::truthy_of(&value));
                        if holds.map_err(ExecError::Eval)? != Some(true) {
                            continue;
                        }
                    }
                    let handle = build_handle(&handle_cols, &self.statement, row, global_phy_id)?;
                    let encoded = handle.encoded();
                    let handle_hash = mv_index_handle_hash(&encoded, global_phy_id);
                    let values =
                        idx_offsets.iter().map(|&off| row.get_datum(off, &base.field_types[off])).collect();
                    row_seen_keys.clear();
                    for values in self.table.get_indexed_value(&self.idx, values).map_err(kv_error)? {
                        let key = self.gen_index_key(target, values.clone(), &handle)?;
                        if row_seen_keys.contains(&key) {
                            continue;
                        }
                        cb(&MvEntry {
                            handle: &handle,
                            handle_hash,
                            hash: mv_index_entry_hash(&key, &encoded, global_phy_id),
                            key: &key,
                            values: &values,
                        });
                        row_seen_keys.insert(key);
                    }
                }
            }
        }
        Ok(())
    }

    /// Go `checkIndexWorker.scanMVIndexSide`: every entry stored in the index.
    fn scan_mv_index_side(&self, target: &MvCheckTarget, cb: &mut dyn FnMut(&MvEntry<'_>)) -> Result<(), DriverError> {
        let tbl_meta = self.exec.table.read();
        let idx_info = self.idx_info.read();
        let idx_col_len = idx_info.columns.len();
        let (idx_cols, handle_cols) = build_mv_index_scan_cols(&self.exec.table, &idx_info);
        let col_field_types: Vec<FieldType> =
            idx_cols.iter().map(|col| col.read().field_type.array_type()).collect();
        let ignored_partitions = tbl_meta
            .partition
            .as_ref()
            .map_or_else(Vec::new, |partition| partition.read().ids_in_ddl_to_ignore().snapshot());
        let dag = self.build_mv_index_scan_dag_pb(target.index_phy_id, &idx_cols)?;
        let key_ranges = tidb_distsql::index_ranges_to_kv_ranges(
            Some(&self.statement.time_zone),
            &[target.index_phy_id],
            idx_info.id,
            &tidb_ranger::points::full_range(),
        )
        .map_err(range_error)?
        .into_iter()
        .flatten()
        .collect();
        let mut result = self.select(dag, key_ranges, &col_field_types)?;
        let mut chk = self.new_chunk(&col_field_types);
        loop {
            result.next(&mut chk)?;
            if chk.num_rows() == 0 {
                return Ok(());
            }
            for row in (0..chk.num_rows()).map(|i| chk.get_row(i)) {
                // A global index's entry names its partition last.
                let global_phy_id = idx_info.global.then(|| row.get_int64(idx_cols.len() - 1));
                if global_phy_id.is_some_and(|id| ignored_partitions.contains(&id)) {
                    continue;
                }
                let handle = build_handle(&handle_cols, &self.statement, row, global_phy_id)?;
                let encoded = handle.encoded();
                let values: Vec<Datum> =
                    (0..idx_col_len).map(|i| row.get_datum(i, &col_field_types[i])).collect();
                let key = self.gen_index_key(target, values.clone(), &handle)?;
                cb(&MvEntry {
                    handle: &handle,
                    handle_hash: mv_index_handle_hash(&encoded, global_phy_id),
                    hash: mv_index_entry_hash(&key, &encoded, global_phy_id),
                    key: &key,
                    values: &values,
                });
            }
        }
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
            &self.statement.time_zone,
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

fn kv_error(error: tidb_table::tables::KvTableError) -> DriverError {
    DriverError::from(ExecError::Internal(format!("{error:?}").into()))
}

fn range_error(error: impl std::fmt::Debug) -> DriverError {
    DriverError::from(ExecError::Internal(format!("{error:?}").into()))
}

/// Go `handleCols.BuildHandle(sc, row)`, with its partition for a global index.
fn build_handle(
    handle_cols: &HandleCols,
    statement: &PushdownStatementContext,
    row: tidb_chunk::row::Row<'_>,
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
fn handle_column(id: i64, index: usize, ret_type: &FieldType) -> tidb_expr::column::Column {
    let mut column = tidb_expr::column::Column::new(0, ret_type.clone());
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
