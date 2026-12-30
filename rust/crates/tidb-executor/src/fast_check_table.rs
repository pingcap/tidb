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

//! Go `pkg/executor/check_table_index.go`'s `FastCheckTableExec`: with
//! `tidb_enable_fast_table_check` (the default), `ADMIN CHECK` compares each
//! index with the table by SQL on a system session -- a global checksum of
//! `crc32(md5(handle, index columns))`, then bucketed checksums narrowed until
//! few rows differ, then those rows side by side.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::atomic::AtomicI64;
use std::sync::Arc;

use tidb_datatype::DatumRow as _;
use tidb_datatype::Datum;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_model::{GoShared, IndexInfo, TableInfo};
use tidb_table::tables::TableHandle;

use crate::admin_check::{kv_handle_of, AdminCheckError, ReportContext};
use crate::{DriverError, StmtContext};
use operator::{AsyncOperator, Operator as _, SimpleDataChannel, WithSource as _};
use tidb_resourcemanager_pool_workerpool::{NoResult, TaskMayPanic, Worker, WorkerPool};
use tidb_sqlexec::{ExecutionContext, SqlExecutor};
use tikv_client::trace::TraceContext;
use tikv_client::util::with_internal_source_type;

/// Go `CheckTableFastBucketSize`.
pub static CHECK_TABLE_FAST_BUCKET_SIZE: AtomicI64 = AtomicI64::new(1024);

/// Go `queryToRow`: `se.GetSQLExecutor().ExecuteInternal(ctx, sql)` on the
/// system session `BaseExecutor.GetSysSession` hands the check, drained and
/// closed (none for a write).
fn query_to_row(
    ctx: &dyn ExecutionContext,
    se: &dyn SqlExecutor,
    sql: &str,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    tidb_sqlexec::exec_sql(ctx, se, sql, &[])
        .map_err(tidb_driver_error::sql_exec_driver_error)
}

/// Go `kv.WithInternalSourceType(ctx, kv.InternalTxnAdmin)`.
fn admin_context() -> TraceContext {
    with_internal_source_type(&TraceContext::new(), tidb_kv::INTERNAL_TXN_ADMIN)
}

/// The variables Go `applyFastCheckSysSessionVars` copies from the user's
/// session onto the system session; `time_zone` for a multi-valued index only.
const FAST_CHECK_COPIED_VARS: [&str; 8] = [
    tidb_vardef::tidb_vars::TIDB_MEM_QUOTA_QUERY,
    tidb_vardef::tidb_vars::TIDB_DIST_SQL_SCAN_CONCURRENCY,
    tidb_vardef::tidb_vars::TIDB_EXECUTOR_CONCURRENCY,
    "max_execution_time",
    "tikv_client_read_timeout",
    "div_precision_increment",
    "sql_mode",
    "default_week_format",
];

/// What the check takes of the system session's `sessionctx.Context` beside
/// its `GetSQLExecutor()`.
pub trait SysSession: SqlExecutor {
    /// Sets a session variable of `GetSessionVars()`.
    ///
    /// # Errors
    /// The value is not one of the variable's.
    fn set_session_var(&self, name: &str, value: String) -> Result<(), DriverError>;
    /// Go `vars.SnapshotTS, vars.SnapshotInfoschema = readTS, is`.
    fn bind_snapshot(&self, read_ts: u64, is: SessionExtendedInfoSchema);
    /// Go `GetSessionVars().StmtCtx`, with the expression and DistSQL
    /// contexts the session builds from its variables.
    fn stmt_context(&self) -> StmtContext;
}

/// Go `FastCheckTableExec`.
pub struct FastCheckTableExec {
    /// Go `dbName`.
    pub db_name: String,
    /// Go `table.Meta()`.
    pub table: GoShared<TableInfo>,
    /// Go `indexInfos`.
    pub index_infos: Vec<GoShared<IndexInfo>>,
    /// Go `readTS`: the statement's read timestamp.
    pub read_ts: u64,
    /// Go `is`: the statement's schema.
    pub is: SessionExtendedInfoSchema,
    /// The user session's values of the variables the check copies.
    vars: Vec<(&'static str, String)>,
    /// The user session's `time_zone`.
    time_zone: String,
    /// The store's coprocessor client.
    pub client: Arc<dyn tidb_kv::Client>,
    /// Go `w.sctx.GetSessionVars().StmtCtx.MemTracker`.
    pub mem_tracker: Arc<tidb_memory::Tracker>,
    /// What the inconsistency reports read of the user's session.
    pub report: ReportContext,
    /// Go `w.sctx.GetSessionVars().StmtCtx.TimeZone()`.
    pub zone: tidb_datatype::SessionTimeZone,
}

impl FastCheckTableExec {
    /// Go `buildCheckTable`'s `FastCheckTableExec` for the statement `ctx` of
    /// the session `vars` belong to.
    pub(crate) fn new(
        ctx: &StmtContext,
        vars: &tidb_variable::SessionVars,
        db_name: String,
        (table, index_infos): (GoShared<TableInfo>, Vec<GoShared<IndexInfo>>),
        read_ts: u64,
        is: SessionExtendedInfoSchema,
    ) -> Result<Self, DriverError> {
        let var = |name: &str| vars.get_system(name).unwrap_or_default();
        Ok(Self {
            db_name,
            table,
            index_infos,
            read_ts,
            is,
            vars: FAST_CHECK_COPIED_VARS.iter().map(|name| (*name, var(name))).collect(),
            time_zone: var("time_zone"),
            client: crate::statement_store(ctx)
                .get_client()
                .ok_or_else(|| DriverError::unsupported("the store has no coprocessor client"))?,
            mem_tracker: Arc::clone(ctx.statement_memory().stmt_tracker()),
            report: ReportContext::of(ctx),
            zone: ctx.session_zone(),
        })
    }

    /// Go `FastCheckTableExec.Next`: checks every index, invisible ones
    /// included, and answers the first failure.
    pub(crate) fn next(self: Arc<Self>, get_sys_session: GetSysSession) -> Result<(), DriverError> {
        if self.index_infos.is_empty() {
            return Ok(());
        }
        let ch = SimpleDataChannel::new();
        let wctx = Arc::new(operator::Context::new());
        let worker = CheckIndexWorker { e: Arc::clone(&self), get_sys_session };
        let op = AsyncOperator::new(
            Arc::clone(&wctx),
            WorkerPool::new(
                "checkIndex".to_owned(),
                tidb_resourcemanager_util::Component::CheckTable,
                FAST_CHECK_TABLE_INDEX_CONCURRENCY as isize,
                move || Some(Box::new(worker.clone())),
                vec![],
            ),
        );
        op.set_source(ch.clone());
        op.open().map_err(operator_error)?;
        for index_offset in 0..self.index_infos.len() {
            if !ch.send_or_done(CheckIndexTask { index_offset }, &wctx) {
                break;
            }
        }
        ch.finish();
        let closed = op.close();
        wctx.operator_err().map_or(closed, Err).map_err(operator_error)
    }
}

/// Go `BaseExecutor.GetSysSession`, which every worker calls for each index.
pub type GetSysSession = Arc<dyn Fn() -> Result<Box<dyn SysSession>, DriverError> + Send + Sync>;

/// Go `fastCheckTableIndexConcurrency`.
pub(crate) const FAST_CHECK_TABLE_INDEX_CONCURRENCY: usize = 3;

/// The error a worker answered.
fn operator_error(error: operator::OperatorError) -> DriverError {
    match error.cause().downcast_ref::<DriverError>() {
        Some(error) => error.clone(),
        None => DriverError::from(tidb_terror::MysqlError::unknown(error.to_string())),
    }
}

/// Go `checkIndexTask`.
struct CheckIndexTask {
    index_offset: usize,
}

impl TaskMayPanic<operator::OperatorError> for CheckIndexTask {
    /// Go `RecoverArgs`.
    fn recover_args(&self) -> (String, String, Option<operator::OperatorError>) {
        ("fast_check_table".to_owned(), "checkIndexTask".to_owned(), None)
    }
}

/// Go `checkIndexWorker`.
#[derive(Clone)]
struct CheckIndexWorker {
    e: Arc<FastCheckTableExec>,
    get_sys_session: GetSysSession,
}

impl Worker<CheckIndexTask, NoResult, operator::OperatorError> for CheckIndexWorker {
    fn handle_task(&mut self, task: CheckIndexTask, _: &mut dyn FnMut(NoResult)) -> Result<(), operator::OperatorError> {
        handle_task(&self.e, &*self.get_sys_session, &self.e.index_infos[task.index_offset])
            .map_err(operator::OperatorError::from_error)
    }

    fn close(&mut self) -> Result<(), operator::OperatorError> {
        Ok(())
    }
}

/// Go `failpoint.InjectCall("fastCheckTableAfterInitSessCtx",
/// se.GetSessionVars(), &fpErr)`'s function: the system session after
/// `applyFastCheckSysSessionVars`, and the error the check then answers.
pub type AfterInitSessCtxFn = dyn Fn(&dyn SqlExecutor, &mut Option<DriverError>) + Send + Sync;

/// Go `applyFastCheckSysSessionVars` and the snapshot every check reads at.
/// The system session is not pooled, so nothing is restored after the check.
fn apply_fast_check_sys_session_vars(
    exec: &FastCheckTableExec,
    se: &dyn SysSession,
    idx_info: &IndexInfo,
) -> Result<(), DriverError> {
    se.set_session_var(tidb_vardef::tidb_vars::TIDB_OPT_USE_INVISIBLE_INDEXES, "1".to_owned())?;
    for (name, value) in &exec.vars {
        se.set_session_var(name, value.clone())?;
    }
    // An ordinary partial index's check evaluates its condition in the system
    // session's time zone.
    if idx_info.mv_index {
        se.set_session_var("time_zone", exec.time_zone.clone())?;
    }
    se.bind_snapshot(exec.read_ts, exec.is.clone());
    Ok(())
}

/// Go `groupByChecksum`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct GroupByChecksum {
    bucket: u64,
    checksum: u64,
    count: i64,
}

/// Go `getCheckSum`.
fn get_check_sum(se: &dyn SqlExecutor, sql: &str) -> Result<Vec<GroupByChecksum>, DriverError> {
    Ok(query_to_row(&admin_context(), se, sql)?
        .iter()
        .map(|row| GroupByChecksum {
            bucket: row.get_uint64(1),
            checksum: row.get_uint64(0),
            count: row.get_int64(2),
        })
        .collect())
}

/// Go `getGlobalCheckSum`.
fn get_global_check_sum(se: &dyn SqlExecutor, sql: &str) -> Result<(u64, i64), DriverError> {
    let rows = query_to_row(&admin_context(), se, sql)?;
    let Some(row) = rows.first() else {
        return Ok((0, 0));
    };
    Ok((row.get_uint64(0), row.get_int64(1)))
}

/// Go `TableName`: `schema`.`table`.
fn table_name(schema: &str, table: &str) -> String {
    format!("`{}`.`{}`", escape_name(schema), escape_name(table))
}

/// Go `ColumnName`: `column`.
fn column_name(column: &str) -> String {
    format!("`{}`", escape_name(column))
}

fn escape_name(name: &str) -> String {
    name.replace('`', "``")
}

/// Go `kv.Handle.Compare`: integer handles by value, common handles by their
/// encoded bytes.
fn compare_handle(a: &TableHandle, b: &TableHandle) -> Ordering {
    match (a, b) {
        (TableHandle::Int(a), TableHandle::Int(b)) => a.cmp(b),
        (TableHandle::Common(a), TableHandle::Common(b)) => a.cmp(b),
        (TableHandle::Int(_), TableHandle::Common(_)) => Ordering::Less,
        (TableHandle::Common(_), TableHandle::Int(_)) => Ordering::Greater,
    }
}

/// Go `consistency.RecordData`.
#[derive(Clone)]
struct RecordData {
    handle: TableHandle,
    values: Vec<Datum>,
}

/// Go `checkIndexWorker.HandleTask`.
fn handle_task(
    exec: &FastCheckTableExec,
    get_sys_session: &dyn Fn() -> Result<Box<dyn SysSession>, DriverError>,
    index: &GoShared<IndexInfo>,
) -> Result<(), DriverError> {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockFastCheckTableError").is_some() {
        return Err(DriverError::unsupported("mock fast check table error"));
    }
    let idx_info = &*index.read();
    let sys_session = get_sys_session()?;
    apply_fast_check_sys_session_vars(exec, sys_session.as_ref(), idx_info)?;
    let se: &dyn SqlExecutor = sys_session.as_ref();
    let mut fp_err = None;
    tidb_failpoint::inject_call_ref::<AfterInitSessCtxFn>(
        "github.com/pingcap/tidb/pkg/executor/fastCheckTableAfterInitSessCtx",
        |f| f(se, &mut fp_err),
    );
    if let Some(error) = fp_err {
        return Err(error);
    }
    let ctx = admin_context();
    query_to_row(&ctx, se, "begin")?;
    if idx_info.mv_index {
        return crate::check_table_mv_index::check_mv_index(exec, &sys_session.stmt_context(), index);
    }

    let bucket_size = CHECK_TABLE_FAST_BUCKET_SIZE.load(std::sync::atomic::Ordering::Relaxed);
    let tbl_meta = &*exec.table.read();
    let tbl_name = table_name(&exec.db_name, tbl_meta.name.original());
    let column = |offset: i64| tbl_meta.columns.get(offset as usize).expect("index column offset").clone();

    let mut pk_cols = Vec::new();
    let mut pk_types = Vec::new();
    if tbl_meta.is_common_handle {
        let pk = tbl_meta.get_primary_key().expect("a clustered table has a primary key");
        for col_info in pk.read().columns.iter_deref() {
            let col_info = col_info.read();
            pk_cols.push(column_name(col_info.name.original()));
            pk_types.push(column(col_info.offset).read().field_type.clone());
        }
    } else if tbl_meta.pk_is_handle {
        pk_cols.push(column_name(tbl_meta.get_pk_name().original()));
    } else {
        // Support decoding _tidb_rowid.
        pk_cols.push(column_name(tidb_model::column::EXTRA_HANDLE_NAME));
    }
    let handle_columns = pk_cols.join(",");

    let idx_columns: Vec<_> = idx_info.columns.iter_deref().map(|col| col.read().clone()).collect();
    let index_col_names: Vec<String> = idx_columns
        .iter()
        .map(|col| {
            let tbl_col = column(col.offset);
            let tbl_col = tbl_col.read();
            if tbl_col.is_virtual_generated() && tbl_col.hidden {
                tbl_col.generated_expr_string.clone()
            } else {
                column_name(col.name.original())
            }
        })
        .collect();
    let index_columns = index_col_names.join(",");

    // CheckSum of (handle + index columns).
    let md5_handle_and_index_col = format!("crc32(md5(concat_ws(0x2, {handle_columns}, {index_columns})))");
    // Used to group by and order.
    let md5_handle = format!("crc32(md5(concat_ws(0x2, {handle_columns})))");

    let mut table_row_cnt_to_check = 0_i64;
    let mut offset = 0_i64;
    let mut modulus = 1_i64;
    let mut meet_error = false;
    let lookup_check_threshold = 100_i64;
    let mut check_once = false;

    let idx_condition = if idx_info.has_condition() {
        format!("({}) AND ", idx_info.condition_expr_string)
    } else {
        String::new()
    };
    let idx_name = idx_info.name.original();

    // Quick pass: avoid bucketed grouping if table/index checksum already
    // matches (Go `quickPassGlobalChecksum`).
    let table_global_query = format!(
        "select /*+ read_from_storage(tikv[{tbl_name}]), AGG_TO_COP() */ bit_xor({md5_handle_and_index_col}), count(*) from {tbl_name} use index() where {idx_condition}(0 = 0)"
    );
    let index_global_query = format!(
        "select /*+ AGG_TO_COP() */ bit_xor({md5_handle_and_index_col}), count(*) from {tbl_name} use index(`{idx_name}`) where {idx_condition}(0 = 0)"
    );
    let (table_global_checksum, table_global_cnt) = get_global_check_sum(se, &table_global_query)?;
    let (index_global_checksum, index_global_cnt) = get_global_check_sum(se, &index_global_query)?;
    let mut matched = table_global_cnt == index_global_cnt && table_global_checksum == index_global_checksum;
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/forceAdminCheckBucketed").is_some() {
        matched = false;
    }
    if matched {
        return Ok(());
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockFastCheckTableBucketedCalled").is_some() {
        return Err(DriverError::unsupported("mock fast check table bucketed called"));
    }

    let mut times = 0;
    const MAX_TIMES: i32 = 10;
    while table_row_cnt_to_check > lookup_check_threshold || !check_once {
        times += 1;
        if times == MAX_TIMES {
            tidb_logutil::bg_logger().warn(
                "compare checksum by group reaches time limit",
                &[tidb_log::Field::new("times", tidb_log::Value::I64(i64::from(times)))],
            );
            break;
        }
        let mut where_key = format!("((cast({md5_handle} as signed) - {offset}) % {modulus})");
        let group_by_key = format!("((cast({md5_handle} as signed) - {offset}) div {modulus} % {bucket_size})");
        if !check_once {
            where_key = "0".to_owned();
        }
        check_once = true;

        let tbl_query = format!(
            "select /*+ read_from_storage(tikv[{tbl_name}]), AGG_TO_COP() */ bit_xor({md5_handle_and_index_col}), {group_by_key}, count(*) from {tbl_name} use index() where {idx_condition}({where_key} = 0) group by {group_by_key}"
        );
        let idx_query = format!(
            "select /*+ AGG_TO_COP() */ bit_xor({md5_handle_and_index_col}), {group_by_key}, count(*) from {tbl_name} use index(`{idx_name}`) where {idx_condition} ({where_key} = 0) group by{group_by_key}"
        );
        tidb_logutil::bg_logger().info(
            "fast check table by group",
            &[
                tidb_log::Field::new("table name", tidb_log::Value::Str(tbl_meta.name.original().to_owned())),
                tidb_log::Field::new("index name", tidb_log::Value::Str(idx_name.to_owned())),
                tidb_log::Field::new("times", tidb_log::Value::I64(i64::from(times))),
                tidb_log::Field::new("current offset", tidb_log::Value::I64(offset)),
                tidb_log::Field::new("current mod", tidb_log::Value::I64(modulus)),
                tidb_log::Field::new("bucket size", tidb_log::Value::I64(bucket_size)),
                tidb_log::Field::new("table sql", tidb_log::Value::Str(tbl_query.clone())),
                tidb_log::Field::new("index sql", tidb_log::Value::Str(idx_query.clone())),
            ],
        );

        // Compute table side checksum.
        let mut table_checksum = get_check_sum(se, &tbl_query)?;
        table_checksum.sort_by_key(|checksum| checksum.bucket);
        // Compute index side checksum.
        let mut index_checksum = get_check_sum(se, &idx_query)?;
        index_checksum.sort_by_key(|checksum| checksum.bucket);

        let table_checksum_map: HashMap<u64, GroupByChecksum> =
            table_checksum.iter().map(|checksum| (checksum.bucket, *checksum)).collect();
        let index_checksum_map: HashMap<u64, GroupByChecksum> =
            index_checksum.iter().map(|checksum| (checksum.bucket, *checksum)).collect();
        for bkt_idx in 0..bucket_size as u64 {
            let message = match (table_checksum_map.get(&bkt_idx), index_checksum_map.get(&bkt_idx)) {
                (Some(tbl), Some(idx)) if tbl.checksum != idx.checksum || tbl.count != idx.count => {
                    "found different checksum in the same bucket"
                }
                (Some(_), None) => "found bucket only exists in table side",
                (None, Some(_)) => "found bucket only exists in index side",
                _ => continue,
            };
            tidb_logutil::bg_logger().info(message, &[tidb_log::Field::new("bucket", tidb_log::Value::U64(bkt_idx))]);
        }

        let mut current_offset = 0_i64;
        meet_error = false;
        // Every checksum in table side should be the same as the index side.
        let mut i = 0;
        while i < table_checksum.len() && i < index_checksum.len() {
            if table_checksum[i].bucket != index_checksum[i].bucket
                || table_checksum[i].checksum != index_checksum[i].checksum
            {
                if table_checksum[i].bucket <= index_checksum[i].bucket {
                    current_offset = table_checksum[i].bucket as i64;
                    table_row_cnt_to_check = table_checksum[i].count;
                } else {
                    current_offset = index_checksum[i].bucket as i64;
                    table_row_cnt_to_check = index_checksum[i].count;
                }
                meet_error = true;
                break;
            }
            i += 1;
        }

        if !meet_error && i < index_checksum.len() && i == table_checksum.len() {
            // Table side has fewer buckets.
            current_offset = index_checksum[i].bucket as i64;
            table_row_cnt_to_check = index_checksum[i].count;
            meet_error = true;
        } else if !meet_error && i < table_checksum.len() && i == index_checksum.len() {
            // Index side has fewer buckets.
            current_offset = table_checksum[i].bucket as i64;
            table_row_cnt_to_check = table_checksum[i].count;
            meet_error = true;
        }

        if !meet_error {
            if times != 1 {
                tidb_logutil::bg_logger().error(
                    "unexpected result, no error detected in this round, but an error is detected in the previous round",
                    &[
                        tidb_log::Field::new("times", tidb_log::Value::I64(i64::from(times))),
                        tidb_log::Field::new("offset", tidb_log::Value::I64(offset)),
                        tidb_log::Field::new("mod", tidb_log::Value::I64(modulus)),
                    ],
                );
            }
            break;
        }

        offset += current_offset * modulus;
        modulus *= bucket_size;
    }

    if !meet_error {
        return Ok(());
    }
    let group_by_key = format!("((cast({md5_handle} as signed) - {offset}) % {modulus})");
    let index_sql = format!(
        "select /*+ AGG_TO_COP() */ {handle_columns}, {index_columns}, {md5_handle_and_index_col} from {tbl_name} use index(`{idx_name}`) where {idx_condition}({group_by_key} = 0) order by {handle_columns}"
    );
    let table_sql = format!(
        "select /*+ read_from_storage(tikv[{tbl_name}]), AGG_TO_COP() */ {handle_columns}, {index_columns}, {md5_handle_and_index_col} from {tbl_name} use index() where {idx_condition}({group_by_key} = 0) order by {handle_columns}"
    );
    let idx_row = query_to_row(&ctx, se, &index_sql)?;
    let tbl_row = query_to_row(&ctx, se, &table_sql)?;

    let get_handle_from_row = |row: &[Datum]| -> Result<TableHandle, DriverError> {
        if tbl_meta.is_common_handle {
            let handle_datum = row[..pk_types.len()].to_vec();
            let handle_bytes = tidb_codec::Encoder::new(tidb_datatype::new_collation_enabled())
                .encode_key(&handle_datum)
                .map_err(|error| DriverError::unsupported(error.to_string()))?;
            return Ok(TableHandle::Common(handle_bytes));
        }
        Ok(TableHandle::Int(row.get_int64(0)))
    };
    let get_value_from_row = |row: &[Datum]| row[pk_cols.len()..pk_cols.len() + idx_columns.len()].to_vec();
    let get_check_sum = |row: &[Datum]| row.get_uint64(pk_cols.len() + idx_columns.len());
    // Go `ir()`: the reporter over the table's record keys and the index's
    // keys of a record's values (`w.table.Indices()`' `GenIndexKey`).
    let report = |handle: &TableHandle, index: Option<&RecordData>, table: Option<&RecordData>| -> DriverError {
        let kv = |record: &RecordData| -> Result<tidb_logutil_consistency::RecordData, DriverError> {
            Ok(tidb_logutil_consistency::RecordData {
                handle: kv_handle_of(&record.handle).map_err(crate::admin::admin_check_error)?,
                values: record.values.clone(),
            })
        };
        let (handle, idx_row, tbl_row) = match (kv_handle_of(handle), index.map(kv).transpose(), table.map(kv).transpose()) {
            (Ok(handle), Ok(idx_row), Ok(tbl_row)) => (handle, idx_row, tbl_row),
            (Err(error), _, _) => return crate::admin::admin_check_error(error),
            (_, Err(error), _) | (_, _, Err(error)) => return error,
        };
        let w_table = tidb_table::table_from_meta::table_from_meta(tbl_meta, &tidb_table::table_from_meta::AutoIdSource::Unavailable).ok();
        let handle_encode = |handle: &tidb_kv::Handle| {
            Some(tidb_tablecodec::table_key::encode_row_key_with_handle(
                tbl_meta.id,
                &TableHandle::from(handle).record_handle(),
            ))
        };
        let index_encode = |idx_row: &tidb_logutil_consistency::RecordData| {
            let w_table = w_table.as_ref()?;
            let values = &idx_row.values[..idx_info.columns.len().min(idx_row.values.len())];
            w_table
                .gen_index_key(idx_info.id, values, Some(&TableHandle::from(&idx_row.handle)), tbl_meta.id, &exec.zone)
                .ok()
                .map(|(key, _)| key)
        };
        let reporter = tidb_logutil_consistency::Reporter {
            handle_encode: &handle_encode,
            index_encode: Some(&index_encode),
            tbl: tbl_meta,
            idx: idx_info,
            enable_redact_log: exec.report.enable_redact_log.clone(),
            storage: exec.report.storage.clone(),
        };
        crate::admin::admin_check_error(AdminCheckError::Report(reporter.report_admin_check_inconsistent(
            &handle,
            idx_row.as_ref(),
            tbl_row.as_ref(),
        )))
    };

    let mut last_table_record: Option<RecordData> = None;
    let mut i = 0;
    while i < tbl_row.len() || i < idx_row.len() {
        let table_record = if i == tbl_row.len() {
            // No more rows in table side.
            None
        } else {
            Some(RecordData {
                handle: get_handle_from_row(&tbl_row[i])?,
                values: get_value_from_row(&tbl_row[i]),
            })
        };
        let index_record = if i == idx_row.len() {
            // No more rows in index side.
            None
        } else {
            Some(RecordData {
                handle: get_handle_from_row(&idx_row[i])?,
                values: get_value_from_row(&idx_row[i]),
            })
        };

        match (&table_record, &index_record) {
            (None, Some(index_record)) => {
                let table_record = last_table_record
                    .as_ref()
                    .filter(|last| compare_handle(&last.handle, &index_record.handle) == Ordering::Equal);
                return Err(report(&index_record.handle, Some(index_record), table_record));
            }
            (Some(table_record), None) => return Err(report(&table_record.handle, None, Some(table_record))),
            (Some(table_record), Some(index_record)) => {
                let order = compare_handle(&table_record.handle, &index_record.handle);
                if order == Ordering::Equal && get_check_sum(&tbl_row[i]) != get_check_sum(&idx_row[i]) {
                    return Err(report(&table_record.handle, Some(index_record), Some(table_record)));
                }
                if order == Ordering::Less {
                    return Err(report(&table_record.handle, None, Some(table_record)));
                }
                if order == Ordering::Greater {
                    let last = last_table_record
                        .as_ref()
                        .filter(|last| compare_handle(&last.handle, &index_record.handle) == Ordering::Equal);
                    return Err(report(&index_record.handle, Some(index_record), last));
                }
            }
            (None, None) => unreachable!("the loop runs while either side has a row"),
        }
        i += 1;
        last_table_record = table_record;
    }
    Ok(())
}
