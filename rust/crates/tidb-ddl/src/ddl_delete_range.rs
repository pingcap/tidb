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

//! Go's delete ranges (`pkg/ddl/delete_range.go`, `delete_range_util.go`,
//! `pkg/ddl/util`): a finished job that leaves keys behind records them in
//! `mysql.gc_delete_range` (`insertJobIntoDeleteRangeTable`), and whoever
//! owns the store's garbage collection deletes them and moves the rows to
//! `mysql.gc_delete_range_done` (`CompleteDeleteRange`).

use std::collections::HashMap;

use tidb_datatype::Datum;
use tidb_model::{ActionType, GoShared, IndexArg, Job, JobState, ModifyIndexArgs};

use tidb_ddl_build::plan_error::DdlPlanError;
use tidb_ddl_logutil::ddl_logger;
use tidb_log::{Field, Value};
use tidb_logutil::zap_error;
use tidb_tablecodec::table_key::TEMP_INDEX_PREFIX;

use crate::cluster_ddl::action_spec::action_gc;
use crate::cluster_ddl::job_need_gc;

/// Go `batchInsertDeleteRangeSize` (`defaultBatchInsertDeleteRangeSize`,
/// aa35ae3bb3d): drop schema records its tables in batches of this many.
/// Every batch is a statement and a transaction of its own, so small
/// batches make dropping a schema with many tables or partitions slow.
/// Dropping a table already inserts all its partitions, up to 8192, in one
/// statement.
const BATCH_INSERT_DELETE_RANGE_SIZE: usize = 8192;

/// Go `insertDeleteRangeSQLPrefix`.
const INSERT_DELETE_RANGE_SQL_PREFIX: &str = "INSERT IGNORE INTO mysql.gc_delete_range VALUES ";
/// Go `insertDeleteRangeSQLValue`.
const INSERT_DELETE_RANGE_SQL_VALUE: &str = "(%?, %?, %?, %?, %?)";


/// Go `util.DelRangeTask`: one range of keys a job left behind.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DelRangeTask {
    /// `job_id`.
    pub job_id: i64,
    /// `element_id`.
    pub element_id: i64,
    /// `start_key`, decoded from hex.
    pub start_key: Vec<u8>,
    /// `end_key`, decoded from hex.
    pub end_key: Vec<u8>,
}

/// Go `elementIDAlloc`: element ids numbered 1, 2, ... per job, one per
/// physical table and one per (physical table, index).
#[derive(Default)]
pub(crate) struct ElementIdAlloc {
    physical_ids: HashMap<i64, i64>,
    index_ids: HashMap<(i64, i64), i64>,
}

impl ElementIdAlloc {
    fn next(&self) -> i64 {
        (self.physical_ids.len() + self.index_ids.len() + 1) as i64
    }

    fn alloc_for_index_id(&mut self, physical_id: i64, index_id: i64) -> i64 {
        if let Some(id) = self.index_ids.get(&(physical_id, index_id)) {
            return *id;
        }
        let next = self.next();
        self.index_ids.insert((physical_id, index_id), next);
        next
    }

    fn alloc_for_physical_id(&mut self, table_id: i64) -> i64 {
        if let Some(id) = self.physical_ids.get(&table_id) {
            return *id;
        }
        let next = self.next();
        self.physical_ids.insert(table_id, next);
        next
    }
}

/// Go `AddDelRangeJobInternal`: the ranges a finished job left behind, each
/// with its element id, handed to `wrapper`.
///
/// # Errors
///
/// The job's arguments do not decode, or a statement's error.
pub fn add_del_range_job_internal(
    wrapper: &mut dyn DelRangeExecWrapper,
    job: &mut Job,
) -> Result<(), DdlPlanError> {
    let mut ea = ElementIdAlloc::default();
    if job.multi_schema_info.is_some() {
        insert_job_into_delete_range_table_multi_schema(wrapper, job, &mut ea)
    } else {
        insert_job_into_delete_range_table(wrapper, job, &mut ea)
    }
}

/// Go `insertJobIntoDeleteRangeTableMultiSchema`.
pub(crate) fn insert_job_into_delete_range_table_multi_schema(
    wrapper: &mut dyn DelRangeExecWrapper,
    job: &mut Job,
    ea: &mut ElementIdAlloc,
) -> Result<(), DdlPlanError> {
    for_each_sub_job(job, |mut proxy_job| {
        if job_need_gc(&mut proxy_job) {
            insert_job_into_delete_range_table(wrapper, &mut proxy_job, ea)?;
        }
        Ok(())
    })
}

/// The proxy jobs of a multi-schema change's sub-jobs, which Go's loops over
/// `job.MultiSchemaInfo.SubJobs` make: none for a missing sub-job or one that
/// is a multi-schema change itself.
pub(crate) fn for_each_sub_job<E>(job: &Job, mut f: impl FnMut(Job) -> Result<(), E>) -> Result<(), E> {
    let Some(info) = &job.multi_schema_info else { return Ok(()) };
    let sub_jobs = info.read().sub_jobs.handles();
    for (i, sub) in sub_jobs.into_iter().enumerate() {
        let Some(sub) = sub.filter(|sub| sub.read().type_ != ActionType::ACTION_MULTI_SCHEMA_CHANGE) else {
            continue;
        };
        let proxy_job = sub.read().to_proxy_job(job, i as i64);
        f(proxy_job)?;
    }
    Ok(())
}

/// Go `insertJobIntoDeleteRangeTable`: what the finished job's action leaves
/// behind, by its [`crate::cluster_ddl::action_spec::action_gc`].
fn insert_job_into_delete_range_table(
    wrapper: &mut dyn DelRangeExecWrapper,
    job: &mut Job,
    ea: &mut ElementIdAlloc,
) -> Result<(), DdlPlanError> {
    wrapper.update_tso_for_job()?;
    wrapper.set_internal_source_type(crate::job_ctx::get_ddl_request_source(job.type_));
    match action_gc(job.type_) {
        Some(gc) => (gc.insert_del_range)(wrapper, job, ea),
        None => Ok(()),
    }
}

/// A finished job's arguments, which `get` decodes.
pub(crate) fn finished_args<T>(
    job: &mut Job,
    get: impl FnOnce(&mut Job) -> Result<Option<T>, serde_json::Error>,
) -> Result<T, DdlPlanError> {
    get(job)
        .map_err(|error| DdlPlanError::Encode(error.to_string()))?
        .ok_or_else(|| DdlPlanError::Encode(format!("missing finished args for {} job {}", job.type_, job.id)))
}

/// The arguments of a finished DROP INDEX or DROP PRIMARY KEY and their first
/// index.
pub(crate) fn finished_drop_index_args(
    job: &mut Job,
) -> Result<(GoShared<ModifyIndexArgs>, GoShared<IndexArg>), DdlPlanError> {
    let args = tidb_model::get_finished_modify_index_args(job)
        .map_err(|error| DdlPlanError::Encode(error.to_string()))?;
    let first = args.as_ref().and_then(|args| {
        let args = args.read();
        (args.index_args.len() > 0).then(|| args.index_args.get(0)).flatten()
    });
    args.zip(first)
        .ok_or_else(|| DdlPlanError::Encode(format!("missing finished index args for {} job {}", job.type_, job.id)))
}

/// Go `insertDropSchemaDelRange`.
pub(crate) fn insert_drop_schema_del_range(
    wrapper: &mut dyn DelRangeExecWrapper,
    job: &mut Job,
    ea: &mut ElementIdAlloc,
) -> Result<(), DdlPlanError> {
    let args = finished_args(job, tidb_model::get_finished_drop_schema_args)?;
    let table_ids = args.read().all_dropped_table_ids.get().snapshot();
    for batch in table_ids.chunks(BATCH_INSERT_DELETE_RANGE_SIZE) {
        do_batch_delete_tables_range(wrapper, job.id, batch, ea, "drop schema: table IDs")?;
    }
    Ok(())
}

/// Go `insertDropTableDelRange`.
pub(crate) fn insert_drop_table_del_range(
    wrapper: &mut dyn DelRangeExecWrapper,
    job: &mut Job,
    ea: &mut ElementIdAlloc,
) -> Result<(), DdlPlanError> {
    let args = finished_args(job, tidb_model::get_finished_drop_table_args)?;
    let physical_table_ids = args.read().old_partition_ids.clone();
    if !physical_table_ids.is_empty() {
        do_batch_delete_tables_range(wrapper, job.id, &physical_table_ids, ea, "drop table: partition table IDs")?;
    }
    // The logical table may contain global index regions, so its range is
    // deleted too.
    do_batch_delete_tables_range(wrapper, job.id, &[job.table_id], ea, "drop table: table ID")
}

/// Go `insertCreateMaterializedViewDelRange`.
pub(crate) fn insert_create_materialized_view_del_range(
    wrapper: &mut dyn DelRangeExecWrapper,
    job: &mut Job,
    ea: &mut ElementIdAlloc,
) -> Result<(), DdlPlanError> {
    if !job.is_rollback_done() || job.table_id == 0 {
        return Ok(());
    }
    do_batch_delete_tables_range(wrapper, job.id, &[job.table_id], ea, "create materialized view rollback: table ID")
}

/// Go `insertMViewCutoverDelRange`: the retired view and its retired log; a
/// cancelled cutover retires only the unused replacement log.
pub(crate) fn insert_mview_cutover_del_range(
    wrapper: &mut dyn DelRangeExecWrapper,
    job: &mut Job,
    ea: &mut ElementIdAlloc,
) -> Result<(), DdlPlanError> {
    let args = finished_args(job, tidb_model::get_refresh_materialized_view_complete_out_of_place_cutover_args)?;
    let args = args.read();
    let mut table_ids = vec![args.old_mview_id];
    if job.is_cancelled() {
        if args.new_mlog_id == 0 {
            return Ok(());
        }
        table_ids = vec![args.new_mlog_id];
    } else if args.old_mlog_id != 0 {
        table_ids.push(args.old_mlog_id);
    }
    do_batch_delete_tables_range(
        wrapper,
        job.id,
        &table_ids,
        ea,
        "refresh materialized view out-of-place cutover: retired table ID",
    )
}

/// Go `insertTruncateTableDelRange`.
pub(crate) fn insert_truncate_table_del_range(
    wrapper: &mut dyn DelRangeExecWrapper,
    job: &mut Job,
    ea: &mut ElementIdAlloc,
) -> Result<(), DdlPlanError> {
    let args = finished_args(job, tidb_model::get_finished_truncate_table_args)?;
    let old_partition_ids = args.read().old_partition_ids.get().snapshot();
    if !old_partition_ids.is_empty() {
        do_batch_delete_tables_range(wrapper, job.id, &old_partition_ids, ea, "truncate table: partition table IDs")?;
    }
    // Always delete the table range, even when it's a partitioned table where
    // it may contain global index regions.
    do_batch_delete_tables_range(wrapper, job.id, &[job.table_id], ea, "truncate table: table ID")
}

/// Go `insertDropTablePartitionDelRange`.
pub(crate) fn insert_drop_table_partition_del_range(
    wrapper: &mut dyn DelRangeExecWrapper,
    job: &mut Job,
    ea: &mut ElementIdAlloc,
) -> Result<(), DdlPlanError> {
    let args = finished_args(job, tidb_model::get_finished_table_partition_args)?;
    let ids = args.read().old_physical_table_ids.get().snapshot();
    do_batch_delete_tables_range(wrapper, job.id, &ids, ea, "drop partition: physical table ID(s)")
}

/// Go `insertReorganizePartitionDelRange`: the dropped partitions and the
/// replaced global indexes.
pub(crate) fn insert_reorganize_partition_del_range(
    wrapper: &mut dyn DelRangeExecWrapper,
    job: &mut Job,
    ea: &mut ElementIdAlloc,
) -> Result<(), DdlPlanError> {
    let args = finished_args(job, tidb_model::get_finished_table_partition_args)?;
    let args = args.read();
    for idx in args.old_global_indexes.get().snapshot() {
        do_batch_delete_indice_range(
            wrapper,
            job.id,
            idx.table_id,
            &[idx.index_id],
            ea,
            "reorganize partition, replaced global indexes",
        )?;
    }
    let ids = args.old_physical_table_ids.get().snapshot();
    do_batch_delete_tables_range(wrapper, job.id, &ids, ea, "reorganize partition: physical table ID(s)")
}

/// Go `insertTruncateTablePartitionDelRange`.
pub(crate) fn insert_truncate_table_partition_del_range(
    wrapper: &mut dyn DelRangeExecWrapper,
    job: &mut Job,
    ea: &mut ElementIdAlloc,
) -> Result<(), DdlPlanError> {
    let args = finished_args(job, tidb_model::get_truncate_table_args)?;
    let ids = args.read().old_partition_ids.get().snapshot();
    do_batch_delete_tables_range(wrapper, job.id, &ids, ea, "truncate partition: physical table ID(s)")
}

/// Go `insertAddIndexDelRange`: ADD INDEX and ADD PRIMARY KEY need it when
/// they are rolled back after a cancellation, too.
pub(crate) fn insert_add_index_del_range(
    wrapper: &mut dyn DelRangeExecWrapper,
    job: &mut Job,
    ea: &mut ElementIdAlloc,
) -> Result<(), DdlPlanError> {
    let args = finished_args(job, tidb_model::get_finished_modify_index_args)?;
    let args = args.read();
    let partition_ids = args.partition_ids.snapshot();
    let physical_ids = if partition_ids.is_empty() { vec![job.table_id] } else { partition_ids };
    for index_arg in args.index_args.iter_deref() {
        let index_arg = index_arg.read();
        let temp_idx_id = TEMP_INDEX_PREFIX | index_arg.index_id;
        let index_ids = if job.state == JobState::ROLLBACK_DONE {
            vec![index_arg.index_id, temp_idx_id]
        } else {
            vec![temp_idx_id]
        };
        let global = [job.table_id];
        for pid in if index_arg.is_global { &global[..] } else { &physical_ids } {
            do_batch_delete_indice_range(wrapper, job.id, *pid, &index_ids, ea, "add index: physical table ID(s)")?;
        }
    }
    Ok(())
}

/// Go `insertDropIndexDelRange`.
pub(crate) fn insert_drop_index_del_range(
    wrapper: &mut dyn DelRangeExecWrapper,
    job: &mut Job,
    ea: &mut ElementIdAlloc,
) -> Result<(), DdlPlanError> {
    let (args, index_arg) = finished_drop_index_args(job)?;
    let index_ids = [index_arg.read().index_id];
    let partition_ids = args.read().partition_ids.snapshot();
    // No partition ids: the dropped index is a global one, even of a
    // partitioned table.
    if partition_ids.is_empty() {
        return do_batch_delete_indice_range(wrapper, job.id, job.table_id, &index_ids, ea, "drop index: table ID");
    }
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/checkDropGlobalIndex", |val| {
        if val.bool() {
            panic!("drop global index must not delete partition index range");
        }
    });
    for pid in partition_ids {
        do_batch_delete_indice_range(wrapper, job.id, pid, &index_ids, ea, "drop index: partition table ID")?;
    }
    Ok(())
}

/// Go `insertDropColumnDelRange`.
pub(crate) fn insert_drop_column_del_range(
    wrapper: &mut dyn DelRangeExecWrapper,
    job: &mut Job,
    ea: &mut ElementIdAlloc,
) -> Result<(), DdlPlanError> {
    let args = finished_args(job, tidb_model::get_table_column_args)?;
    let args = args.read();
    if args.index_ids.is_empty() {
        return Ok(());
    }
    if args.partition_ids.is_empty() {
        return do_batch_delete_indice_range(wrapper, job.id, job.table_id, &args.index_ids, ea, "drop column: table ID");
    }
    for pid in &args.partition_ids {
        do_batch_delete_indice_range(wrapper, job.id, *pid, &args.index_ids, ea, "drop column: partition table ID")?;
    }
    Ok(())
}

/// Go `insertModifyColumnDelRange`.
pub(crate) fn insert_modify_column_del_range(
    wrapper: &mut dyn DelRangeExecWrapper,
    job: &mut Job,
    ea: &mut ElementIdAlloc,
) -> Result<(), DdlPlanError> {
    let args = finished_args(job, tidb_model::get_finished_modify_column_args)?;
    let args = args.read();
    if args.index_ids.is_empty() {
        return Ok(());
    }
    if args.partition_ids.is_empty() {
        return do_batch_delete_indice_range(wrapper, job.id, job.table_id, &args.index_ids, ea, "modify column: table ID");
    }
    for pid in &args.partition_ids {
        do_batch_delete_indice_range(wrapper, job.id, *pid, &args.index_ids, ea, "modify column: partition table ID")?;
    }
    Ok(())
}

/// Go `doBatchDeleteIndiceRange`: one statement for the indexes' ranges.
fn do_batch_delete_indice_range(
    wrapper: &mut dyn DelRangeExecWrapper,
    job_id: i64,
    table_id: i64,
    index_ids: &[i64],
    alloc: &mut ElementIdAlloc,
    comment: &str,
) -> Result<(), DdlPlanError> {
    ddl_logger().info(
        "insert into delete-range indices",
        &[
            Field::new("jobID", Value::I64(job_id)),
            Field::new("tableID", Value::I64(table_id)),
            Field::new("indexIDs", Value::Array(index_ids.iter().map(|id| Value::I64(*id)).collect())),
            Field::string("comment", comment),
        ],
    );
    let mut sql = String::from(INSERT_DELETE_RANGE_SQL_PREFIX);
    wrapper.prepare_params_list(index_ids.len() * 5);
    let Some(table_id) = wrapper.rewrite_table_id(table_id) else {
        return Ok(());
    };
    for (i, index_id) in index_ids.iter().enumerate() {
        let start_key = tidb_tablecodec::table_key::encode_table_index_prefix(table_id, *index_id);
        let end_key = tidb_tablecodec::table_key::encode_table_index_prefix(table_id, index_id + 1);
        sql.push_str(INSERT_DELETE_RANGE_SQL_VALUE);
        if i != index_ids.len() - 1 {
            sql.push(',');
        }
        let elem_id = alloc.alloc_for_index_id(table_id, *index_id);
        wrapper.append_params_list(
            job_id,
            elem_id,
            tidb_goruntime::go_hex::encode_to_string(&start_key),
            tidb_goruntime::go_hex::encode_to_string(&end_key),
        );
    }
    wrapper.consume_delete_range(&sql)
}

/// Go `doBatchDeleteTablesRange`: one statement for the tables' ranges.
fn do_batch_delete_tables_range(
    wrapper: &mut dyn DelRangeExecWrapper,
    job_id: i64,
    table_ids: &[i64],
    alloc: &mut ElementIdAlloc,
    comment: &str,
) -> Result<(), DdlPlanError> {
    ddl_logger().info(
        "insert into delete-range table",
        &[
            Field::new("jobID", Value::I64(job_id)),
            Field::new("tableIDs", Value::Array(table_ids.iter().map(|id| Value::I64(*id)).collect())),
            Field::string("comment", comment),
        ],
    );
    let mut sql = String::from(INSERT_DELETE_RANGE_SQL_PREFIX);
    wrapper.prepare_params_list(table_ids.len() * 5);
    let mut row_count = 0;
    for table_id in table_ids {
        let Some(table_id) = wrapper.rewrite_table_id(*table_id) else {
            continue;
        };
        let start_key = tidb_tablecodec::table_key::encode_table_prefix(table_id);
        let end_key = tidb_tablecodec::table_key::encode_table_prefix(table_id + 1);
        if row_count > 0 {
            sql.push(',');
        }
        sql.push_str(INSERT_DELETE_RANGE_SQL_VALUE);
        let elem_id = alloc.alloc_for_physical_id(table_id);
        wrapper.append_params_list(
            job_id,
            elem_id,
            tidb_goruntime::go_hex::encode_to_string(&start_key),
            tidb_goruntime::go_hex::encode_to_string(&end_key),
        );
        row_count += 1;
    }
    if row_count == 0 {
        return Ok(());
    }
    wrapper.consume_delete_range(&sql)
}

/// Go `DelRangeExecWrapper`: consumes the delete ranges with the provided
/// table ID(s) and index ID(s).
pub trait DelRangeExecWrapper {
    /// Go `UpdateTSOForJob`: a new timestamp for the next job.
    ///
    /// # Errors
    ///
    /// The store's failure to hand out a timestamp.
    fn update_tso_for_job(&mut self) -> Result<(), DdlPlanError>;

    /// Go `kv.WithInternalSourceType(ctx, source)` of the ctx the job's
    /// `ConsumeDeleteRange` calls get.
    fn set_internal_source_type(&mut self, _source: String) {}

    /// Go `PrepareParamsList`.
    fn prepare_params_list(&mut self, size: usize);

    /// Go `RewriteTableID`: `None` skips the table.
    fn rewrite_table_id(&self, table_id: i64) -> Option<i64>;

    /// Go `AppendParamsList`: one row's values, its keys hex-encoded.
    fn append_params_list(&mut self, job_id: i64, elem_id: i64, start_key: String, end_key: String);

    /// Go `ConsumeDeleteRange`: the batch's statement over the listed
    /// values.
    ///
    /// # Errors
    ///
    /// The statement's error.
    fn consume_delete_range(&mut self, sql: &str) -> Result<(), DdlPlanError>;
}

/// Go `sessionDelRangeExecWrapper`: the statements run on a session of the
/// worker's pool, each in its own transaction, stamped with the store's
/// current timestamp.
pub struct SessionDelRangeExecWrapper<'a> {
    sess_pool: &'a dyn tidb_ddl_build::session_pool::DdlSessionPool,
    sctx: tidb_ddl_session::DdlSession,
    ts: u64,
    /// The internal source type of the current job's statements.
    source: String,
    params_list: Vec<(i64, i64, String, String, u64)>,
}

impl<'a> SessionDelRangeExecWrapper<'a> {
    /// Go `newDelRangeExecWrapper` of the pool's next session, which may
    /// write to a store whose disk is almost full.
    ///
    /// # Errors
    ///
    /// The session's failure to open.
    pub fn new(sess_pool: &'a dyn tidb_ddl_build::session_pool::DdlSessionPool) -> Result<Self, DdlPlanError> {
        Ok(Self {
            sess_pool,
            sctx: sess_pool.open_sql_session().map_err(DdlPlanError::from_mysql_error)?,
            ts: 0,
            source: String::new(),
            params_list: Vec::new(),
        })
    }
}

impl DelRangeExecWrapper for SessionDelRangeExecWrapper<'_> {
    fn update_tso_for_job(&mut self) -> Result<(), DdlPlanError> {
        // Go `getNowTSO`.
        self.ts = self
            .sess_pool
            .current_version()
            .map_err(DdlPlanError::from_mysql_error)?;
        Ok(())
    }

    fn set_internal_source_type(&mut self, source: String) {
        self.source = source;
    }

    fn prepare_params_list(&mut self, size: usize) {
        self.params_list = Vec::with_capacity(size / 5);
    }

    fn rewrite_table_id(&self, table_id: i64) -> Option<i64> {
        Some(table_id)
    }

    fn append_params_list(
        &mut self,
        job_id: i64,
        elem_id: i64,
        start_key: String,
        end_key: String,
    ) {
        self.params_list
            .push((job_id, elem_id, start_key, end_key, self.ts));
    }

    fn consume_delete_range(&mut self, sql: &str) -> Result<(), DdlPlanError> {
        use tidb_sqlescape::SqlArg;
        let params_list = std::mem::take(&mut self.params_list);
        let args: Vec<SqlArg<'_>> = params_list
            .iter()
            .flat_map(|(job_id, elem_id, start_key, end_key, ts)| {
                [
                    SqlArg::Signed(*job_id),
                    SqlArg::Signed(*elem_id),
                    SqlArg::from(start_key.as_str()),
                    SqlArg::from(end_key.as_str()),
                    SqlArg::Unsigned(*ts),
                ]
            })
            .collect();
        let ctx = tikv_client::util::with_internal_source_type(
            &tikv_client::trace::TraceContext::new(),
            &self.source,
        );
        self.sctx
            .session()
            .get_sql_executor()
            .execute_internal(&ctx, sql, &args)
            .map_err(|error| tidb_terror::MysqlError::of_cause(&*error))
            .map_err(DdlPlanError::from_mysql_error)?;
        Ok(())
    }
}

/// Go `pkg/ddl/util`'s `deleteRangesTable`.
const DELETE_RANGES_TABLE: &str = "gc_delete_range";
/// Go `doneDeleteRangesTable`.
const DONE_DELETE_RANGES_TABLE: &str = "gc_delete_range_done";
/// Go `loadDeleteRangeSQL`.
const LOAD_DELETE_RANGE_SQL: &str =
    "SELECT HIGH_PRIORITY job_id, element_id, start_key, end_key FROM mysql.%n WHERE ts < %?";
/// Go `recordDoneDeletedRangeSQL`.
const RECORD_DONE_DELETED_RANGE_SQL: &str = "INSERT IGNORE INTO mysql.gc_delete_range_done SELECT * FROM mysql.gc_delete_range WHERE job_id = %? AND element_id = %?";
/// Go `completeDeleteRangeSQL`.
const COMPLETE_DELETE_RANGE_SQL: &str =
    "DELETE FROM mysql.gc_delete_range WHERE job_id = %? AND element_id = %?";
/// Go `updateDeleteRangeSQL`.
const UPDATE_DELETE_RANGE_SQL: &str = "UPDATE mysql.gc_delete_range SET start_key = %? WHERE job_id = %? AND element_id = %? AND start_key = %?";
/// Go `deleteDoneRecordSQL`.
const DELETE_DONE_RECORD_SQL: &str =
    "DELETE FROM mysql.gc_delete_range_done WHERE job_id = %? AND element_id = %?";

/// Go `kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)`,
/// the context `pkg/ddl/util`'s statements run under.
fn internal_ddl_context() -> impl tidb_sqlexec::ExecutionContext {
    tikv_client::util::with_internal_source_type(
        &tikv_client::trace::TraceContext::new(),
        tidb_kv::INTERNAL_TXN_DDL,
    )
}

/// Go `sctx.GetSQLExecutor().ExecuteInternal(ctx, sql, args...)`, its record
/// set drained.
fn execute_internal(
    ctx: &dyn tidb_sqlexec::ExecutionContext,
    sctx: &dyn tidb_sqlexec::SqlExecutor,
    sql: &str,
    args: &[tidb_sqlescape::SqlArg<'_>],
) -> Result<Vec<Vec<Datum>>, tidb_terror::MysqlError> {
    tidb_sqlexec::exec_sql(ctx, sctx, sql, args)
        .map_err(|error| tidb_terror::MysqlError::of_cause(&*error))
}

/// Go `util.LoadDeleteRanges` loads delete range tasks from gc_delete_range
/// table.
///
/// # Errors
///
/// The statement's error, or a key that is not hex.
pub fn load_delete_ranges(
    ctx: &dyn tidb_sqlexec::ExecutionContext,
    sctx: &dyn tidb_sqlexec::SqlExecutor,
    safe_point: u64,
) -> Result<Vec<DelRangeTask>, tidb_terror::MysqlError> {
    load_delete_ranges_from_table(ctx, sctx, DELETE_RANGES_TABLE, safe_point)
}

/// Go `util.LoadDoneDeleteRanges` loads deleted ranges from
/// gc_delete_range_done table.
///
/// # Errors
///
/// The statement's error, or a key that is not hex.
pub fn load_done_delete_ranges(
    ctx: &dyn tidb_sqlexec::ExecutionContext,
    sctx: &dyn tidb_sqlexec::SqlExecutor,
    safe_point: u64,
) -> Result<Vec<DelRangeTask>, tidb_terror::MysqlError> {
    load_delete_ranges_from_table(ctx, sctx, DONE_DELETE_RANGES_TABLE, safe_point)
}

/// Go `loadDeleteRangesFromTable`.
fn load_delete_ranges_from_table(
    ctx: &dyn tidb_sqlexec::ExecutionContext,
    sctx: &dyn tidb_sqlexec::SqlExecutor,
    table: &str,
    safe_point: u64,
) -> Result<Vec<DelRangeTask>, tidb_terror::MysqlError> {
    use tidb_sqlescape::SqlArg;
    let rows = execute_internal(
        ctx,
        sctx,
        LOAD_DELETE_RANGE_SQL,
        &[SqlArg::from(table), SqlArg::Unsigned(safe_point)],
    )?;
    let key = |datum: &Datum| {
        tidb_goruntime::go_hex::decode_string(datum.go_bytes()).map_err(tidb_terror::MysqlError::unknown)
    };
    rows.iter()
        .map(|row| {
            Ok(DelRangeTask {
                job_id: row[0].get_int64(),
                element_id: row[1].get_int64(),
                start_key: key(&row[2])?,
                end_key: key(&row[3])?,
            })
        })
        .collect()
}

/// Go `util.CompleteDeleteRange` moves a record from gc_delete_range table
/// to gc_delete_range_done table.
///
/// # Errors
///
/// A statement's error.
pub fn complete_delete_range(
    sctx: &dyn tidb_sqlexec::SqlExecutor,
    dr: &DelRangeTask,
    need_to_record_done: bool,
) -> Result<(), tidb_terror::MysqlError> {
    use tidb_sqlescape::SqlArg;
    let ctx = internal_ddl_context();
    execute_internal(&ctx, sctx, "BEGIN", &[])?;
    if need_to_record_done {
        execute_internal(
            &ctx,
            sctx,
            RECORD_DONE_DELETED_RANGE_SQL,
            &[SqlArg::Signed(dr.job_id), SqlArg::Signed(dr.element_id)],
        )?;
    }
    remove_from_gc_delete_range(sctx, dr.job_id, dr.element_id)?;
    execute_internal(&ctx, sctx, "COMMIT", &[])?;
    Ok(())
}

/// Go `util.RemoveFromGCDeleteRange` is exported for ddl pkg to use.
///
/// # Errors
///
/// The statement's error.
pub fn remove_from_gc_delete_range(
    sctx: &dyn tidb_sqlexec::SqlExecutor,
    job_id: i64,
    element_id: i64,
) -> Result<(), tidb_terror::MysqlError> {
    use tidb_sqlescape::SqlArg;
    execute_internal(
        &internal_ddl_context(),
        sctx,
        COMPLETE_DELETE_RANGE_SQL,
        &[SqlArg::Signed(job_id), SqlArg::Signed(element_id)],
    )?;
    Ok(())
}

/// Go `util.DeleteDoneRecord` removes a record from gc_delete_range_done
/// table.
///
/// # Errors
///
/// The statement's error.
pub fn delete_done_record(
    sctx: &dyn tidb_sqlexec::SqlExecutor,
    dr: &DelRangeTask,
) -> Result<(), tidb_terror::MysqlError> {
    use tidb_sqlescape::SqlArg;
    execute_internal(
        &internal_ddl_context(),
        sctx,
        DELETE_DONE_RECORD_SQL,
        &[SqlArg::Signed(dr.job_id), SqlArg::Signed(dr.element_id)],
    )?;
    Ok(())
}

/// Go `util.UpdateDeleteRange` is only for emulator.
///
/// # Errors
///
/// The statement's error.
pub fn update_delete_range(
    sctx: &dyn tidb_sqlexec::SqlExecutor,
    dr: &DelRangeTask,
    new_start_key: &[u8],
    old_start_key: &[u8],
) -> Result<(), tidb_terror::MysqlError> {
    use tidb_sqlescape::SqlArg;
    let new_start_key_hex = tidb_goruntime::go_hex::encode_to_string(new_start_key);
    let old_start_key_hex = tidb_goruntime::go_hex::encode_to_string(old_start_key);
    execute_internal(
        &internal_ddl_context(),
        sctx,
        UPDATE_DELETE_RANGE_SQL,
        &[
            SqlArg::from(new_start_key_hex.as_str()),
            SqlArg::Signed(dr.job_id),
            SqlArg::Signed(dr.element_id),
            SqlArg::from(old_start_key_hex.as_str()),
        ],
    )?;
    Ok(())
}

/// Go `delRange.addDelRangeJob`: the job's ranges inserted by Go's
/// statements on a session of the worker's pool, each statement in its own
/// transaction -- not the finishing step's.
///
/// # Errors
///
/// The store's failure to hand out a timestamp, or a statement's error.
pub fn add_del_range_job(
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    job: &mut Job,
) -> Result<(), DdlPlanError> {
    let mut wrapper = SessionDelRangeExecWrapper::new(sess_pool)?;
    let fields = [Field::new("jobID", Value::I64(job.id)), Field::string("jobType", job.type_.to_string())];
    if let Err(error) = add_del_range_job_internal(&mut wrapper, job) {
        ddl_logger().with_fields(&fields).error("add job into delete-range table failed", &[zap_error(&error)]);
        return Err(error);
    }
    ddl_logger().info("add job into delete-range table", &fields);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sanity_check::{expected_delete_range_cnt, DelRangeCntCtx};
    use tidb_model::{JobVersion, MultiSchemaInfo, SubJob, TruncateTableArgs};

    type Range = (i64, i64, String, String);

    /// Go `delRangeExecWrapperForTest`.
    #[derive(Default)]
    struct DelRangeExecWrapperForTest {
        rewrite: HashMap<i64, i64>,
        sql: String,
        params: Vec<Range>,
        batches: Vec<Vec<Range>>,
        sources: Vec<String>,
    }

    impl DelRangeExecWrapperForTest {
        fn keeping(ids: impl IntoIterator<Item = i64>) -> Self {
            Self { rewrite: ids.into_iter().map(|id| (id, id)).collect(), ..Default::default() }
        }
    }

    impl DelRangeExecWrapper for DelRangeExecWrapperForTest {
        fn update_tso_for_job(&mut self) -> Result<(), DdlPlanError> {
            Ok(())
        }

        fn set_internal_source_type(&mut self, source: String) {
            self.sources.push(source);
        }

        fn prepare_params_list(&mut self, _: usize) {
            self.params.clear();
        }

        fn rewrite_table_id(&self, table_id: i64) -> Option<i64> {
            self.rewrite.get(&table_id).copied()
        }

        fn append_params_list(&mut self, job_id: i64, elem_id: i64, start_key: String, end_key: String) {
            self.params.push((job_id, elem_id, start_key, end_key));
        }

        fn consume_delete_range(&mut self, sql: &str) -> Result<(), DdlPlanError> {
            self.sql = sql.to_owned();
            self.batches.push(self.params.clone());
            Ok(())
        }
    }

    /// Go `TestDoBatchDeleteTablesRangeSkipsRewrittenIDs`.
    #[test]
    fn test_do_batch_delete_tables_range_skips_rewritten_ids() {
        for (rewrite, expected_rows) in
            [(&[][..], 0), (&[(1, 11)][..], 1), (&[(2, 22)][..], 1), (&[(1, 11), (2, 22)][..], 2)]
        {
            let mut wrapper =
                DelRangeExecWrapperForTest { rewrite: rewrite.iter().copied().collect(), ..Default::default() };
            do_batch_delete_tables_range(&mut wrapper, 100, &[1, 2], &mut ElementIdAlloc::default(), "test").unwrap();
            assert_eq!(wrapper.batches.len(), usize::from(expected_rows > 0), "{rewrite:?}");
            assert_eq!(wrapper.params.len(), expected_rows, "{rewrite:?}");
            let two = format!("{INSERT_DELETE_RANGE_SQL_VALUE},{INSERT_DELETE_RANGE_SQL_VALUE}");
            assert_eq!(wrapper.sql.contains(&two), expected_rows == 2, "{rewrite:?}");
            assert!(!wrapper.sql.ends_with(','), "{rewrite:?}");
        }
    }

    fn table_range(job_id: i64, elem_id: i64, table_id: i64) -> Range {
        let key = |id| tidb_goruntime::go_hex::encode_to_string(&tidb_tablecodec::table_key::encode_table_prefix(id));
        (job_id, elem_id, key(table_id), key(table_id + 1))
    }

    fn job(id: i64, version: JobVersion, type_: ActionType, state: JobState) -> Job {
        let mut job = Job::default();
        (job.id, job.version, job.type_, job.state) = (id, version, type_, state);
        job
    }

    fn with_raw_args(mut job: Job, raw: &str) -> Job {
        job.raw_args = Some(serde_json::from_str(raw).unwrap());
        job
    }

    fn expected_cnt(job: &mut Job) -> Result<usize, DdlPlanError> {
        expected_delete_range_cnt(&mut DelRangeCntCtx::default(), job)
    }

    /// Go `TestActionSpecDeleteRangeDispatch`.
    #[test]
    fn test_action_spec_delete_range_dispatch() {
        for version in [JobVersion::V1, JobVersion::V2] {
            // A table's TRUNCATE leaves its partitions' ranges, then the
            // logical table's; TRUNCATE PARTITION only the partitions'.
            for (id, type_, batches) in [
                (
                    101,
                    ActionType::ACTION_TRUNCATE_TABLE,
                    vec![vec![table_range(101, 1, 21), table_range(101, 2, 22)], vec![table_range(101, 3, 20)]],
                ),
                (
                    102,
                    ActionType::ACTION_TRUNCATE_TABLE_PARTITION,
                    vec![vec![table_range(102, 1, 21), table_range(102, 2, 22)]],
                ),
            ] {
                let mut truncate = job(id, version, type_, JobState::DONE);
                truncate.table_id = 20;
                truncate.fill_finished_args(Some(GoShared::new(TruncateTableArgs {
                    old_partition_ids: tidb_model::GoField::new(vec![21, 22].into()),
                    ..Default::default()
                })));
                let mut decoded = Job::default();
                decoded.decode(&truncate.encode(true).unwrap()).unwrap();
                assert_eq!(expected_cnt(&mut decoded).unwrap(), batches.concat().len());
                let mut wrapper = DelRangeExecWrapperForTest::keeping(20..23);
                add_del_range_job_internal(&mut wrapper, &mut decoded).unwrap();
                assert_eq!(wrapper.batches, batches);
            }
        }

        // A cancelled cutover's replacement log 31, not the live view 30.
        let cutover = |id, state, raw| {
            with_raw_args(job(id, JobVersion::V2, ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER, state), raw)
        };
        let mut cancelled = cutover(103, JobState::CANCELLED, r#"{"old_mview_id":30,"new_mlog_id":31}"#);
        assert_eq!(expected_cnt(&mut cancelled).unwrap(), 1);
        let mut wrapper = DelRangeExecWrapperForTest::keeping([30, 31]);
        add_del_range_job_internal(&mut wrapper, &mut cancelled).unwrap();
        assert_eq!(wrapper.batches, [[table_range(103, 1, 31)]]);

        // Malformed arguments fail instead of silently dropping cleanup.
        let mut malformed = vec![
            cutover(105, JobState::SYNCED, "null"),
            cutover(106, JobState::CANCELLED, "null"),
            cutover(107, JobState::CANCELLED, r#"{"new_mlog_id":"bad"}"#),
        ];
        for raw in ["null", r#"{"index_args":[]}"#, r#"{"index_args":[null]}"#] {
            for type_ in [ActionType::ACTION_DROP_INDEX, ActionType::ACTION_DROP_PRIMARY_KEY] {
                malformed.push(with_raw_args(job(104, JobVersion::V2, type_, JobState::SYNCED), raw));
            }
        }
        for mut job in malformed {
            assert!(expected_cnt(&mut job).is_err(), "job {}", job.id);
            let mut wrapper = DelRangeExecWrapperForTest::keeping([10]);
            assert!(add_del_range_job_internal(&mut wrapper, &mut job).is_err(), "job {}", job.id);
            assert!(wrapper.batches.is_empty(), "job {}", job.id);
        }

        // A multi-schema change skips a missing sub-job and one that dropped
        // nothing, both when it writes and when it counts.
        let sub_job = |type_, raw| {
            let mut sub_job = SubJob::default();
            sub_job.type_ = type_;
            sub_job.state = JobState::DONE;
            sub_job.raw_args = Some(serde_json::from_str(raw).unwrap());
            sub_job
        };
        let mut nothing_dropped = sub_job(ActionType::ACTION_DROP_INDEX, r#"{"index_args":[{"index_id":13}]}"#);
        nothing_dropped.warning =
            Some(GoShared::new(tidb_dbterror::ERR_CANT_DROP_FIELD_OR_KEY.gen_with_stack("mock")));
        let drop_column = sub_job(ActionType::ACTION_DROP_COLUMN, r#"{"index_ids":[11,12]}"#);
        let mut multi = job(108, JobVersion::V2, ActionType::ACTION_MULTI_SCHEMA_CHANGE, JobState::DONE);
        multi.table_id = 10;
        multi.multi_schema_info = Some(GoShared::new(MultiSchemaInfo {
            sub_jobs: tidb_model::GoSharedPointerSlice::from_nullable(vec![
                None,
                Some(nothing_dropped),
                Some(drop_column),
            ]),
            ..Default::default()
        }));
        assert_eq!(expected_cnt(&mut multi).unwrap(), 2);
        let mut wrapper = DelRangeExecWrapperForTest::keeping([10]);
        add_del_range_job_internal(&mut wrapper, &mut multi).unwrap();
        assert_eq!(wrapper.batches.iter().map(Vec::len).collect::<Vec<_>>(), [2]);
        assert_eq!(wrapper.sources, [tidb_kv::INTERNAL_TXN_DDL]);

        // An action without cleanup leaves nothing.
        let mut create = job(109, JobVersion::V1, ActionType::ACTION_CREATE_TABLE, JobState::DONE);
        create.table_id = 40;
        let mut wrapper = DelRangeExecWrapperForTest::keeping([40]);
        add_del_range_job_internal(&mut wrapper, &mut create).unwrap();
        assert!(wrapper.batches.is_empty());
    }
}
