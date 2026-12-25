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

//! Go `TableReaderExecutor` (`pkg/executor/table_reader.go`) for a reader on
//! the `kv.TiDB` store: a CLUSTER_* table's pushed plan goes, through
//! `distsql.SelectWithRuntimeStats`, to every TiDB the store's client lists,
//! and the reader's rows are the select result's.
//!
//! [`TableReaderExecutor`] is the same executor for a reader on the `kv.TiKV`
//! store (a list-based request) and on the `kv.TiFlash` store when it is not
//! an MPP gather (a tree-based request, sent as a batch coprocessor request,
//! `batchCop`, or region by region, `cop`).

use std::borrow::Cow;
use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_datatype::FieldType;
use tidb_distsql::select_response::SelectResponseIter;
use tidb_distsql::{
    ExecutorKind, ExecutorShape,
    RequestEnvelope,
};
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::schema::Schema;
use tidb_planner_core_operator_physicalop::physical_table_reader::ReadReqType;
use tidb_planner_core_operator_physicalop::{PhysicalPlan, PhysicalTableReader};
use tidb_proto::tipb;

use crate::cop_reader::TableReadDag;
use crate::pushdown_dag::{DagMemo, ReaderDag, ReaderShape};
use crate::range_group_merge::ReaderResult;

/// Go `GetDistSQLCtx`'s `PagingSizeBytes` (10292a4f869): "Capture the
/// latest global budget for this context; existing requests keep their
/// budget." It is sent only while resource control is on and the statement's
/// resource group allows it, and is captured once per statement.
pub(crate) fn paging_size_bytes(ctx: &crate::StmtContext) -> u64 {
    use std::sync::atomic::Ordering::SeqCst;
    ctx.paging_size_bytes_or_init(|| {
        let bytes = tidb_vardef::PAGING_SIZE_BYTES.load(SeqCst);
        if bytes > 0
            && (!tidb_vardef::ENABLE_RESOURCE_CONTROL.load(SeqCst)
                || !resource_group_allows_paging_size_bytes(ctx, ctx.resource_group_name()))
        {
            return 0;
        }
        u64::try_from(bytes).unwrap_or(0)
    })
}

/// Go `dom.ResourceGroupsController().GetResourceGroupRuntimeState(name)`'s
/// `HasLimitedBurst`, `None` when the controller has no usable state for the
/// group.
pub type ResourceGroupRuntimeState = std::sync::Arc<dyn Fn(&str) -> Option<bool> + Send + Sync>;

static RESOURCE_GROUP_RUNTIME_STATE: tidb_goruntime::sync::RwLock<Option<ResourceGroupRuntimeState>> =
    tidb_goruntime::sync::RwLock::new(None);

/// Installs (or, with `None`, removes) the running domain's resource-group
/// controller lookup, Go `dom.ResourceGroupsController()`.
pub fn bind_resource_group_runtime_state(state: Option<ResourceGroupRuntimeState>) {
    *RESOURCE_GROUP_RUNTIME_STATE
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = state;
}

/// Go `RUConsumptionReporter.ReportConsumption(resourceGroupName, consumption)`.
pub type RuConsumptionReporter =
    std::sync::Arc<dyn Fn(&str, &tidb_proto::resource_manager::Consumption) + Send + Sync>;

static RU_CONSUMPTION_REPORTER: tidb_goruntime::sync::RwLock<Option<RuConsumptionReporter>> =
    tidb_goruntime::sync::RwLock::new(None);

/// Installs (or, with `None`, removes) the running domain's resource-group
/// controller as Go `DistSQLContext.RUConsumptionReporter`.
pub fn bind_ru_consumption_reporter(reporter: Option<RuConsumptionReporter>) {
    *RU_CONSUMPTION_REPORTER.write().unwrap_or_else(std::sync::PoisonError::into_inner) = reporter;
}

/// Charges `consumption` to the resource group, when a controller runs.
pub(crate) fn report_ru_consumption(
    resource_group_name: &str,
    consumption: &tidb_proto::resource_manager::Consumption,
) {
    let reporter = RU_CONSUMPTION_REPORTER.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
    if let Some(reporter) = reporter {
        reporter(resource_group_name, consumption);
    }
}

/// Go `resourceGroupAllowsPagingSizeBytes(dom, resourceGroupName)`: the
/// domain controller's runtime state when it has the group, otherwise the
/// latest infoschema group's `GetBurstLimitAdjusted() >= 0`.
fn resource_group_allows_paging_size_bytes(ctx: &crate::StmtContext, resource_group_name: &str) -> bool {
    if resource_group_name.is_empty() {
        return false;
    }
    let runtime_state = RESOURCE_GROUP_RUNTIME_STATE
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    if let Some(has_limited_burst) = runtime_state.and_then(|state| state(resource_group_name)) {
        return has_limited_burst;
    }
    ctx.latest_info_schema()
        .and_then(|latest| latest.downcast::<tidb_infoschema::table_source::LatestIndexSchema>())
        .and_then(|latest| {
            latest
                .resource_group_burst_limits
                .get(&tidb_hack::go_to_lower(resource_group_name))
                .copied()
        })
        .is_some_and(|burst_limit| burst_limit >= 0)
}

#[cfg(test)]
mod paging_size_bytes_tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering::SeqCst;

    use tidb_sessionctx::StmtContextSessionState;

    /// Go `GetDistSQLCtx` (10292a4f869): a statement captures the global
    /// `tidb_paging_size_bytes` once, and sends it only while resource
    /// control is on and its resource group allows it.
    #[test]
    fn a_dist_sql_context_captures_the_gated_paging_byte_budget() {
        let previous = tidb_vardef::PAGING_SIZE_BYTES.swap(4_194_304, SeqCst);
        let previous_rc = tidb_vardef::ENABLE_RESOURCE_CONTROL.swap(true, SeqCst);
        let ctx = |allows: bool| {
            crate::StmtContext::for_query_with_session(
                tidb_variable::mem_quota::StatementMemory::default(),
                StmtContextSessionState {
                    scope: Arc::new(tidb_sessionctx::StmtSessionScope {
                        resource_group_name: if allows { "rg1".into() } else { "rg2".into() },
                        ..Default::default()
                    }),
                    ..StmtContextSessionState::default()
                },
            )
        };
        super::bind_resource_group_runtime_state(Some(Arc::new(|name: &str| match name {
            "rg1" => Some(true),
            "rg2" => Some(false),
            _ => None,
        })));
        let bytes = |ctx: &crate::StmtContext| crate::remote_scan::dist_sql_context(ctx).paging.size_bytes;
        let allowed = bytes(&ctx(true));
        let denied = bytes(&ctx(false));
        let captured = ctx(true);
        let first = bytes(&captured);
        tidb_vardef::PAGING_SIZE_BYTES.store(1_048_576, SeqCst);
        let second = bytes(&captured);
        // Without the controller's state, the latest infoschema group's
        // adjusted burst limit decides.
        let by_schema = |name: &str| {
            let latest = tidb_infoschema::table_source::LatestIndexSchema {
                schema_meta_version: 1,
                table_indexes: Default::default(),
                lazy: None,
                codec: Default::default(),
                resource_group_burst_limits: [("limited".to_owned(), 0), ("burstable".to_owned(), -1)].into(),
            };
            bytes(
                &crate::StmtContext::for_query_with_session(
                    tidb_variable::mem_quota::StatementMemory::default(),
                    StmtContextSessionState {
                        scope: Arc::new(tidb_sessionctx::StmtSessionScope { resource_group_name: name.into(), ..Default::default() }),
                        ..StmtContextSessionState::default()
                    },
                )
                .with_latest_info_schema(tidb_sessionctx::LatestInfoSchema::new(Arc::new(latest))),
            )
        };
        let schema_answers = [by_schema("LIMITED"), by_schema("burstable"), by_schema("missing"), by_schema("")];
        super::bind_resource_group_runtime_state(None);
        tidb_vardef::ENABLE_RESOURCE_CONTROL.store(false, SeqCst);
        let rc_off = bytes(&ctx(true));
        tidb_vardef::PAGING_SIZE_BYTES.store(previous, SeqCst);
        tidb_vardef::ENABLE_RESOURCE_CONTROL.store(previous_rc, SeqCst);
        assert_eq!((allowed, denied, first, second, rc_off), (4_194_304, 0, 4_194_304, 4_194_304, 0));
        assert_eq!(schema_answers, [1_048_576, 0, 0, 0]);
    }
}

/// The executor shapes `RequestBuilder.SetDAGRequest` reads off the DAG.
pub(crate) fn executor_shapes(dag: &tipb::DagRequest) -> RequestEnvelope {
    RequestEnvelope::new(
        dag.executors
            .iter()
            .map(|executor| {
                match executor.tp.and_then(|tp| tipb::ExecType::try_from(tp).ok()) {
                    Some(tipb::ExecType::TypeTableScan) => {
                        ExecutorShape::new(ExecutorKind::TableScan)
                    }
                    Some(tipb::ExecType::TypeLimit) => ExecutorShape::limit(
                        executor.limit.as_ref().and_then(|limit| limit.limit).unwrap_or(0),
                        None,
                    ),
                    _ => ExecutorShape::new(ExecutorKind::Other),
                }
            })
            .collect(),
    )
}

/// The `kv.TiDB` store's request facts of a [`TableReaderExecutor`].
struct TiDbStoreTarget {
    /// Go `buildTableReader`'s `dagReq.User`.
    user: Option<tipb::UserIdentity>,
    /// Go `getDDLOwner`, for a table `GetClusterTableCopDestination` sends to
    /// the DDL owner.
    ddl_owner_server_id: Option<Arc<dyn Fn() -> Result<u64, String> + Send + Sync>>,
}

/// What a reader on the `kv.TiDB` store sends through: Go `dctx.Client`
/// (copr's `CopClient`, whose `Send` builds `buildTiDBMemCopTasks`' tasks)
/// and the login user `buildTableReader` puts on the DAG for the TiDBs'
/// privilege checks.
pub struct TiDbStoreReader {
    /// Go `dctx.Client`.
    pub client: Arc<dyn tidb_kv::Client>,
    /// Go `SessionVars.User`'s `Username` / `Hostname`.
    pub user: Option<tipb::UserIdentity>,
    /// Go `tableReaderExecutorContext.getDDLOwner`'s server ID
    /// (`OwnerManager.GetOwnerID`, then `infosync.GetServerInfoByID`), for a
    /// table read on the DDL owner; `None` in a context without DDL.
    pub ddl_owner_server_id: Option<Arc<dyn Fn() -> Result<u64, String> + Send + Sync>>,
}

/// Go `kvRangeBuilderFromRangeAndPartition`'s `TableHandleRangesToKVRanges`
/// for one physical table.
fn table_handle_ranges_to_kv_ranges(
    time_zone: &tidb_datatype::SessionTimeZone,
    tid: i64,
    is_common_handle: bool,
    ranges: &[tidb_ranger::types::Range],
) -> Result<Vec<tidb_kv::KeyRange>, ExecError> {
    let ranges = if is_common_handle {
        tidb_distsql::common_handle_ranges_to_kv_ranges(Some(time_zone), tid, ranges)
    } else {
        tidb_distsql::table_ranges_to_kv_ranges(tid, ranges)
    };
    ranges.map_err(|error| ExecError::Internal(format!("{error:?}").into()))
}

/// Go `TableReaderExecutor` over the `kv.TiKV` store, or over the
/// `kv.TiFlash` store for a reader that is not an MPP gather.
pub struct TableReaderExecutor {
    meta: ExecutorMeta,
    ctx: crate::StmtContext,
    /// Go `storeType`.
    store_type: tidb_kv::store_type::StoreType,
    /// Go `netDataSize` (`v.GetNetDataSize()`), the closest-replica
    /// adjuster's estimate.
    net_data_size: f64,
    /// Go `dctx.Client`.
    client: Arc<dyn tidb_kv::Client>,
    /// The `kv.TiDB` store's half of Go `buildKVReq` and `buildTableReader`:
    /// the login user on the DAG and, for a table on the DDL owner, that
    /// server (`SetTiDBServerID`).
    tidb_store: Option<TiDbStoreTarget>,
    /// Go `tablePlan`.
    table_plan: PhysicalPlan,
    /// Go `getPhysicalPlanIDs(e.plans)`.
    plan_ids: Arc<[isize]>,
    /// Go `table.GetPhysicalID()`.
    physical_table_id: i64,
    is_common_handle: bool,
    /// Go `ranges`: the plan's own, not a copy.
    ranges: tidb_ranger::types::SharedRanges,
    /// Go `corColInAccess`: the ranges rebuilt over the outer row
    /// (`ts.ResolveCorrelatedColumns`).
    range_rebuild: Option<crate::access_path::RangeRebuilder>,
    /// Go `kvRangeBuilder` (`kvRangeBuilderFromRangeAndPartition`): the
    /// pruned partitions' physical IDs, ascending.
    partitions: Option<Vec<i64>>,
    keep_order: bool,
    desc: bool,
    /// Go `batchCop`.
    batch_cop: bool,
    /// Go `isFTS`.
    is_fts: bool,
    /// Go `startTS`.
    start_ts: u64,
    /// Go `SetFromInfoSchema`'s schema version.
    schema_version: i64,
    /// Go `columns`.
    columns: Arc<[tidb_model::GoShared<tidb_model::ColumnInfo>]>,
    /// Go `virtualColumnIndex` / `virtualColumnRetFieldTypes`.
    virtual_column_index: Vec<usize>,
    virtual_column_ret_field_types: Vec<FieldType>,
    /// Go `groupByColIdxs`: the columns whose values group `ranges` into
    /// `groupedRanges`, one request a group merged by `by_items`.
    group_by_col_idxs: Vec<usize>,
    /// Go `groupedRanges`: `buildTableReader`'s `ts.GroupedRanges`.
    grouped_ranges: Vec<Vec<tidb_ranger::types::Range>>,
    /// Go `byItems`.
    by_items: Vec<tidb_expression_aggregation::ByItems>,
    /// Go `resultHandler`: the select results, read one after another
    /// (`tableResultHandler` over `NewSerialSelectResults`).
    results: Vec<ReaderResult>,
    /// The result being read.
    cur: usize,
    /// Go `kvRanges`.
    kv_ranges: Option<Arc<tidb_kv::PartitionedKeyRanges>>,
    /// Go `paging` (the session's `EnablePaging`; never for a reader built
    /// from handles).
    paging: bool,
    /// Go `memTracker`, made on `Open`; a reader its caller built and never
    /// opens has none.
    mem_tracker: Option<Arc<tidb_memory::Tracker>>,
    /// Go `dagPB.Size()` of the reader's request.
    dag_size: usize,
    /// What the plan alone decides, kept with a cached plan.
    plan_memo: Arc<ReaderPlanMemo>,
    /// Go `dummy`: not a real reader, only the KV ranges a union scan reads
    /// the cached or temporary table's rows over (`setDummy`).
    dummy: bool,
}

impl TableReaderExecutor {
    /// Go `adaptiveLimitSingleReadEligible`'s `*TableReaderExecutor` arm.
    pub(crate) fn adaptive_limit_single_read_eligible(&self) -> bool {
        if !self.keep_order
            || self.dummy
            || self.store_type != tidb_kv::store_type::StoreType::TiKv
            || self.batch_cop
            || self.partitions.is_some()
            || !self.grouped_ranges.is_empty()
            || !self.group_by_col_idxs.is_empty()
            || !self.by_items.is_empty()
        {
            return false;
        }
        let Some(table) = scanned_table(&self.table_plan) else {
            return false;
        };
        if !crate::index_reader::adaptive_limit_single_read_table(Some(&table)) {
            return false;
        }
        let meta = table.read();
        if !meta.pk_is_handle {
            return true;
        }
        // A keep-order scan of unsigned integer handles can open two results.
        meta.get_pk_col_info().is_some_and(|pk| !pk.read().field_type.is_unsigned())
    }
}

/// Go `e.table`: the table the reader's table scan reads.
fn scanned_table(plan: &PhysicalPlan) -> Option<tidb_model::GoShared<tidb_model::TableInfo>> {
    match plan {
        PhysicalPlan::TableScan(scan) => scan.table.clone(),
        _ => plan.children().iter().find_map(scanned_table),
    }
}

/// What Go's `IndexLookUpExecutor.buildTableReader` puts in the
/// `TableReaderExecutor` a table task reads its handles through.
pub(crate) struct TableReaderForHandles<'a> {
    /// The reader's shape: the lookup's schema under its table plans' root.
    pub meta: ExecutorMeta,
    pub ctx: &'a crate::StmtContext,
    pub client: Arc<dyn tidb_kv::Client>,
    /// Go `tblPlans`' root.
    pub table_plan: &'a PhysicalPlan,
    /// Go `getPhysicalPlanIDs(e.tblPlans)`.
    pub plan_ids: Arc<[isize]>,
    /// Go `tableRequest`.
    pub dag: &'a crate::cop_reader::PreparedTableReadDag,
    /// Go `getPhysicalTableID(table)`.
    pub physical_table_id: i64,
    pub is_common_handle: bool,
    pub columns: Arc<[tidb_model::GoShared<tidb_model::ColumnInfo>]>,
    pub start_ts: u64,
    /// Go `avgRowSize * len(task.handles)`.
    pub net_data_size: f64,
}

impl TableReaderExecutor {
    /// Go `dataReaderBuilder.buildTableReaderFromHandles(ctx, e, handles,
    /// true)`: the handles sorted, their ranges and row-count hints the
    /// request (`SetTableHandles`), which `buildTableReaderBase` sends at
    /// once -- the reader is never opened.
    ///
    /// # Errors
    /// The request could not be sent.
    pub(crate) fn build_table_reader_from_handles(
        e: TableReaderForHandles<'_>,
        handles: &mut [tidb_kv::Handle],
    ) -> Result<Self, ExecError> {
        handles.sort_by(|a, b| a.compare(b).unwrap_or(std::cmp::Ordering::Equal));
        let (kv_ranges, hints) = tidb_distsql::table_handles_to_kv_ranges(e.physical_table_id, handles);
        let (virtual_column_index, virtual_column_ret_field_types) =
            crate::mpp_gather::build_virtual_column_info(e.meta.schema(), &e.columns);
        let mut reader = Self {
            ctx: e.ctx.clone(),
            store_type: tidb_kv::store_type::StoreType::TiKv,
            net_data_size: e.net_data_size,
            client: e.client,
            tidb_store: None,
            table_plan: e.table_plan.clone(),
            plan_ids: e.plan_ids,
            physical_table_id: e.physical_table_id,
            is_common_handle: e.is_common_handle,
            ranges: Vec::new().into(),
            range_rebuild: None,
            partitions: None,
            keep_order: false,
            desc: false,
            batch_cop: false,
            is_fts: false,
            start_ts: e.start_ts,
            schema_version: 0,
            columns: e.columns,
            virtual_column_index,
            virtual_column_ret_field_types,
            group_by_col_idxs: Vec::new(),
            grouped_ranges: Vec::new(),
            by_items: Vec::new(),
            results: Vec::new(),
            cur: 0,
            kv_ranges: None,
            paging: false,
            mem_tracker: None,
            dag_size: e.dag.len(),
            plan_memo: Arc::default(),
            dummy: false,
            meta: e.meta,
        };
        let statement = crate::remote_scan::pushdown_statement_context(&reader.ctx);
        let result = reader.select_result(
            &statement,
            KvReq { dag: TableReadDag::Prepared(e.dag), key_ranges: kv_ranges, key_range_hints: hints, partition_id_and_ranges: Vec::new() },
            true,
        )?;
        reader.results.push(ReaderResult::One(result));
        Ok(reader)
    }

    /// Go `TableReaderExecutor.memUsage()`: the executor, its `ranges`, its
    /// `kvRanges` (each key allocated exactly) and `dagPB.Size()`.
    pub(crate) fn mem_usage(&self) -> i64 {
        // Go `unsafe.Sizeof(TableReaderExecutor{})`, `size.SizeOfPointer`
        // and `unsafe.Sizeof(kv.KeyRange{})`.
        const SIZEOF_TABLE_READER_EXECUTOR: usize = 768;
        const SIZEOF_POINTER: usize = 8;
        const SIZEOF_KEY_RANGE: usize = 48;
        let ranges = self.ranges.len() * SIZEOF_POINTER
            + self.ranges.iter().map(|range| range.mem_usage() as usize).sum::<usize>();
        let kv_ranges = self.kv_ranges();
        let key_bytes: usize = kv_ranges.iter().map(|range| range.start_key.len() + range.end_key.len()).sum();
        let kv_ranges_cap = if kv_ranges.is_empty() {
            0
        } else {
            tidb_goruntime::go_runtime::go_64_next_slice_capacity_for_element(
                kv_ranges.len(),
                0,
                SIZEOF_KEY_RANGE,
                tidb_goruntime::go_runtime::GoSliceElementLayout::PointerBearing,
            )
        };
        (SIZEOF_TABLE_READER_EXECUTOR + ranges + kv_ranges_cap * SIZEOF_KEY_RANGE + key_bytes + self.dag_size) as i64
    }

    /// Go `buildTableReader` for a `kv.TiKV` reader or a `kv.TiFlash` one
    /// `useMPPExecution` refuses: `buildNoRangeTableReader`, then the
    /// reader's ranges and, for
    /// a dynamically pruned partitioned table, its partitions -- a
    /// `TableDualExec` when none survive.
    ///
    /// # Errors
    /// A reader without exactly one table scan, a store without a client,
    /// or a failed partition pruning.
    pub fn build(
        meta: ExecutorMeta,
        ctx: &crate::StmtContext,
        is: &tidb_infoschema::SessionExtendedInfoSchema,
        v: &PhysicalTableReader,
    ) -> Result<Box<dyn Executor>, ExecError> {
        let dual = meta.clone();
        let Some(reader) = Self::build_no_range(meta, ctx, is, v)? else {
            return Ok(Box::new(crate::table_dual::TableDualExec::new(dual, 0)));
        };
        Ok(Box::new(reader.with_scan_grouped_ranges()))
    }

    /// Go `buildNoRangeTableReader` and `buildTableReader`'s partition
    /// pruning: the reader, or `None` when no partition survives.
    ///
    /// # Errors
    /// As [`Self::build`].
    pub(crate) fn build_no_range(
        meta: ExecutorMeta,
        ctx: &crate::StmtContext,
        is: &tidb_infoschema::SessionExtendedInfoSchema,
        v: &PhysicalTableReader,
    ) -> Result<Option<Self>, ExecError> {
        let table_plan = v
            .table_plan
            .as_deref()
            .ok_or_else(|| ExecError::Internal("the table reader has no plan".into()))?;
        let mut reader = Self::over_plan_with_memo(
            meta,
            ctx,
            is,
            table_plan,
            v.store_type,
            v.read_req_type == ReadReqType::BatchCop,
            None,
            ReaderPlanMemo::of(v),
        )?;
        // The scan's table: its ID and partition info, read in place (its
        // metadata is not copied, nor locked while partitions are pruned).
        let (table_id, partition_info) = {
            let table = reader.scanned_table_info()?;
            let table = table.read();
            (table.id, table.get_partition_info())
        };
        // Go `ts.IsPartition()`: a statically pruned scan reads its partition.
        let is_partition = reader.physical_table_id != table_id;
        if !ctx.static_partition_prune() && !is_partition {
            if let Some(pi) = partition_info {
                let info = v.plan_part_info.as_ref().ok_or_else(|| {
                    ExecError::Internal("a partitioned table reader has no partition info".into())
                })?;
                let partition_names: Vec<String> =
                    info.partition_names.iter().map(|name| name.original.to_string()).collect();
                let idx_arr = crate::driver::planner_bridge::partition_pruning(
                    is,
                    table_id,
                    &info.pruning_conds,
                    &partition_names,
                    &info.columns,
                    ctx,
                )
                .map_err(|error| ExecError::Internal(error.to_string().into()))?;
                if idx_arr.is_empty() {
                    return Ok(None);
                }
                let definitions = pi.read().definitions.snapshot();
                // Sort the partition is necessary to make the final
                // multiple partition key ranges ordered.
                let mut pids: Vec<i64> = idx_arr.iter().map(|&idx| definitions[idx].id).collect();
                pids.sort_unstable();
                reader.partitions = Some(pids);
            }
        }
        Ok(Some(reader))
    }

    /// The scan's table metadata (shared, not copied).
    fn scanned_table_info(&self) -> Result<tidb_model::GoShared<tidb_model::TableInfo>, ExecError> {
        crate::mpp_gather::only_table_scan(&self.table_plan)?
            .table
            .clone()
            .ok_or_else(|| ExecError::Internal("the table reader's scan has no table".into()))
    }

    /// Go's `TableReaderExecutor` over `table_plan` (a reader's
    /// `TablePlans`, or an index merge's partial plan) reading the scan's
    /// own table: its DAG built on `Open`, its ranges, order and columns
    /// the scan's.
    ///
    /// # Errors
    /// A plan without exactly one table scan, or a store without a client.
    pub(crate) fn over_plan(
        meta: ExecutorMeta,
        ctx: &crate::StmtContext,
        is: &tidb_infoschema::SessionExtendedInfoSchema,
        table_plan: &PhysicalPlan,
        store_type: tidb_kv::store_type::StoreType,
        batch_cop: bool,
    ) -> Result<Self, ExecError> {
        Self::over_plan_with_client(meta, ctx, is, table_plan, store_type, batch_cop, None)
    }

    /// [`Self::over_plan`] sending through `client` (Go `dctx.Client` of the
    /// store the reader reads, the `kv.TiDB` store's own for a cluster
    /// table), or the transaction store's client.
    ///
    /// # Errors
    /// A plan without exactly one table scan, or a store without a client.
    pub(crate) fn over_plan_with_client(
        meta: ExecutorMeta,
        ctx: &crate::StmtContext,
        is: &tidb_infoschema::SessionExtendedInfoSchema,
        table_plan: &PhysicalPlan,
        store_type: tidb_kv::store_type::StoreType,
        batch_cop: bool,
        client: Option<Arc<dyn tidb_kv::Client>>,
    ) -> Result<Self, ExecError> {
        Self::over_plan_with_memo(meta, ctx, is, table_plan, store_type, batch_cop, client, Arc::default())
    }

    /// [`Self::over_plan_with_client`] with what earlier executions of the
    /// plan already derived from it.
    #[allow(clippy::too_many_arguments)]
    fn over_plan_with_memo(
        meta: ExecutorMeta,
        ctx: &crate::StmtContext,
        is: &tidb_infoschema::SessionExtendedInfoSchema,
        table_plan: &PhysicalPlan,
        store_type: tidb_kv::store_type::StoreType,
        batch_cop: bool,
        client: Option<Arc<dyn tidb_kv::Client>>,
        plan_memo: Arc<ReaderPlanMemo>,
    ) -> Result<Self, ExecError> {
        let ts = crate::mpp_gather::only_table_scan(table_plan)?;
        // Two facts of the table, read in place (not a copy of its metadata).
        let (is_common_handle, temporary) = {
            let table = ts
                .table
                .as_ref()
                .ok_or_else(|| ExecError::Internal("the table reader's scan has no table".into()))?
                .read();
            (table.is_common_handle, table.temp_table_type != tidb_model::TempTableType::NONE)
        };
        let store = ctx
            .txn_store_ref()
            .ok_or_else(|| ExecError::Internal("the table reader has no store".into()))?;
        let client = match client {
            Some(client) => client,
            None => store
                .client()
                .ok_or_else(|| ExecError::Internal("the store has no coprocessor client".into()))?,
        };
        let (virtual_column_index, virtual_column_ret_field_types) =
            crate::mpp_gather::build_virtual_column_info(meta.schema(), &ts.columns);
        Ok(Self {
            meta,
            ctx: ctx.clone(),
            store_type,
            net_data_size: plan_memo.net_data_size(table_plan, crate::builder_utils::enable_chunk_rpc(ctx)),
            client,
            tidb_store: None,
            table_plan: table_plan.clone(),
            plan_ids: plan_memo.plan_ids(table_plan, store_type),
            physical_table_id: ts.physical_table_id,
            is_common_handle,
            ranges: ts.ranges.clone(),
            range_rebuild: crate::driver::physical_builder::correlated_table_range_rebuilder(ts, ctx),
            partitions: None,
            keep_order: ts.keep_order,
            desc: ts.desc,
            batch_cop,
            is_fts: ts.has_full_text_index_push_down(),
            start_ts: store.start_ts(),
            schema_version: is.metadata_version() as i64,
            columns: plan_memo.columns(&ts.columns),
            virtual_column_index,
            virtual_column_ret_field_types,
            group_by_col_idxs: Vec::new(),
            grouped_ranges: Vec::new(),
            by_items: ts.by_items.clone(),
            results: Vec::new(),
            cur: 0,
            kv_ranges: None,
            paging: crate::remote_scan::statement_paging(ctx),
            mem_tracker: None,
            dag_size: 0,
            plan_memo,
            // Go: a temporary table's reader is a dummy; its rows are the
            // union scan's.
            dummy: temporary,
        })
    }

    /// Go `buildTableReader` over the `kv.TiDB` store: the login user on the
    /// DAG and, when `destination` is the DDL owner, its server.
    #[must_use]
    pub(crate) fn with_tidb_store(
        mut self,
        reader: TiDbStoreReader,
        destination: tidb_infoschema::infoschema_meta::ClusterTableCopDestination,
    ) -> Self {
        self.tidb_store = Some(TiDbStoreTarget {
            user: reader.user,
            ddl_owner_server_id: (destination
                == tidb_infoschema::infoschema_meta::ClusterTableCopDestination::DdlOwner)
                .then(|| {
                    reader.ddl_owner_server_id.unwrap_or_else(|| {
                        Arc::new(|| Err("GetDDLOwner in a context without DDL".to_owned()))
                    })
                }),
        });
        self
    }

    /// Go `buildTableReader`'s (and a merge's partial table reader's)
    /// `groupedRanges` and `groupByColIdxs`: the scan's.
    #[must_use]
    pub(crate) fn with_scan_grouped_ranges(mut self) -> Self {
        if let Ok(ts) = crate::mpp_gather::only_table_scan(&self.table_plan) {
            self.group_by_col_idxs = ts.group_by_col_idxs.clone();
            self.grouped_ranges = ts.grouped_ranges.clone();
        }
        self
    }

    /// Go `partialTableReader.table = tbl` (and its `kvRangeBuilder`): the
    /// physical table an index merge's partial table worker reads next, or
    /// the partitions it merges by `byItems`.
    pub(crate) fn set_table(&mut self, physical_table_id: i64, partitions: Option<Vec<i64>>) {
        self.physical_table_id = physical_table_id;
        self.partitions = partitions;
    }

    /// Go `buildTableReaderBase` over a reader `buildNoRangeTableReader`
    /// built: its request over `kv_ranges` (with `SetTableHandles`' hints
    /// when they come from handles) sent at once; the reader is never
    /// opened (`buildTableReaderFromHandles` / `buildTableReaderFromKvRanges`).
    ///
    /// # Errors
    /// The request could not be built or sent.
    pub(crate) fn build_table_reader_base(
        &mut self,
        kv_ranges: Vec<tidb_kv::KeyRange>,
        key_range_hints: Vec<usize>,
    ) -> Result<(), ExecError> {
        let statement = crate::remote_scan::pushdown_statement_context(&self.ctx);
        let dag = self.reader_dag(&statement)?;
        self.dag_size = dag.encoded.len();
        self.results.clear();
        self.cur = 0;
        let result = self.select_result(
            &statement,
            KvReq { dag: TableReadDag::Prepared(&dag.encoded), key_ranges: kv_ranges, key_range_hints, partition_id_and_ranges: Vec::new() },
            true,
        )?;
        self.results.push(ReaderResult::One(result));
        Ok(())
    }

    /// Go `buildNoRangeTableReader`'s `ConstructDAGReq` over `v.TablePlans`
    /// (the table plan itself for `kv.TiFlash`), built when the reader
    /// opens, so a correlated filter reads the outer row as `corColInFilter`
    /// does; a cached plan's is kept with it ([`DagMemo`]).
    fn reader_dag(
        &self,
        statement: &tidb_distsql::remote_scan::PushdownStatementContext,
    ) -> Result<Arc<ReaderDag>, ExecError> {
        let plans = || {
            if self.store_type == tidb_kv::store_type::StoreType::TiFlash {
                vec![&self.table_plan]
            } else {
                tidb_planner_core_operator_physicalop::flatten_list_push_down_plan(&self.table_plan)
            }
        };
        let output_columns = self.meta.schema().columns.len();
        let build = |plans: &[&PhysicalPlan]| {
            let mut dag = crate::builder_utils::construct_dag_req(&self.ctx, statement, plans, self.store_type)
                .map_err(crate::builder_utils::plan_exec_error)?;
            dag.output_offsets = (0..output_columns as u32).collect();
            if let Some(tidb_store) = &self.tidb_store {
                dag.user = tidb_store.user.clone();
            }
            ReaderDag::new(dag)
        };
        if self.store_type != tidb_kv::store_type::StoreType::TiKv || self.tidb_store.is_some() {
            return build(&plans()).map(Arc::new);
        }
        let shape = ReaderShape {
            schema_version: self.schema_version,
            physical_table_id: self.physical_table_id,
            output_columns,
        };
        self.plan_memo.dag.get_or_build(&self.ctx, statement, shape, plans, build)
    }

    /// Go `setDummy`.
    pub(crate) fn set_dummy(&mut self) {
        self.dummy = true;
    }

    /// Go `physicalTableID` and whether the table has a common handle.
    pub(crate) fn physical_table_id_and_common_handle(&self) -> (i64, bool) {
        (self.physical_table_id, self.is_common_handle)
    }

    /// Go `NewSortedSelectResults`' `buildKeyColumns` over `byItems`: each
    /// item's column at its position in the reader's schema.
    fn sort_by_items(&self) -> Result<Vec<tidb_expression_aggregation::ByItems>, ExecError> {
        let schema = self.meta.schema();
        self.by_items
            .iter()
            .map(|item| {
                let tidb_expr::expression::Expression::Column(column) = &item.expr else {
                    return Err(ExecError::Internal("a sorted table read orders by a non-column".into()));
                };
                let position = usize::try_from(schema.column_index(column))
                    .map_err(|_| ExecError::Internal("a sorted table read's key is absent from its schema".into()))?;
                let mut column = schema.columns[position].clone();
                column.index = i64::try_from(position).unwrap_or(i64::MAX);
                Ok(tidb_expression_aggregation::ByItems {
                    expr: tidb_expr::expression::Expression::Column(column),
                    desc: item.desc,
                    nulls_high: item.nulls_high,
                })
            })
            .collect()
    }

    /// Go `columns`.
    pub(crate) fn columns(&self) -> &[tidb_model::GoShared<tidb_model::ColumnInfo>] {
        &self.columns
    }

    /// Go `kvRanges`.
    #[must_use]
    pub fn kv_ranges(&self) -> &[tidb_kv::KeyRange] {
        self.kv_ranges
            .as_deref()
            .map_or(&[], tidb_kv::PartitionedKeyRanges::first_partition_ranges)
    }

    /// Go `SelectResult` over one request.
    fn select_result(
        &mut self,
        statement: &tidb_distsql::remote_scan::PushdownStatementContext,
        KvReq { dag, key_ranges, key_range_hints, partition_id_and_ranges }: KvReq<'_>,
        retain_ranges: bool,
    ) -> Result<SelectResponseIter, ExecError> {
        // Go `buildKVReq`: a table read on the DDL owner names its server.
        let tidb_server_id = match self.tidb_store.as_ref().and_then(|tidb| tidb.ddl_owner_server_id.as_ref()) {
            Some(owner) => Some(owner().map_err(|error| ExecError::Internal(error.into()))?),
            None => None,
        };
        // Only buildKVReq combines partitions. Ordered partition merges
        // and TiFlash send a separate scan or a partition-table request.
        let dag = if self.store_type == tidb_kv::store_type::StoreType::TiKv && self.by_items.is_empty() {
            dag.for_table_partitions(self.partitions.as_ref().map_or(1, Vec::len), statement.request.dist_sql_concurrency)
        } else {
            dag
        };
        // Keep hints aligned with their ranges when building the envelope.
        let key_ranges = Arc::new(
            if !key_range_hints.is_empty() && key_range_hints.len() == key_ranges.len() {
                tidb_kv::PartitionedKeyRanges::new_non_partitioned_with_hints(key_ranges, key_range_hints)
            } else {
                tidb_kv::PartitionedKeyRanges::new_non_partitioned(key_ranges)
            },
        );
        if retain_ranges {
            self.kv_ranges = Some(Arc::clone(&key_ranges));
        }
        crate::cop_reader::open_table_read(
            self.client.as_ref(),
            statement,
            crate::cop_reader::TableRead {
                store_type: self.store_type,
                partition_id_and_ranges,
                batch_cop: self.batch_cop,
                requires_fts: self.is_fts,
                schema_version: self.schema_version,
                keep_order: self.keep_order,
                desc: self.desc,
                paging: tidb_distsql::PagingConfig { enabled: self.paging, ..statement.request.paging },
                net_data_size: self.net_data_size,
                cop_plan_ids: self.plan_ids.clone(),
                root_plan_id: isize::try_from(self.meta.id()).unwrap_or(0),
                // Go `memTracker`, `NewTracker(e.ID(), -1)` under the statement's.
                mem_tracker: self.mem_tracker.clone(),
                tidb_server_id,
                ..crate::cop_reader::TableRead::new(statement, dag, key_ranges, self.start_ts, self.meta.ret_field_types().to_vec())
            },
        )
        .map_err(|error| ExecError::Internal(error.into()))
        .inspect(|_| tidb_kv::storage::note_storage_op(|ops| ops.cop_scans += 1))
    }

    /// Go `buildRespForGroupedRanges`: the results of one part of the
    /// reader's range groups.
    fn build_resp_for_grouped_ranges(
        &mut self,
        statement: &tidb_distsql::remote_scan::PushdownStatementContext,
        dag: &ReaderDag,
        grouped_ranges: &[Cow<'_, [tidb_ranger::types::Range]>],
    ) -> Result<Vec<ReaderResult>, ExecError> {
        // Accessing partitioned table on TiFlash is slightly different right
        // now, we use a different code path for it.
        if self.store_type == tidb_kv::store_type::StoreType::TiFlash
            && self.partitions.is_some()
            && grouped_ranges.len() == 1
            && self.group_by_col_idxs.is_empty()
        {
            let ranges = &grouped_ranges[0];
            let kv_reqs = if self.batch_cop {
                // Use PartitionTable Scan
                vec![self.build_kv_req_for_partition_table_scan(statement, dag, ranges)?]
            } else {
                // TiFlash cannot support to access multiple tables/partitions
                // within one KVReq, so we have to build KVReq for each
                // partition separately.
                self.build_kv_req_separately(statement, dag, ranges)?
            };
            return self.select_sorted_requests(statement, kv_reqs, ReaderResult::One);
        }
        let mut kv_reqs = self.build_kv_req_separately_for_grouped_ranges(statement, dag, grouped_ranges)?;
        // Even if it's an empty request, we still need to build a kvReq to
        // make the following execution logic work.
        if kv_reqs.is_empty() {
            kv_reqs.push(self.build_kv_req(statement, dag, &[])?);
        }
        let mut results = self.select_sorted_requests(statement, kv_reqs, std::convert::identity)?;
        if results.len() == 1 {
            return Ok(results.drain(..).map(ReaderResult::One).collect());
        }
        let merged = crate::range_group_merge::SortedSelectResults::new(
            self.meta.clone(),
            self.sort_by_items()?,
            results,
            self.ctx.clone(),
        )?
        .with_mem_tracker(self.mem_tracker.clone());
        Ok(vec![ReaderResult::Sorted(merged)])
    }

    fn select_sorted_requests<T>(
        &mut self,
        statement: &tidb_distsql::remote_scan::PushdownStatementContext,
        mut requests: Vec<KvReq<'_>>,
        mut map_result: impl FnMut(SelectResponseIter) -> T,
    ) -> Result<Vec<T>, ExecError> {
        if matches!(requests.as_slice(), [request] if request.partition_id_and_ranges.is_empty()) {
            let mut request = requests.pop().expect("one table reader request");
            request.key_ranges.sort_by(compare_range_start);
            return Ok(vec![map_result(self.select_result(statement, request, true)?)]);
        }

        let sorted = sort_and_get_kv_ranges_from_reqs(&mut requests);
        self.kv_ranges = Some(tidb_kv::PartitionedKeyRanges::new_non_partitioned(sorted).into());
        requests
            .into_iter()
            .map(|request| {
                self.select_result(statement, request, false)
                    .map(&mut map_result)
            })
            .collect()
    }

    /// Go `buildKVReqSeparatelyForGroupedRanges`.
    fn build_kv_req_separately_for_grouped_ranges<'d>(
        &self,
        statement: &tidb_distsql::remote_scan::PushdownStatementContext,
        dag: &'d ReaderDag,
        grouped_ranges: &[Cow<'_, [tidb_ranger::types::Range]>],
    ) -> Result<Vec<KvReq<'d>>, ExecError> {
        let mut kv_reqs = Vec::with_capacity(grouped_ranges.len());
        for ranges in grouped_ranges {
            if self.partitions.is_some() && !self.by_items.is_empty() {
                kv_reqs.extend(self.build_kv_req_separately(statement, dag, ranges)?);
            } else {
                kv_reqs.push(self.build_kv_req(statement, dag, ranges)?);
            }
        }
        Ok(kv_reqs)
    }

    /// Go `buildKVReqSeparately`: one request a partition, its DAG's table
    /// scan reading that partition.
    fn build_kv_req_separately<'d>(
        &self,
        statement: &tidb_distsql::remote_scan::PushdownStatementContext,
        dag: &'d ReaderDag,
        ranges: &[tidb_ranger::types::Range],
    ) -> Result<Vec<KvReq<'d>>, ExecError> {
        let zone = &statement.time_zone;
        let partitions = self.partitions.as_deref().unwrap_or_default();
        let mut kv_reqs = Vec::with_capacity(partitions.len());
        for &pid in partitions {
            let key_ranges = table_handle_ranges_to_kv_ranges(zone, pid, self.is_common_handle, ranges)?;
            let mut dag = dag.request.clone();
            update_executor_table_id(&mut dag, &[pid])?;
            kv_reqs.push(KvReq { dag: dag.into(), key_ranges, key_range_hints: Vec::new(), partition_id_and_ranges: Vec::new() });
        }
        Ok(kv_reqs)
    }

    /// Go `buildKVReqForPartitionTableScan`: one batch request over every
    /// partition's ranges.
    fn build_kv_req_for_partition_table_scan<'d>(
        &self,
        statement: &tidb_distsql::remote_scan::PushdownStatementContext,
        dag: &'d ReaderDag,
        ranges: &[tidb_ranger::types::Range],
    ) -> Result<KvReq<'d>, ExecError> {
        let zone = &statement.time_zone;
        let pids = self.partitions.clone().unwrap_or_default();
        let mut partition_id_and_ranges = Vec::with_capacity(pids.len());
        for &pid in &pids {
            let key_ranges = table_handle_ranges_to_kv_ranges(zone, pid, self.is_common_handle, ranges)?;
            partition_id_and_ranges.push(tidb_kv::PartitionIdAndRanges { id: pid, key_ranges });
        }
        let mut dag = dag.request.clone();
        update_executor_table_id(&mut dag, &pids)?;
        Ok(KvReq { dag: dag.into(), key_ranges: Vec::new(), key_range_hints: Vec::new(), partition_id_and_ranges })
    }

    /// Go `buildKVReq`: one request over the ranges, of every partition
    /// (`kvRangeBuilder`) or of the table.
    fn build_kv_req<'d>(
        &self,
        statement: &tidb_distsql::remote_scan::PushdownStatementContext,
        dag: &'d ReaderDag,
        ranges: &[tidb_ranger::types::Range],
    ) -> Result<KvReq<'d>, ExecError> {
        let zone = &statement.time_zone;
        let mut key_ranges = Vec::new();
        for &pid in self.partitions.as_deref().unwrap_or(std::slice::from_ref(&self.physical_table_id)) {
            key_ranges.extend(table_handle_ranges_to_kv_ranges(zone, pid, self.is_common_handle, ranges)?);
        }
        Ok(KvReq { dag: TableReadDag::Prepared(&dag.encoded), key_ranges, key_range_hints: Vec::new(), partition_id_and_ranges: Vec::new() })
    }
}

/// Go `kv.Request` as the reader builds it: its DAG over its ranges (with
/// `SetTableHandles`' hints), or a batch request's partitions.
struct KvReq<'a> {
    /// The reader's encoded DAG, or a copy the request rewrote.
    dag: TableReadDag<'a>,
    key_ranges: Vec<tidb_kv::KeyRange>,
    key_range_hints: Vec<usize>,
    partition_id_and_ranges: Vec<tidb_kv::PartitionIdAndRanges>,
}

/// Go `sortAndGetKVRangesFromReqs`: each request's ranges sorted in place,
/// then all of them, sorted.
fn sort_and_get_kv_ranges_from_reqs(kv_reqs: &mut [KvReq<'_>]) -> Vec<tidb_kv::KeyRange> {
    let mut kv_ranges = Vec::new();
    for kv_req in kv_reqs {
        kv_req.key_ranges.sort_by(compare_range_start);
        kv_ranges.extend(kv_req.key_ranges.iter().cloned());
        for partition in &mut kv_req.partition_id_and_ranges {
            partition.key_ranges.sort_by(compare_range_start);
            kv_ranges.extend(partition.key_ranges.iter().cloned());
        }
    }
    kv_ranges.sort_by(compare_range_start);
    kv_ranges
}

fn compare_range_start(a: &tidb_kv::KeyRange, b: &tidb_kv::KeyRange) -> std::cmp::Ordering {
    a.start_key.cmp(&b.start_key)
}

/// Go `internalutil.UpdateExecutorTableID` over the DAG's root executor (a
/// list-based TiKV request has none).
fn update_executor_table_id(dag: &mut tipb::DagRequest, pids: &[i64]) -> Result<(), ExecError> {
    crate::local_mpp_coordinator::update_executor_table_id(dag.root_executor.as_mut(), true, pids)
        .map_err(|error| ExecError::Internal(error.into()))
}

/// Go `e.plans[0].ID()`, whose cop counts the reader's index usage report
/// reads.
impl tidb_executor_internal_exec::table_access::TableAccess for TableReaderExecutor {
    fn index_usage_plan_id(&self) -> Option<i64> {
        self.plan_ids.first().map(|&plan_id| plan_id as i64)
    }
}

impl Executor for TableReaderExecutor {
    fn table_access(&mut self) -> Option<&mut dyn tidb_executor_internal_exec::table_access::TableAccess> {
        Some(self)
    }

    /// Go `TableReaderExecutor.Detach`: its context becomes static; it has no child.
    fn detach(&mut self) -> bool {
        true
    }

    fn union_scan_reader(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }

    fn adaptive_limit_node(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }

    /// Go `TableReaderExecutor.Open`.
    fn open(&mut self) -> Result<(), ExecError> {
        let statement = crate::remote_scan::pushdown_statement_context(&self.ctx);
        let dag = self.reader_dag(&statement)?;
        self.dag_size = dag.encoded.len();
        // Go `Open`: `memTracker` reset, or made, and attached to the
        // statement's.
        let tracker = match self.mem_tracker.take() {
            Some(tracker) => {
                tracker.reset();
                tracker.attach_to(statement.memory.stmt_tracker());
                tracker
            }
            None => statement.memory.operator_tracker(self.meta.id()),
        };
        self.mem_tracker = Some(tracker);
        self.kv_ranges = None;
        self.results.clear();
        self.cur = 0;
        // Go `corColInAccess`: the ranges rebuilt over the outer row, and
        // `groupedRanges` with them when it was set.
        if let Some(rebuild) = &self.range_rebuild {
            let ranges = rebuild().map_err(|error| ExecError::Internal(format!("{error:?}").into()))?;
            self.grouped_ranges =
                tidb_planner::find_best_task::match_property::group_ranges_by_cols(&ranges, &self.group_by_col_idxs, &[])
                    .map_err(|error| ExecError::Internal(error.into()))?;
            self.ranges = ranges.into();
        }
        // To make the code more clean, we use a unified `groupedRanges` to
        // represent the ranges to be read, no matter whether they are from
        // `e.ranges` or `e.groupedRanges`.
        let (ranges, groups) = (self.ranges.clone(), self.grouped_ranges.clone());
        let one_group = [&ranges[..]];
        let grouped_ranges: &mut dyn Iterator<Item = &[tidb_ranger::types::Range]> = if !groups.is_empty() {
            &mut groups.iter().map(Vec::as_slice)
        } else {
            &mut one_group.into_iter().filter(|ranges| !ranges.is_empty())
        };
        let (mut first_part_grouped_ranges, mut second_part_grouped_ranges) = (Vec::new(), Vec::new());
        for ranges in grouped_ranges {
            let (signed_ranges, unsigned_ranges) = tidb_distsql::split_ranges_across_int64_boundary(
                ranges,
                self.keep_order,
                self.desc,
                self.is_common_handle,
            );
            if !signed_ranges.is_empty() {
                first_part_grouped_ranges.push(signed_ranges);
            }
            if !unsigned_ranges.is_empty() {
                second_part_grouped_ranges.push(unsigned_ranges.into());
            }
        }
        // Treat temporary table as dummy table, avoid sending distsql request
        // to TiKV. Calculate the kv ranges here, UnionScan rely on this kv
        // ranges. cached table and temporary table are similar
        if self.dummy {
            if self.desc && !second_part_grouped_ranges.is_empty() {
                // TiKV support reverse scan and the `resultHandler` process
                // the range order. While in UnionScan, it doesn't use reverse
                // scan and reverse the final result rows manually. So things
                // are differ, we need to reverse the kv range here.
                std::mem::swap(&mut first_part_grouped_ranges, &mut second_part_grouped_ranges);
            }
            let mut kv_ranges = Vec::new();
            for ranges in first_part_grouped_ranges.iter().chain(&second_part_grouped_ranges) {
                let kv_req = self.build_kv_req(&statement, &dag, ranges)?;
                kv_ranges.extend(kv_req.key_ranges);
            }
            self.kv_ranges = Some(tidb_kv::PartitionedKeyRanges::new_non_partitioned(kv_ranges).into());
            return Ok(());
        }
        self.results = self.build_resp_for_grouped_ranges(&statement, &dag, &first_part_grouped_ranges)?;
        if second_part_grouped_ranges.is_empty() {
            return Ok(());
        }
        // Each call to buildRespForGroupedRanges replaces e.kvRanges. Preserve the first part so
        // UnionScan can read transaction-local rows from both sides of the unsigned handle boundary.
        let first_kv_ranges = self.kv_ranges.take();
        let second_result = self.build_resp_for_grouped_ranges(&statement, &dag, &second_part_grouped_ranges)?;
        self.results.extend(second_result);
        // The split follows scan order, but UnionScan reverses the ranges for descending scans.
        // Keep the two parts in ascending handle order before passing them to UnionScan.
        let first = first_kv_ranges.map(|ranges| ranges.first_partition_ranges().to_vec()).unwrap_or_default();
        let second = self.kv_ranges.as_ref().map(|ranges| ranges.first_partition_ranges().to_vec()).unwrap_or_default();
        let combined = if self.desc { [second, first].concat() } else { [first, second].concat() };
        self.kv_ranges = Some(tidb_kv::PartitionedKeyRanges::new_non_partitioned(combined).into());
        Ok(())
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        if self.dummy {
            return Ok(());
        }
        // Go `tableResultHandler.nextChunk` over `serialSelectResults`: the
        // results one after another; each stays open until the reader's
        // `Close`.
        while let Some(result) = self.results.get_mut(self.cur) {
            result.next(req)?;
            if req.num_rows() == 0 {
                self.cur += 1;
                continue;
            }
            let rows = req.num_rows() as u64;
            tidb_kv::storage::note_storage_op(|ops| ops.cop_rows += rows);
            return crate::mpp_gather::fill_virtual_column_value(
                &self.ctx,
                self.meta.schema(),
                &self.columns,
                &self.virtual_column_index,
                &self.virtual_column_ret_field_types,
                req,
            );
        }
        Ok(())
    }

    fn close(&mut self) -> Result<(), ExecError> {
        let mut first_error = Ok(());
        for mut result in self.results.drain(..) {
            let closed = result.close();
            if first_error.is_ok() {
                first_error = closed;
            }
        }
        first_error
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

/// What a table reader derives from its plan alone, kept in the plan's
/// memo and computed on first use.
#[derive(Default)]
struct ReaderPlanMemo {
    net_data_size: [std::sync::OnceLock<f64>; 2],
    plan_ids: std::sync::OnceLock<Arc<[isize]>>,
    columns: std::sync::OnceLock<Arc<[tidb_model::GoShared<tidb_model::ColumnInfo>]>>,
    /// The DAG the plan pushes down.
    dag: DagMemo,
}

impl ReaderPlanMemo {
    fn of(v: &PhysicalTableReader) -> Arc<Self> {
        if let Some(memo) = v.exec_memo.get::<Self>() {
            return memo;
        }
        let memo = Arc::new(Self::default());
        v.exec_memo.set(Arc::clone(&memo));
        memo
    }

    /// Go `getPhysicalPlanIDs(e.plans)`: a list request's summaries come in
    /// `v.TablePlans` order, the scan first.
    fn plan_ids(&self, table_plan: &PhysicalPlan, store_type: tidb_kv::store_type::StoreType) -> Arc<[isize]> {
        let ids = self.plan_ids.get_or_init(|| {
            if store_type == tidb_kv::store_type::StoreType::TiFlash {
                let mut ids = Vec::new();
                crate::mpp_gather::collect_plan_ids(table_plan, &mut ids);
                return ids.into();
            }
            let plans = tidb_planner_core_operator_physicalop::flatten_list_push_down_plan(table_plan);
            plans.into_iter().map(|plan| plan.id() as isize).collect()
        });
        Arc::clone(ids)
    }

    /// Go `ts.Columns`, one list the plan's executions share: a copy would
    /// count a reference on each column's metadata, which every session has.
    fn columns(
        &self,
        columns: &[tidb_model::GoShared<tidb_model::ColumnInfo>],
    ) -> Arc<[tidb_model::GoShared<tidb_model::ColumnInfo>]> {
        Arc::clone(self.columns.get_or_init(|| columns.into()))
    }

    /// Go `GetNetDataSize` (the scan's row count times its average row size
    /// from the plan's statistics), per `tidb_enable_chunk_rpc` value.
    fn net_data_size(&self, table_plan: &PhysicalPlan, enable_chunk_rpc: bool) -> f64 {
        *self.net_data_size[usize::from(enable_chunk_rpc)]
            .get_or_init(|| table_plan.cop_net_data_size(false, enable_chunk_rpc))
    }
}

#[cfg(test)]
mod reader_plan_memo_tests {
    use super::ReaderPlanMemo;
    use tidb_planner_core_operator_physicalop::{PhysicalPlan, PhysicalTableReader, PhysicalTableScan, PlanBox};

    /// One memo per plan, shared by its copies, answering what the plan
    /// itself computes for each chunk-RPC setting.
    #[test]
    fn a_reader_plan_computes_its_net_size_once_per_setting() {
        let scan = PhysicalPlan::TableScan(PlanBox::new(PhysicalTableScan::default()));
        let reader = PhysicalTableReader { table_plan: Some(Box::new(scan.clone())), ..Default::default() };
        let memo = ReaderPlanMemo::of(&reader);
        assert!(std::sync::Arc::ptr_eq(&memo, &ReaderPlanMemo::of(&reader.clone())));
        for chunk_rpc in [false, true] {
            assert_eq!(memo.net_data_size(&scan, chunk_rpc), scan.cop_net_data_size(false, chunk_rpc));
        }
        let fresh = PhysicalTableReader { table_plan: Some(Box::new(scan)), ..Default::default() };
        assert!(!std::sync::Arc::ptr_eq(&memo, &ReaderPlanMemo::of(&fresh)));
    }

    /// The plan IDs and the columns are listed once: every execution of the
    /// plan gets the same list, the scan first.
    #[test]
    fn a_reader_plan_lists_its_ids_and_columns_once() {
        use std::sync::Arc;
        use tidb_kv::store_type::StoreType;
        let mut scan = PhysicalTableScan::default();
        scan.columns = vec![tidb_model::GoShared::new(tidb_model::ColumnInfo::default())];
        let columns = scan.columns.clone();
        let plan = PhysicalPlan::TableScan(PlanBox::new(scan));
        let memo = ReaderPlanMemo::default();
        let ids = memo.plan_ids(&plan, StoreType::TiKv);
        assert_eq!(*ids, [plan.id() as isize]);
        assert!(Arc::ptr_eq(&ids, &memo.plan_ids(&plan, StoreType::TiKv)));
        let listed = memo.columns(&columns);
        assert!(listed.len() == 1 && listed[0].ptr_eq(&columns[0]));
        assert!(Arc::ptr_eq(&listed, &memo.columns(&columns)));
    }
}
