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

//! The per-read hand-off between a memory-table scan and its retriever.
//!
//! Go's `MemTableReaderExec` holds a `memTableRetriever` built from its
//! `PhysicalMemTable` (table, pruned columns, `Extractor`, `QueryTimeRange`)
//! and calls `retrieve(ctx, sctx)` when it is read, with the session as
//! `sctx`. The retrievers here need the owning `Session`, which an executor
//! cannot borrow, so the scan states what it needs (a [`MemTableRead`]) and
//! the session answers it: [`MemTableRetrieval`] is the statement's pending
//! requests and the rows already retrieved for it, keyed by plan node id.
//! A scan whose rows are missing makes the build fail with
//! `DriverError::MemTableRetrievalNeeded`; the session retrieves the
//! requested rows and rebuilds. No syntactic walk of the statement decides
//! which tables are read: the plan does.

use tidb_hack::GoCaseCompare;
use tidb_planner_core_operator_physicalop::PhysicalPlan;
use tidb_infoschema::SessionExtendedInfoSchema;
use crate::driver::DriverError;
use crate::batch_point_get::prune_batch_partitions;
use crate::builder::{plan_schema, valid_can_read_temporary_or_cache_table};
use crate::adapter::exec_stmt::record_tiflash_contained;
use crate::point_get::prune_partitions;
use std::collections::HashMap;
use std::sync::{Arc, PoisonError};
use tidb_goruntime::sync::Mutex;
use tidb_datatype::Datum;
use tidb_planner_core_operator_logicalop::mem_table::QueryTimeRange;
use tidb_planner::memtable_predicate_extractor::MemTableExtractor;

/// What one memory-table scan hands its retriever: Go's `PhysicalMemTable`
/// fields a `memTableRetriever` is built from.
#[derive(Clone, Debug)]
pub struct MemTableRead {
    /// The scan's plan node id; one retrieval answers one node, as Go's
    /// `MemTableReaderExec` owns one retriever.
    pub plan_id: i32,
    /// Go `DBName.O`.
    pub db_name: String,
    /// Go `Table.Name.O`.
    pub table_name: String,
    /// Go `Columns`: the columns left after memory-table column pruning, by
    /// name. For a cluster table's TiDB-store scan, the scan's columns.
    pub columns: Vec<String>,
    /// The scan's column ids, which the planner numbers `offset + 1` for a
    /// cluster table's TiDB-store scan (empty for a `PhysicalMemTable`).
    pub column_ids: Vec<i64>,
    /// Go `Extractor`.
    pub extractor: Option<MemTableExtractor>,
    /// Go `QueryTimeRange`.
    pub query_time_range: QueryTimeRange,
    /// Whether the scan is a cluster table's TiDB-store `TableScan` rather
    /// than a `PhysicalMemTable`.
    pub is_cluster_scan: bool,
    /// A CLUSTER_* table read through the `kv.TiDB` store (Go
    /// `TableReaderExecutor` over `kv.TiDB`): where its request goes (Go
    /// `GetClusterTableCopDestination`), every TiDB or the DDL owner.
    pub cop_destination: Option<tidb_infoschema::infoschema_meta::ClusterTableCopDestination>,
}

impl MemTableRead {
    fn is_table_with_storage_sizes(&self) -> bool {
        !self.is_cluster_scan
            && (self.table_name.eq_ignore_ascii_case("TABLES")
                || self.table_name.eq_ignore_ascii_case("PARTITIONS"))
    }

    /// Go `memtableRetriever.buildTableSizeStats`'s column scan over the
    /// pruned columns of `TABLES` / `PARTITIONS`: `None` when no statistic is
    /// needed, else whether the column sizes are (only `TABLE_ROWS` skips
    /// them; issue 69818).
    #[must_use]
    pub fn table_size_stats_need_col_length(&self) -> Option<bool> {
        if !self.is_table_with_storage_sizes() {
            return None;
        }
        let mut need_row_count = false;
        for column in &self.columns {
            match column.to_ascii_uppercase().as_str() {
                "TABLE_ROWS" => need_row_count = true,
                // The size columns are derived from both the row counts and
                // the column lengths.
                "AVG_ROW_LENGTH" | "DATA_LENGTH" | "INDEX_LENGTH" => return Some(true),
                _ => {}
            }
        }
        need_row_count.then_some(false)
    }

}

/// Go's `memTableRetriever` for the tables whose rows depend on the
/// statement's schema and a snapshot of the session alone, so a scan reads
/// them itself: [`MemTableRetriever::retrieve`] runs at the scan's first
/// `Next`, over the catalog the statement was built with. The session
/// installs one ([`MemTableRetrieval::install`]) when a scan asks for rows it
/// serves, so a statement that reads no memory table pays for none.
pub trait MemTableRetriever: Send + Sync {
    /// Whether this retriever builds the rows of `read`'s table; any other
    /// scan is answered by the session ([`MemTableRetrieval`]).
    fn serves(&self, read: &MemTableRead) -> bool;

    /// The rows of the scan `read`, one value per column of the table's
    /// schema, from `catalog`, the statement's schema image.
    fn retrieve(
        &self,
        read: &MemTableRead,
        catalog: &tidb_infoschema::SessionExtendedInfoSchema,
        ctx: &crate::StmtContext,
    ) -> Result<Vec<Vec<Datum>>, tidb_driver_error::DriverError>;

    /// What a reader of `read` on the `kv.TiDB` store sends through (Go
    /// `dctx.Client`), over the statement's schema image `catalog`; `None`
    /// when this retriever answers no such reader.
    fn tidb_store_reader(
        &self,
        _read: &MemTableRead,
        _catalog: &tidb_infoschema::SessionExtendedInfoSchema,
        _ctx: &crate::StmtContext,
    ) -> Option<crate::table_reader::TiDbStoreReader> {
        None
    }
}

/// One statement's memory-table retrievals; see the module documentation.
/// Clones of a statement context share it.
#[derive(Default)]
pub struct MemTableRetrieval {
    state: Mutex<RetrievalState>,
}

#[derive(Default)]
struct RetrievalState {
    rows: HashMap<String, Arc<Vec<Vec<Datum>>>>,
    pending: Vec<MemTableRead>,
    retrievers: Vec<Arc<dyn MemTableRetriever>>,
}

impl MemTableRead {
    /// What identifies one retrieval within a statement: the node and
    /// everything its retriever is built from. A statement that is planned
    /// again (an uncorrelated subquery's value changes the plan around it)
    /// numbers its nodes afresh, so the node id alone could name another scan.
    fn key(&self) -> String {
        format!(
            "{}|{}.{}|{:?}|{:?}|{:?}|{:?}|{}|{:?}",
            self.plan_id,
            self.db_name,
            self.table_name,
            self.columns,
            self.column_ids,
            self.extractor,
            self.query_time_range,
            self.is_cluster_scan,
            self.cop_destination
        )
    }
}

impl MemTableRetrieval {
    /// The rows retrieved for the scan `read`.
    #[must_use]
    pub fn rows(&self, read: &MemTableRead) -> Option<Arc<Vec<Vec<Datum>>>> {
        self.lock().rows.get(&read.key()).cloned()
    }

    /// Records that the scan `read` needs its rows, once per scan.
    pub fn request(&self, read: MemTableRead) {
        let mut state = self.lock();
        let key = read.key();
        if state.rows.contains_key(&key) || state.pending.iter().any(|pending| pending.key() == key)
        {
            return;
        }
        state.pending.push(read);
    }

    /// Removes and returns the requests the session has yet to answer.
    #[must_use]
    pub fn take_pending(&self) -> Vec<MemTableRead> {
        std::mem::take(&mut self.lock().pending)
    }

    /// Answers the request of the scan `read` with `rows`, one value per
    /// column of the table's schema.
    pub fn supply(&self, read: &MemTableRead, rows: Vec<Vec<Datum>>) {
        self.lock().rows.insert(read.key(), Arc::new(rows));
    }

    /// Installs a retriever the scans it serves read their rows through.
    pub fn install(&self, retriever: Arc<dyn MemTableRetriever>) {
        self.lock().retrievers.push(retriever);
    }

    /// The installed retriever that serves the scan `read`.
    #[must_use]
    pub fn retriever_for(&self, read: &MemTableRead) -> Option<Arc<dyn MemTableRetriever>> {
        self.lock()
            .retrievers
            .iter()
            .find(|retriever| retriever.serves(read))
            .map(Arc::clone)
    }

    /// Whether a request is waiting.
    #[must_use]
    pub fn has_pending(&self) -> bool {
        !self.lock().pending.is_empty()
    }

    fn lock(&self) -> tidb_goruntime::sync::MutexGuard<'_, RetrievalState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The statement's memory-table retrievals, in the statement context's slot.
pub trait StmtMemTableRetrieval {
    /// Go `MemTableReaderExec`'s retriever state for this statement.
    fn mem_table_retrieval(&self) -> &MemTableRetrieval;
}

/// Whether `ctx`'s statement has asked for a retrieval; one that never
/// touched a memory table has no state to look at.
pub(crate) fn has_pending_retrieval(ctx: &crate::StmtContext) -> bool {
    ctx.mem_table_retrieval_slot().get().is_some() && ctx.mem_table_retrieval().has_pending()
}

impl StmtMemTableRetrieval for crate::StmtContext {
    fn mem_table_retrieval(&self) -> &MemTableRetrieval {
        self.mem_table_retrieval_slot()
            .get_or_init(|| Arc::new(MemTableRetrieval::default()))
            .downcast_ref::<MemTableRetrieval>()
            .expect("the slot holds the executor's memory-table retrieval")
    }
}

/// The declared columns and the rows a memory-table scan reads.
pub(crate) struct MemoryTableRows {
    pub(crate) column_names: Vec<String>,
    source: MemoryTableRowSource,
}

pub(crate) enum MemoryTableRowSource {
    /// The session retrieved them for this scan (Go `memtableRetriever`).
    Retrieved(std::sync::Arc<Vec<Vec<tidb_datatype::Datum>>>),
    /// The scan retrieves them itself when it is first read (Go
    /// `MemTableReaderExec` over its own `memTableRetriever`).
    Owned(
        crate::mem_table_retrieval::MemTableRead,
        std::sync::Arc<dyn crate::mem_table_retrieval::MemTableRetriever>,
    ),
}

/// The rows a memory-table scan shapes, or the retriever that builds them when
/// the scan is first read.
pub(crate) enum MemoryTableRowsOrRetriever<'a> {
    Rows(&'a [Vec<tidb_datatype::Datum>]),
    Owned(
        crate::mem_table_retrieval::MemTableRead,
        std::sync::Arc<dyn crate::mem_table_retrieval::MemTableRetriever>,
    ),
}

impl MemoryTableRows {
    pub(crate) fn rows(&self) -> MemoryTableRowsOrRetriever<'_> {
        match &self.source {
            MemoryTableRowSource::Retrieved(rows) => MemoryTableRowsOrRetriever::Rows(rows),
            MemoryTableRowSource::Owned(read, retriever) => {
                MemoryTableRowsOrRetriever::Owned(read.clone(), std::sync::Arc::clone(retriever))
            }
        }
    }
}

/// The retriever the executor owns for the virtual-table scan `plan`, when
/// the statement's session gave one that serves its table.
fn owned_mem_table_retriever(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Option<(
    crate::mem_table_retrieval::MemTableRead,
    std::sync::Arc<dyn crate::mem_table_retrieval::MemTableRetriever>,
)> {
    let read = mem_table_read_of(plan)?;
    if !matches!(
        catalog.table_in(&read.db_name, &read.table_name),
        Some(tidb_infoschema::TableEntry::Kv(_))
    ) {
        return None;
    }
    let retriever = ctx.mem_table_retrieval().retriever_for(&read)?;
    Some((read, retriever))
}

/// Carries a retriever's failure into the executor that runs it.
pub(crate) fn retrieval_error(error: DriverError) -> crate::ExecError {
    crate::ExecError::Retrieval(Box::new(error))
}

/// Resolves the rows of the memory-table scan `plan_id` over
/// `database`.`table`. A virtual table's rows are not stored: the session
/// retrieves them per scan, so a scan read before that fails with
/// [`DriverError::MemTableRetrievalNeeded`].
pub(crate) fn memory_table_rows(
    plan: &PhysicalPlan,
    database: &str,
    table: &str,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<MemoryTableRows, DriverError> {
    match catalog
        .table_in(database, table)
        .ok_or_else(|| DriverError::unsupported("memory table is absent from the catalog"))?
    {
        tidb_infoschema::TableEntry::Kv(virtual_table) => {
            let column_names = virtual_table
                .columns()
                .iter()
                .map(|column| column.read().name.original().to_owned())
                .collect();
            if let Some((read, retriever)) = owned_mem_table_retriever(plan, catalog, ctx) {
                return Ok(MemoryTableRows {
                    column_names,
                    source: MemoryTableRowSource::Owned(read, retriever),
                });
            }
            let rows = match mem_table_read_of(plan).and_then(|read| ctx.mem_table_retrieval().rows(&read)) {
                Some(rows) => rows,
                // A plain EXPLAIN builds the reader and never reads it.
                None if ctx.in_explain_stmt() && !ctx.in_explain_analyze_stmt() => {
                    std::sync::Arc::new(Vec::new())
                }
                None => return Err(DriverError::MemTableRetrievalNeeded),
            };
            Ok(MemoryTableRows {
                column_names,
                source: MemoryTableRowSource::Retrieved(rows),
            })
        }
        _ => Err(DriverError::unsupported(
            "a memory-table scan resolved to a view or sequence",
        )),
    }
}

/// The tables Go's `buildMemTable` serves through a `memtableRetriever`,
/// whose reader carries a memory tracker.
pub(crate) const MEMTABLE_RETRIEVER_TABLES: &[&str] = &[
    "SCHEMATA", "STATISTICS", "TIDB_INDEXES", "VIEWS", "TABLES", "REFERENTIAL_CONSTRAINTS",
    "SEQUENCES", "PARTITIONS", "ENGINES", "COLLATIONS", "ANALYZE_STATUS", "CLUSTER_INFO",
    "PROFILING", "CHARACTER_SETS", "KEY_COLUMN_USAGE", "USER_PRIVILEGES", "METRICS_TABLES",
    "COLLATION_CHARACTER_SET_APPLICABILITY", "PROCESSLIST", "CLUSTER_PROCESSLIST",
    "TIKV_REGION_STATUS", "TIDB_HOT_REGIONS", "TABLE_CONSTRAINTS", "TIFLASH_REPLICA",
    "TIKV_STORAGE_CLASS_TRANSITIONS",
    "TIDB_SERVERS_INFO", "TIKV_STORE_STATUS", "CLIENT_ERRORS_SUMMARY_GLOBAL",
    "CLIENT_ERRORS_SUMMARY_BY_USER", "CLIENT_ERRORS_SUMMARY_BY_HOST", "ATTRIBUTES",
    "PLACEMENT_POLICIES", "TRX_SUMMARY", "VARIABLES_INFO", "USER_ATTRIBUTES",
    "CLUSTER_TRX_SUMMARY", "MEMORY_USAGE", "MEMORY_USAGE_OPS_HISTORY", "CLUSTER_MEMORY_USAGE",
    "CLUSTER_MEMORY_USAGE_OPS_HISTORY", "RESOURCE_GROUPS", "RUNAWAY_WATCHES",
    "CHECK_CONSTRAINTS", "TIDB_CHECK_CONSTRAINTS", "KEYWORDS", "TIDB_INDEX_USAGE",
    "TIDB_PLAN_CACHE", "CLUSTER_TIDB_PLAN_CACHE", "CLUSTER_TIDB_INDEX_USAGE", "KEYSPACE_META",
    "SCHEMATA_EXTENSIONS",
    "TIDB_MVIEWS", "TIDB_MLOGS", "TIDB_TABLE_MVIEW_DEPENDENCIES",
];

/// The `memtableRetriever` tables whose `setData*` never calls
/// `recordMemoryConsume`.
pub(crate) const MEMTABLE_RETRIEVER_UNCHARGED_TABLES: &[&str] =
    &["ANALYZE_STATUS", "USER_PRIVILEGES", "KEYSPACE_META"];

/// Refresh statement-dependent routing before execution and plan publication.
///
/// Also states what the plan's memory-table scans need retrieved (Go builds a
/// `MemTableReaderExec` per `PhysicalMemTable`); a plan with scans whose rows
/// the statement does not hold yet is refused with
/// [`DriverError::MemTableRetrievalNeeded`] so the session retrieves them.
pub(crate) fn prepare_execution_plan(
    plan: &mut PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(), DriverError> {
    // Go keeps ONE warning buffer in order of occurrence, and planning ends
    // here: what the constant fold raised joins the statement's list before
    // any executor -- on this thread or a worker's -- appends to it.
    ctx.drain_fold_warnings();
    record_tiflash_contained(plan, ctx);
    prepare_execution_plan_node(plan, catalog, ctx, true)?;
    if crate::mem_table_retrieval::has_pending_retrieval(ctx) {
        return Err(DriverError::MemTableRetrievalNeeded);
    }
    Ok(())
}

/// What the memory-table scan `plan` hands its retriever (Go's
/// `PhysicalMemTable` fields; for a cluster table's TiDB-store scan, its
/// columns), or `None` for any other node.
fn mem_table_read_of(
    plan: &PhysicalPlan,
) -> Option<crate::mem_table_retrieval::MemTableRead> {
    if let PhysicalPlan::TableReader(reader) = plan {
        return cluster_table_reader_read(plan, reader).ok().flatten();
    }
    let (db_name, table_name, columns, column_ids, extractor, query_time_range, is_cluster_scan) =
        match plan {
            PhysicalPlan::MemTable(scan) => (
                scan.db_name.to_string(),
                scan.table.read().name.original().to_owned(),
                scan.columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect(),
                Vec::new(),
                tidb_planner::memtable_predicate_extractor::extractor_of(scan).cloned(),
                scan.query_time_range.clone(),
                false,
            ),
            // A CLUSTER_* table's scan is read by its reader's coprocessor
            // request (`cluster_table_reader_read`).
            PhysicalPlan::TableScan(scan)
                if scan.store_type == tidb_kv::store_type::StoreType::TiDb
                    && tidb_infoschema::infoschema_meta::cluster_table_source(&scan.table_name)
                        .is_none() =>
            {
                (
                    scan.db_name.to_string(),
                    scan.table_name.to_string(),
                    Vec::new(),
                    plan.schema()
                        .map(|schema| schema.columns.iter().map(|column| column.id).collect())
                        .unwrap_or_default(),
                    None,
                    tidb_planner_core_operator_logicalop::mem_table::QueryTimeRange::default(),
                    true,
                )
            }
            _ => return None,
        };
    Some(crate::mem_table_retrieval::MemTableRead {
        plan_id: plan.id(),
        db_name,
        table_name,
        columns,
        column_ids,
        extractor,
        query_time_range,
        is_cluster_scan,
        cop_destination: None,
    })
}

/// The read of a CLUSTER_* table's reader on the `kv.TiDB` store: Go's
/// `buildTableReader` builds its DAG (`ConstructDAGReq` over the plans the
/// planner pushed) and key ranges, and every TiDB answers them. `None` for
/// any other reader.
pub(crate) fn cluster_table_reader_read(
    plan: &PhysicalPlan,
    reader: &tidb_planner_core_operator_physicalop::PhysicalTableReader,
) -> Result<Option<crate::mem_table_retrieval::MemTableRead>, DriverError> {
    if reader.store_type != tidb_kv::store_type::StoreType::TiDb {
        return Ok(None);
    }
    let Some(scan) = reader.table_scans().into_iter().next() else {
        return Ok(None);
    };
    if !tidb_infoschema::infoschema_meta::is_cluster_table_by_name(&scan.table_name) {
        return Ok(None);
    }
    Ok(Some(crate::mem_table_retrieval::MemTableRead {
        plan_id: plan.id(),
        db_name: scan.db_name.to_string(),
        table_name: scan.table_name.to_string(),
        columns: Vec::new(),
        column_ids: Vec::new(),
        extractor: None,
        query_time_range: tidb_planner_core_operator_logicalop::mem_table::QueryTimeRange::default(),
        is_cluster_scan: true,
        cop_destination: Some(tidb_infoschema::infoschema_meta::get_cluster_table_cop_destination(
            &scan.table_name,
        )),
    }))
}

/// Records the retrieval a virtual-table scan at `plan` needs: the rows of an
/// `information_schema` / `performance_schema` table are not stored, so the
/// session produces them per scan. A table the catalog stores as materialized
/// rows (a fixture, `SHOW ... WHERE`'s selection) already holds its own.
fn request_memory_table_rows(plan: &PhysicalPlan, catalog: &SessionExtendedInfoSchema, ctx: &crate::StmtContext) {
    let Some(read) = mem_table_read_of(plan) else {
        return;
    };
    // Go's metric tables query metric storage, which the node does not have;
    // `build_mem_table` answers them.
    if read.db_name.go_lower_eq(tidb_infoschema::metricsschema::METRICS_SCHEMA) {
        return;
    }
    if !matches!(
        catalog.table_in(&read.db_name, &read.table_name),
        Some(tidb_infoschema::TableEntry::Kv(_))
    ) || ctx.mem_table_retrieval().rows(&read).is_some()
        || ctx.mem_table_retrieval().retriever_for(&read).is_some()
    {
        return;
    }
    ctx.mem_table_retrieval().request(read);
}

pub(crate) fn prepare_execution_plan_node(
    plan: &mut PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    retrieve: bool,
) -> Result<(), DriverError> {
    valid_can_read_temporary_or_cache_table(plan, catalog, ctx)?;
    if retrieve {
        request_memory_table_rows(plan, catalog, ctx);
    }
    if let PhysicalPlan::PointGet(point) = plan {
        let (_, partition_idx) = prune_partitions(point, catalog, ctx)?;
        if let Some(partition) = &mut point.partition {
            partition.partition_idx = partition_idx;
        }
    }
    if let PhysicalPlan::BatchPointGet(batch) = plan {
        prune_batch_partitions(batch, catalog, ctx)?;
    }
    if let PhysicalPlan::Apply(apply) = plan {
        let inner_index = apply.hash_join.inner_child_idx;
        if inner_index > 1 {
            return Err(DriverError::unsupported(
                "a physical Apply has an invalid inner child",
            ));
        }
        let children = apply.hash_join.base.children_mut();
        if children.len() != 2 {
            return Err(DriverError::unsupported(
                "a physical Apply has the wrong child count",
            ));
        }
        let (left, right) = children.split_at_mut(1);
        let (inner, outer) = if inner_index == 0 {
            (&mut left[0], &right[0])
        } else {
            (&mut right[0], &left[0])
        };
        let outer_schema = plan_schema(outer)?;
        apply.outer_schema =
            tidb_planner_core_operator_physicalop::extract_cor_columns_by_schema_4_physical_plan(
                inner,
                &outer_schema,
            );
    }

    match plan {
        PhysicalPlan::ShuffleReceiver(receiver) => {
            prepare_execution_plan_node(&mut receiver.data_source, catalog, ctx, retrieve)?;
        }
        PhysicalPlan::TableReader(reader) => {
            if let Some(plan) = reader.table_plan.as_mut() {
                prepare_execution_plan_node(plan, catalog, ctx, retrieve)?;
            }
        }
        PhysicalPlan::IndexReader(reader) => {
            if let Some(plan) = reader.index_plan.as_mut() {
                prepare_execution_plan_node(plan, catalog, ctx, retrieve)?;
            }
        }
        PhysicalPlan::IndexLookUpReader(reader) => {
            if let Some(plan) = reader.index_plan.as_mut() {
                prepare_execution_plan_node(plan, catalog, ctx, retrieve)?;
            }
            if let Some(plan) = reader.table_plan.as_mut() {
                prepare_execution_plan_node(plan, catalog, ctx, retrieve)?;
            }
        }
        PhysicalPlan::IndexMergeReader(reader) => {
            for partial in &mut reader.partial_plans_raw {
                prepare_execution_plan_node(partial, catalog, ctx, retrieve)?;
            }
            if let Some(plan) = reader.table_plan.as_mut() {
                prepare_execution_plan_node(plan, catalog, ctx, retrieve)?;
            }
        }
        PhysicalPlan::Dml(root) => {
            if let Some(plan) = root.select_plan.as_mut() {
                prepare_execution_plan_node(plan, catalog, ctx, retrieve)?;
            }
        }
        PhysicalPlan::CTE(cte) => {
            prepare_execution_plan_node(&mut cte.seed_plan, catalog, ctx, retrieve)?;
            if let Some(plan) = cte.recur_plan.as_mut() {
                prepare_execution_plan_node(plan, catalog, ctx, retrieve)?;
            }
        }
        _ => {}
    }
    for child in plan.base_mut().children_mut() {
        prepare_execution_plan_node(child, catalog, ctx, retrieve)?;
    }
    Ok(())
}
