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

//! Go `pkg/executor/internal/exec/indexusage.go`.

use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_datatype::FieldType;
use tidb_expr::schema::Schema;
use tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource;
use tidb_stats_handle_usage_indexusage::{new_sample, StmtIndexUsageCollector};

use tidb_stmtctx::used_stats::UsedStatsInfoForTable;
use crate::Executor;
use tidb_driver_error::ExecError;
use tidb_table::tables::TableCommon;

/// Go `IndexUsageReporter`: common reporting rules for coprocessor and point
/// readers. A coprocessor reader's counts are its scan plan's in the
/// statement's `RuntimeStatsColl`; a point reader supplies its own.
pub struct IndexUsageReporter<'a> {
    collector: Option<&'a Arc<StmtIndexUsageCollector>>,
    runtime_stats: Option<&'a Arc<dyn ExecutorRuntimeStatsSource>>,
}

impl<'a> IndexUsageReporter<'a> {
    /// Go `exec.NewIndexUsageReporter`: a reporter over the statement's
    /// collector, which is absent when index usage is not collected, and its
    /// `RuntimeStatsColl`.
    pub fn new(
        collector: Option<&'a Arc<StmtIndexUsageCollector>>,
        runtime_stats: Option<&'a Arc<dyn ExecutorRuntimeStatsSource>>,
    ) -> Self {
        Self { collector, runtime_stats }
    }

    /// Go `ReportCopIndexUsageForTable`.
    pub fn report_cop_index_usage_for_table(
        &self,
        table: &TableCommon,
        stats: Option<&UsedStatsInfoForTable>,
        index_id: i64,
        plan_id: i64,
    ) {
        self.report_cop_index_usage(table.table_id(), index_id, stats, plan_id);
    }

    /// Go `ReportCopIndexUsage`: the cop tasks and rows the statement's
    /// `RuntimeStatsColl` recorded for `plan_id`.
    pub fn report_cop_index_usage(
        &self,
        logical_table_id: i64,
        index_id: i64,
        stats: Option<&UsedStatsInfoForTable>,
        plan_id: i64,
    ) {
        let Some(collector) = self.collector else {
            return;
        };
        let Some(table_rows) = real_table_row_count(stats) else {
            return;
        };
        let (kv_requests, accessed_rows) = self
            .runtime_stats
            .map_or((0, 0), |runtime_stats| runtime_stats.get_cop_count_and_rows(plan_id));
        let (kv_requests, accessed_rows) = (kv_requests.max(0) as u64, accessed_rows.max(0) as u64);
        if kv_requests == 0 && accessed_rows == 0 {
            return;
        }
        collector.update(
            logical_table_id,
            index_id,
            new_sample(0, kv_requests, accessed_rows, table_rows),
        );
    }

    /// Go `ReportPointGetIndexUsageForHandle`.
    pub fn report_point_get_index_usage_for_handle(
        &self,
        table: &TableCommon,
        stats: Option<&UsedStatsInfoForTable>,
        kv_requests: u64,
        rows: u64,
    ) {
        let Some(index_id) = get_cluster_index_id(table) else {
            return;
        };
        self.report_point_for_table(table, stats, index_id, kv_requests, rows);
    }

    /// Resolves Go's logical table identity without retaining the table.
    pub fn report_point_for_table(
        &self,
        table: &TableCommon,
        stats: Option<&UsedStatsInfoForTable>,
        index_id: i64,
        kv_requests: u64,
        rows: u64,
    ) {
        self.report_point_get_index_usage(table.table_id(), stats, index_id, kv_requests, rows);
    }

    /// Go `ReportPointGetIndexUsage`: reporting owns IDs and counters, not
    /// a copy of the table or its storage handle.
    pub fn report_point_get_index_usage(
        &self,
        logical_table_id: i64,
        stats: Option<&UsedStatsInfoForTable>,
        index_id: i64,
        kv_requests: u64,
        rows: u64,
    ) {
        let Some(collector) = self.collector else {
            return;
        };
        let table_rows = real_table_row_count(stats).unwrap_or(i32::MAX as u64);
        collector.update(
            logical_table_id,
            index_id,
            new_sample(0, kv_requests, rows, table_rows),
        );
    }
}

/// Go `getTableRowCount`: the statement's `UsedStatsInfo` entry, unless its
/// statistics were pseudo (`Version == PseudoVersion`).
fn real_table_row_count(stats: Option<&UsedStatsInfoForTable>) -> Option<u64> {
    let stats = stats?;
    if stats.version == 0 {
        return None;
    }
    Some(stats.realtime_count as u64)
}

/// Go `getClusterIndexID`.
pub fn get_cluster_index_id(table: &TableCommon) -> Option<i64> {
    if table.pk_handle_offset().is_some() {
        return Some(0);
    }
    if table.common_handle_offsets().is_empty() {
        return None;
    }
    Some(
        table
            .indexes()
            .iter()
            .find(|index| index.clustered_primary)
            .map_or(0, |index| index.read().id),
    )
}

/// Which point read a point executor's snapshot statistics came from.
#[derive(Clone, Copy)]
pub enum PointCommand {
    /// `PointGet`.
    Get,
    /// `BatchPointGet`.
    BatchGet,
}

/// A point reader's own `SnapshotRuntimeStats` (Go `runtimeStatsWithSnapshot`),
/// installed on its snapshot when it was built.
pub struct PointSnapshotStats {
    /// The snapshot's runtime statistics the point read accumulated.
    pub stats: Arc<tikv_client::SnapshotRuntimeStats>,
    /// The reader's snapshot options without the stats, which Go's `Close`
    /// restores (`snapshot.SetOption(kv.CollectRuntimeStats, nil)`).
    pub options_without_stats: tidb_kv::SnapshotReadOptions,
    /// Go `SessionVars.SQLCPUUsages`.
    pub sql_cpu_usages: Option<Arc<tidb_ppcpuusage::SqlCpuUsages>>,
}

/// A kept [`PointIndexUsageExec`]'s inputs for its next execution (Go
/// `Recreated`'s `buildIndexUsageReporter(ctx, p, false)` with the snapshot
/// `Init` set its stats on).
pub struct PointIndexUsageRecreate {
    /// The statement's store the point read goes through.
    pub store: std::sync::Arc<dyn tidb_kv::storage::TableStorage>,
    /// The statement's index-usage collector.
    pub collector: Option<Arc<StmtIndexUsageCollector>>,
    /// The reader's own snapshot statistics, when the statement collects them.
    pub snapshot_stats: Option<PointSnapshotStats>,
}

/// Go point readers report from `Close` after reading SnapshotRuntimeStats.
pub struct PointIndexUsageExec {
    child: Box<dyn Executor>,
    table: std::sync::Arc<TableCommon>,
    /// The statement's store the point read went through (Go's snapshot);
    /// `None` while the executor is kept between executions.
    store: Option<std::sync::Arc<dyn tidb_kv::storage::TableStorage>>,
    stats: Option<UsedStatsInfoForTable>,
    collector: Option<Arc<StmtIndexUsageCollector>>,
    index_id: Option<i64>,
    command: PointCommand,
    snapshot_stats: Option<PointSnapshotStats>,
    /// Whether `Close` already returned the snapshot to the transaction's
    /// own statistics; Go installs the reader's stats once, in `Init`.
    snapshot_stats_released: bool,
    before: (u64, u64),
    rows: u64,
    reported: bool,
}

impl PointIndexUsageExec {
    /// Wraps a point executor so it reports its index usage when it closes.
    pub fn new(
        child: Box<dyn Executor>,
        table: std::sync::Arc<TableCommon>,
        store: std::sync::Arc<dyn tidb_kv::storage::TableStorage>,
        stats: Option<UsedStatsInfoForTable>,
        collector: Option<Arc<StmtIndexUsageCollector>>,
        index_id: Option<i64>,
        command: PointCommand,
        snapshot_stats: Option<PointSnapshotStats>,
    ) -> Self {
        Self {
            child,
            table,
            store: Some(store),
            stats,
            collector,
            index_id,
            command,
            snapshot_stats,
            snapshot_stats_released: false,
            before: (0, 0),
            rows: 0,
            reported: false,
        }
    }

    fn report(&mut self) {
        if self.reported {
            return;
        }
        self.reported = true;
        // Go `GetCmdRPCCount(CmdGet / CmdBatchGet)` of the reader's own
        // stats; without them, the RPCs the transaction's stats saw since open.
        let kv_requests = match &self.snapshot_stats {
            Some(snapshot) => snapshot.stats.rpc_count(match self.command {
                PointCommand::Get => tikv_client::SnapshotRpcCommand::Get,
                PointCommand::BatchGet => tikv_client::SnapshotRpcCommand::BatchGet,
            }),
            None => {
                let after = self.store.as_mut().map_or(self.before, |store| store.point_rpc_counts());
                match self.command {
                    PointCommand::Get => after.0.wrapping_sub(self.before.0),
                    PointCommand::BatchGet => after.1.wrapping_sub(self.before.1),
                }
            }
        };
        let reporter = IndexUsageReporter::new(self.collector.as_ref(), None);
        match self.index_id {
            Some(index_id) => reporter.report_point_for_table(
                &self.table,
                self.stats.as_ref(),
                index_id,
                kv_requests,
                self.rows,
            ),
            None => reporter.report_point_get_index_usage_for_handle(
                &self.table,
                self.stats.as_ref(),
                kv_requests,
                self.rows,
            ),
        }
    }
}

impl Executor for PointIndexUsageExec {
    fn open(&mut self) -> Result<(), ExecError> {
        self.before = self.store.as_mut().map_or((0, 0), |store| store.point_rpc_counts());
        self.rows = 0;
        self.reported = false;
        self.child.open()
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        self.child.next(req)?;
        self.rows = self.rows.wrapping_add(req.num_rows() as u64);
        Ok(())
    }

    /// Go `Recreated`: a new reporter over the statement's store, for a
    /// point get (a batch point get is never kept).
    fn recreated(&mut self, recreate: &mut crate::Recreate<'_>) -> bool {
        let Some(PointIndexUsageRecreate { store, collector, snapshot_stats }) = recreate.index_usage.take() else {
            return false;
        };
        if !matches!(self.command, PointCommand::Get) {
            return false;
        }
        self.store = Some(store);
        self.collector = collector;
        self.snapshot_stats = snapshot_stats;
        self.snapshot_stats_released = false;
        self.before = (0, 0);
        self.rows = 0;
        self.reported = false;
        self.child.recreated(recreate)
    }

    fn kept_for_reuse(&mut self) -> bool {
        if !matches!(self.command, PointCommand::Get) || !self.child.kept_for_reuse() {
            return false;
        }
        self.store = None;
        self.collector = None;
        self.snapshot_stats = None;
        true
    }

    fn close(&mut self) -> Result<(), ExecError> {
        let result = self.child.close();
        if let Some(snapshot) = &mut self.snapshot_stats {
            // Go `Close`: `MergeTikvCPUTime(GetTimeDetail().ProcessTime)`,
            // then `snapshot.SetOption(kv.CollectRuntimeStats, nil)`.
            if let Some(usages) = &snapshot.sql_cpu_usages {
                let process_time = snapshot.stats.time_detail().process_time;
                usages.merge_tikv_cpu_time(
                    i64::try_from(process_time.as_nanos()).unwrap_or(i64::MAX),
                );
            }
            if !std::mem::replace(&mut self.snapshot_stats_released, true) {
                // Restored once (the flag above): the saved options move out.
                if let Some(store) = &self.store {
                    store.set_snapshot_read_options(std::mem::take(&mut snapshot.options_without_stats));
                }
            }
        }
        self.report();
        result
    }

    fn schema(&self) -> &Schema {
        self.child.schema()
    }

    fn ret_field_types(&self) -> &[FieldType] {
        self.child.ret_field_types()
    }

    fn init_cap(&self) -> usize {
        self.child.init_cap()
    }

    fn max_chunk_size(&self) -> usize {
        self.child.max_chunk_size()
    }

    fn new_chunk(&self) -> Chunk {
        self.child.new_chunk()
    }
}

/// Go coprocessor readers report the scan plan's task/row totals at close.
pub struct CopIndexUsageExec {
    child: Box<dyn Executor>,
    logical_table_id: i64,
    stats: Option<UsedStatsInfoForTable>,
    collector: Option<Arc<StmtIndexUsageCollector>>,
    runtime_stats: Option<Arc<dyn ExecutorRuntimeStatsSource>>,
    index_id: Option<i64>,
    reported: bool,
}

impl CopIndexUsageExec {
    /// Wraps a coprocessor reader so it reports its index usage when it
    /// closes.
    pub fn new(
        child: Box<dyn Executor>,
        logical_table_id: i64,
        stats: Option<UsedStatsInfoForTable>,
        collector: Option<Arc<StmtIndexUsageCollector>>,
        runtime_stats: Option<Arc<dyn ExecutorRuntimeStatsSource>>,
        index_id: Option<i64>,
    ) -> Self {
        Self {
            child,
            logical_table_id,
            stats,
            collector,
            runtime_stats,
            index_id,
            reported: false,
        }
    }

    fn report(&mut self) {
        if self.reported {
            return;
        }
        self.reported = true;
        let Some(plan_id) = self.child.table_access().and_then(|access| access.index_usage_plan_id()) else {
            return;
        };
        let reporter = IndexUsageReporter::new(self.collector.as_ref(), self.runtime_stats.as_ref());
        if let Some(index_id) = self.index_id {
            reporter.report_cop_index_usage(self.logical_table_id, index_id, self.stats.as_ref(), plan_id);
        }
    }
}

impl Executor for CopIndexUsageExec {
    /// Not an executor of Go's: every optional hook answers as the executor
    /// it wraps does (Go's `Detach` included).
    fn transparent_child(&mut self) -> Option<&mut dyn Executor> {
        Some(self.child.as_mut())
    }

    fn transparent_child_ref(&self) -> Option<&dyn Executor> {
        Some(self.child.as_ref())
    }

    fn open(&mut self) -> Result<(), ExecError> {
        self.reported = false;
        self.child.open()
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        self.child.next(req)
    }

    fn close(&mut self) -> Result<(), ExecError> {
        self.report();
        self.child.close()
    }

    fn schema(&self) -> &Schema {
        self.child.schema()
    }

    fn ret_field_types(&self) -> &[FieldType] {
        self.child.ret_field_types()
    }

    fn init_cap(&self) -> usize {
        self.child.init_cap()
    }

    fn max_chunk_size(&self) -> usize {
        self.child.max_chunk_size()
    }

    fn new_chunk(&self) -> Chunk {
        self.child.new_chunk()
    }

}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use tidb_goruntime::sync::Mutex;

    use tidb_stats_handle_usage_indexusage::{Collector, StmtIndexUsageCollector};

    use super::*;

    struct CountedScanExecutor {
        meta: crate::ExecutorMeta,
    }

    impl Executor for CountedScanExecutor {
        fn open(&mut self) -> Result<(), ExecError> {
            Ok(())
        }

        fn next(&mut self, _req: &mut Chunk) -> Result<(), ExecError> {
            Ok(())
        }

        fn close(&mut self) -> Result<(), ExecError> {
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

        fn table_access(&mut self) -> Option<&mut dyn crate::table_access::TableAccess> {
            Some(self)
        }
    }

    impl crate::table_access::TableAccess for CountedScanExecutor {
        fn index_usage_plan_id(&self) -> Option<i64> {
            Some(5)
        }
    }

    /// A statement `RuntimeStatsColl` holding fixed cop counts per plan.
    struct FixedCopCounts(std::collections::HashMap<i64, (i32, i64)>);

    impl ExecutorRuntimeStatsSource for FixedCopCounts {
        fn for_executor(&self, _plan_id: i64) -> Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStats>> {
            None
        }

        fn get_cop_count_and_rows(&self, plan_id: i64) -> (i32, i64) {
            self.0.get(&plan_id).copied().unwrap_or_default()
        }
    }

    fn cop_counts(counts: &[(i64, (i32, i64))]) -> Arc<dyn ExecutorRuntimeStatsSource> {
        Arc::new(FixedCopCounts(counts.iter().copied().collect()))
    }

    fn collectors() -> (
        Collector,
        Arc<Mutex<tidb_stats_handle_usage_indexusage::SessionIndexUsageCollector>>,
        Arc<StmtIndexUsageCollector>,
    ) {
        let global = Collector::new();
        global.start_worker();
        let session = Arc::new(Mutex::new(global.spawn_session_collector()));
        let statement = Arc::new(StmtIndexUsageCollector::new(Arc::clone(&session)));
        (global, session, statement)
    }

    fn stats_with_count(realtime_count: i64, pseudo: bool) -> UsedStatsInfoForTable {
        UsedStatsInfoForTable {
            realtime_count,
            // Go `PseudoVersion` is zero.
            version: if pseudo { 0 } else { 1 },
            ..UsedStatsInfoForTable::default()
        }
    }

    #[test]
    fn source_go_indexusage_test_reporter_rules() {
        let (global, session, statement) = collectors();
        let runtime_stats = cop_counts(&[(10, (1, 2024))]);
        let reporter = IndexUsageReporter::new(Some(&statement), Some(&runtime_stats));
        let real = stats_with_count(100, false);
        let pseudo = stats_with_count(100, true);

        reporter.report_point_for_table(&TableCommon::new(1, vec![]), Some(&real), 2, 1, 2024);
        reporter.report_cop_index_usage(1, 2, Some(&real), 10);
        reporter.report_cop_index_usage(1, 2, Some(&pseudo), 10);
        // A plan the statement recorded no cop task for reports nothing.
        reporter.report_cop_index_usage(1, 2, Some(&real), 11);
        session.lock().expect("session collector").flush();
        global.close();

        let usage = global.get_index_usage(1, 2);
        assert_eq!(usage.query_total, 1);
        assert_eq!(usage.kv_req_total, 2);
        assert_eq!(usage.row_access_total, 4048);
    }

    #[test]
    fn cop_executor_reports_its_scan_plans_statement_counts_on_close() {
        let (global, session, statement) = collectors();
        let scan = CountedScanExecutor {
            meta: crate::ExecutorMeta::new(Schema::default(), 0, 1, 1),
        };
        let mut reporter = CopIndexUsageExec::new(
            Box::new(scan),
            42,
            Some(stats_with_count(100, false)),
            Some(statement),
            Some(cop_counts(&[(5, (1, 70))])),
            Some(7),
        );

        reporter.open().expect("open counted scan");
        reporter.close().expect("close counted scan");
        session.lock().expect("session collector").flush();
        global.close();

        let usage = global.get_index_usage(42, 7);
        assert_eq!(usage.query_total, 1);
        assert_eq!(usage.kv_req_total, 1);
        assert_eq!(usage.row_access_total, 70);
        assert_eq!(usage.percentage_access, [0, 0, 0, 0, 0, 1, 0]);
    }

    #[test]
    fn disabled_reporter_does_not_record_index_usage() {
        let (global, session, _statement) = collectors();
        let runtime_stats = cop_counts(&[(10, (1, 1))]);
        let reporter = IndexUsageReporter::new(None, Some(&runtime_stats));
        let stats = stats_with_count(100, false);

        reporter.report_point_get_index_usage(1, Some(&stats), 2, 1, 1);
        reporter.report_cop_index_usage(1, 2, Some(&stats), 10);
        session.lock().expect("session collector").flush();
        global.close();

        assert_eq!(global.get_index_usage(1, 2), Default::default());
    }

    #[test]
    fn point_get_without_real_stats_uses_smallest_nonzero_bucket() {
        let (global, session, statement) = collectors();
        let reporter = IndexUsageReporter::new(Some(&statement), None);
        reporter.report_point_for_table(&TableCommon::new(1, vec![]), None, 2, 1, 1);
        session.lock().expect("session collector").flush();
        global.close();

        let usage = global.get_index_usage(1, 2);
        assert_eq!(usage.percentage_access, [0, 1, 0, 0, 0, 0, 0]);
    }

    /// The table's column `a`, which a handle fixture keys its rows by.
    fn handle_column() -> tidb_table::column::Column {
        tidb_table::column::Column::new(tidb_model::GoShared::new(tidb_model::ColumnInfo {
            id: 1,
            name: tidb_ast::CiString::new("a"),
            field_type: tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            state: tidb_model::SchemaState::PUBLIC,
            ..tidb_model::ColumnInfo::default()
        }))
    }

    #[test]
    fn common_handle_without_primary_uses_zero_index_id() {
        let (global, session, statement) = collectors();
        let reporter = IndexUsageReporter::new(Some(&statement), None);
        let mut table = TableCommon::new(1, vec![handle_column()]);
        table.set_common_handle_offsets(vec![0]);

        reporter.report_point_get_index_usage_for_handle(
            &table,
            Some(&stats_with_count(100, false)),
            1,
            1,
        );
        session.lock().expect("session collector").flush();
        global.close();

        assert_eq!(global.get_index_usage(1, 0).query_total, 1);
    }

    #[test]
    fn cluster_index_id_matches_go_table_handle_kinds() {
        let mut integer_handle = TableCommon::new(1, vec![handle_column()]);
        integer_handle.set_pk_handle_offset(0);
        assert_eq!(get_cluster_index_id(&integer_handle), Some(0));

        let mut common_handle = TableCommon::new(2, vec![handle_column()]);
        common_handle.set_common_handle_offsets(vec![0]);
        common_handle.add_index(
            tidb_table::tables::Index {
                info: tidb_model::GoShared::new(tidb_model::IndexInfo {
                    id: 7,
                    name: tidb_ast::CiString::new("PRIMARY"),
                    unique: true,
                    primary: true,
                    columns: (vec![0])
                        .iter()
                        .map(|_| tidb_model::IndexColumn {
                            length: tidb_datatype::UNSPECIFIED_LENGTH,
                            ..tidb_model::IndexColumn::default()
                        })
                        .collect::<Vec<_>>()
                        .into(),
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::IndexInfo::default()
                }),
                column_offsets: vec![0],
                clustered_primary: false,
            },
            true,
        );
        assert_eq!(get_cluster_index_id(&common_handle), Some(7));

        let mut nonclustered_handle = TableCommon::new(3, vec![]);
        nonclustered_handle.add_index(
            tidb_table::tables::Index {
                info: tidb_model::GoShared::new(tidb_model::IndexInfo {
                    id: 8,
                    name: tidb_ast::CiString::new("PRIMARY"),
                    unique: true,
                    primary: true,
                    columns: (vec![0])
                        .iter()
                        .map(|_| tidb_model::IndexColumn {
                            length: tidb_datatype::UNSPECIFIED_LENGTH,
                            ..tidb_model::IndexColumn::default()
                        })
                        .collect::<Vec<_>>()
                        .into(),
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::IndexInfo::default()
                }),
                column_offsets: vec![0],
                clustered_primary: false,
            },
            false,
        );
        assert_eq!(get_cluster_index_id(&nonclustered_handle), None);
    }
}
