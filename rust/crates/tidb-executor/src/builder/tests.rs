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

//! Tests of the executor builder.

use super::*;
use tidb_datatype::FieldTypeCode;
use std::time::Duration;
use tidb_table::tables::TableHandle;
use crate::batch_point_get::sort_handles_for_keep_order;
use crate::adapter::exec_stmt::{DmlExec, build};
use crate::explain::with_close_error;
use crate::internal_exec::{GoExecutorTrace, SqlKillerCheckExec};

use tidb_planner_core_operator_physicalop::{BasePhysicalPlan, PhysicalCTE, PhysicalCTETable, PhysicalMaxOneRow, PhysicalSelection, PhysicalTableDual, PhysicalTableReader, PhysicalUnionAll};

/// Go `TestExplainAnalyzeInvokeNextAndClose`: "next error, close error".
#[test]
fn an_analyzed_statement_reports_its_drain_and_close_errors() {
    let error = |text: &str| Err(DriverError::from(tidb_terror::MysqlError::unknown(text)));
    let text = |result: Result<(), DriverError>| result.expect_err("an error").error_string();
    assert_eq!(text(with_close_error(error("next error"), error("close error"))), "next error, close error");
    assert_eq!(text(with_close_error(Ok(()), error("close error"))), "close error");
    assert_eq!(text(with_close_error(error("next error"), Ok(()))), "next error");
}

/// Go `LimitExec.Close`: a close that takes over a millisecond records
/// `limitExec.Close` from when the close began, under the span the
/// executor was opened in; a quick close records none.
#[test]
fn a_slow_limit_close_records_its_span() {
    struct SlowClose {
        meta: tidb_executor_internal_exec::ExecutorMeta,
        close_for: Duration,
    }
    impl Executor for SlowClose {
        fn open(&mut self) -> Result<(), crate::ExecError> {
            Ok(())
        }
        fn next(&mut self, req: &mut Chunk) -> Result<(), crate::ExecError> {
            req.reset();
            Ok(())
        }
        fn close(&mut self) -> Result<(), crate::ExecError> {
            tidb_goruntime::proc::sleep(self.close_for);
            Ok(())
        }
        fn schema(&self) -> &Schema {
            self.meta.schema()
        }
        fn ret_field_types(&self) -> &[FieldType] {
            self.meta.ret_field_types()
        }
        fn init_cap(&self) -> usize {
            1
        }
        fn max_chunk_size(&self) -> usize {
            1
        }
        fn new_chunk(&self) -> Chunk {
            self.meta.new_chunk()
        }
    }
    let spans = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&spans);
    let tracer = Arc::new(tidb_tracing::Tracer::new(Arc::new(move |raw| {
        sink.lock().unwrap().push(raw);
    })));
    let root = tracer.start_span("trace");
    let entered = tidb_tracing::with_thread_span(Some(root.clone()));
    for close_for in [Duration::from_millis(3), Duration::ZERO] {
        let mut limit = SqlKillerCheckExec {
            child: Box::new(SlowClose {
                meta: tidb_executor_internal_exec::ExecutorMeta::new(Schema::new(Vec::new()), 1, 1, 1),
                close_for,
            }),
            memory: Some(crate::StatementMemory::default()),
            runtime_stats: None,
            next_region: Some("*executor.LimitExec.Next"),
            top_profiling: None,
            trace: Some(Box::new(GoExecutorTrace {
                limit_close: true,
                ..GoExecutorTrace::default()
            })),
        };
        limit.open().unwrap();
        limit.close().unwrap();
    }
    drop(entered);
    root.finish();
    let spans = spans.lock().unwrap();
    let names = spans
        .iter()
        .map(|span| span.operation.as_str())
        .collect::<Vec<_>>();
    assert_eq!(names, ["limitExec.Close", "trace"]);
    assert_eq!(spans[0].parent_span_id, root.context().span_id);
    assert!(spans[0].start >= spans[1].start);
}

/// Go's write executor (`UpdateExec` / `DeleteExec` / `InsertExec`):
/// `Open`, its one `Next` and `Close` are timed apart, so a driver that
/// opens and closes the child inside its `Next` region still counts that
/// time once, as open and close; `loops` is the one `Next` however many
/// regions it was timed in; and the `memTracker` is labelled by the plan
/// and released by `Close`, keeping its peak.
#[test]
fn a_write_executor_times_open_next_and_close_apart() {
    let plan = dual(7, 0);
    let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
    let ctx = crate::StmtContext::default().with_executor_runtime_stats_source(Some(coll.clone()));
    let pause = Duration::from_millis(30);
    let tracker = {
        let dml = DmlExec::new(&plan, &ctx);
        dml.next(|| {
            dml.open(|| tidb_goruntime::proc::sleep(pause));
            dml.close(|| tidb_goruntime::proc::sleep(pause));
            Ok(())
        })
        .unwrap();
        dml.next(|| Ok(())).unwrap();
        dml.mem_tracker.consume_checked(100).unwrap();
        let tracker = ctx
            .statement_memory()
            .stmt_tracker()
            .search_tracker_without_lock(7)
            .expect("labelled by the plan ID");
        assert_eq!(tracker.bytes_consumed(), 100);
        tracker
    };
    assert_eq!((tracker.bytes_consumed(), tracker.max_consumed()), (0, 100));
    // The collector got one `Next` (Go `exec.Next`'s one record).
    let basic = basic_stats_of(&coll, 7);
    assert!(basic.open >= pause && basic.close >= pause, "{basic:?}");
    // The printed durations are rounded apart, so their difference may
    // fall a rounding step below zero.
    assert!(basic.time.saturating_sub(basic.open + basic.close) < pause, "{basic:?}");
    assert_eq!(basic.loops, 1);
}

/// Go `recordWriteCPUWork`: each processed row costs one unit for the
/// row and one per index, except a clustered primary key (part of the
/// row key) and a columnar index; the work is registered as the
/// executor's `WriteRuntimeStats` on Close, and only for
/// Insert/Update/Delete roots (Go's MView delta executors keep none).
#[test]
fn a_write_executor_registers_its_write_cpu_work() {
    use tidb_model::{GoShared, GoSharedPointerSlice, IndexInfo, TableInfo};
    let root = |id: i32, operator: &str| {
        PhysicalPlan::Dml(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalDmlRoot {
            base: tidb_planner_core_operator_physicalop::BasePhysicalPlan::with_id(id, operator, 0),
            go_operator: operator.to_owned(),
            plan_id: id,
            ..Default::default()
        }))
    };
    let table = |is_common_handle: bool| TableInfo {
        is_common_handle,
        indices: GoSharedPointerSlice::from_nullable(vec![
            Some(IndexInfo { primary: true, ..IndexInfo::default() }),
            Some(IndexInfo::default()),
            Some(IndexInfo { vector_info: Some(GoShared::new(Default::default())), ..IndexInfo::default() }),
        ]),
        ..TableInfo::default()
    };
    let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
    let ctx = crate::StmtContext::default().with_executor_runtime_stats_source(Some(coll.clone()));
    {
        let dml = DmlExec::new(&root(9, "Delete"), &ctx);
        // Clustered: the row and the plain index.
        dml.record_write_cpu_work(&table(true), 3);
        // Not clustered: the primary index too.
        dml.record_write_cpu_work(&table(false), 2);
        dml.record_write_cpu_work(&table(false), 0);
    }
    assert_eq!(coll.get_root_write_cpu_work(9), Some(12.0));
    {
        let dml = DmlExec::new(&root(10, "MViewDeltaMerge"), &ctx);
        dml.record_write_cpu_work(&table(true), 3);
    }
    assert_eq!(coll.get_root_write_cpu_work(10), None);
    // No runtime stats collected: Go's nil writeStats.
    {
        let dml = DmlExec::new(&root(11, "Insert"), &crate::StmtContext::default());
        dml.record_write_cpu_work(&table(true), 3);
    }
    assert_eq!(coll.get_root_write_cpu_work(11), None);
}

/// `BasicRuntimeStats.String`'s fields, which Go exposes no getters for.
#[derive(Debug)]
struct BasicStatsText {
    time: Duration,
    open: Duration,
    close: Duration,
    loops: u64,
}

fn basic_stats_of(coll: &tidb_execdetails::runtime_stats::RuntimeStatsColl, plan_id: i64) -> BasicStatsText {
    let info = coll.root_runtime_info(plan_id).expect("the plan recorded stats");
    let field = |name: &str| {
        info.split(", ")
            .find_map(|part| part.strip_prefix(&format!("{name}:")))
            .unwrap_or_else(|| panic!("no {name} in {info}"))
            .to_owned()
    };
    let duration = |text: String| {
        let (number, unit) = text
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .map(|at| text.split_at(at))
            .unwrap_or((&text, "s"));
        let value: f64 = number.parse().unwrap();
        let nanos = match unit {
            "ns" => value,
            "µs" => value * 1e3,
            "ms" => value * 1e6,
            "s" => value * 1e9,
            "m" => value * 6e10,
            other => panic!("unit {other} in {info}"),
        };
        Duration::from_nanos(nanos as u64)
    };
    BasicStatsText {
        time: duration(field("time")),
        open: duration(field("open")),
        close: duration(field("close")),
        loops: field("loops").parse().unwrap(),
    }
}

/// Go `ExplainExec.executeAnalyzeExec` registers `RURuntimeStats` on the
/// target plan after the run and before its executors' `Close` register
/// theirs, so `RootRuntimeStats.String` prints it right after the basic
/// stats and before the close-registered groups.
#[test]
fn ru_runtime_stats_follow_basic_stats_in_execution_info() {
    use tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource as _;
    let coll = tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None);
    let basic = coll.for_executor(1).unwrap();
    basic.record_next(Duration::ZERO, 0);
    basic.record_next(Duration::ZERO, 0);
    coll.register_stats(
        1,
        Box::new(tidb_execdetails::runtime_stats::RuRuntimeStats {
            ru_details: Some(tikv_client::RuDetails::new_with(
                1.5,
                1.33,
                std::time::Duration::ZERO,
            )),
        }),
    );
    // An apply's group, registered from its `Close`.
    coll.register_stats(
        1,
        Box::new(crate::runtime_stats_groups::ApplyJoinRuntimeStats {
            snapshot: crate::apply::native::ApplyRuntimeSnapshot::default(),
        }),
    );
    assert_eq!(
        coll.root_runtime_info(1).unwrap(),
        "time:0s, open:0s, close:0s, loops:2, RU:2.83, concurrency:OFF, cache:OFF"
    );
    // No RU details registers nothing visible.
    coll.register_stats(2, Box::new(tidb_execdetails::runtime_stats::RuRuntimeStats::default()));
    assert_eq!(coll.root_runtime_info(2).unwrap_or_default(), "");
}

#[derive(Default)]
struct RecordedExecutorRuntimeStats {
    opens: std::sync::atomic::AtomicUsize,
    nexts: std::sync::atomic::AtomicUsize,
    rows: std::sync::atomic::AtomicI64,
    closes: std::sync::atomic::AtomicUsize,
}

impl tidb_execdetails::runtime_stats::ExecutorRuntimeStats for RecordedExecutorRuntimeStats {
    fn record_open(&self, _elapsed: Duration) {
        self.opens.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    fn record_next(&self, _elapsed: Duration, rows: i64) {
        self.nexts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.rows
            .fetch_add(rows, std::sync::atomic::Ordering::SeqCst);
    }

    fn record_close(&self, _elapsed: Duration) {
        self.closes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[derive(Default)]
struct RecordingExecutorRuntimeStatsSource {
    plan_ids: Mutex<Vec<i64>>,
    stats: Arc<RecordedExecutorRuntimeStats>,
}

impl tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource for RecordingExecutorRuntimeStatsSource {
    fn for_executor(
        &self,
        plan_id: i64,
    ) -> Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStats>> {
        self.plan_ids.lock().unwrap().push(plan_id);
        let stats: Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStats> = self.stats.clone();
        Some(stats)
    }
}

#[test]
fn ordinary_executor_records_runtime_stats_when_collection_is_enabled() {
    let source = Arc::new(RecordingExecutorRuntimeStatsSource::default());
    let source_handle: Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource> = source.clone();
    let ctx =
        crate::StmtContext::for_query().with_executor_runtime_stats_source(Some(source_handle));
    let plan = dual(17, 1);
    let mut executor = build(&plan, &tidb_infoschema_perfschema::mock_catalog(), &ctx).unwrap();

    executor.open().unwrap();
    let mut req = executor.new_chunk();
    executor.next(&mut req).unwrap();
    assert_eq!(req.num_rows(), 1);
    req.reset();
    executor.next(&mut req).unwrap();
    assert_eq!(req.num_rows(), 0);
    executor.close().unwrap();

    assert_eq!(*source.plan_ids.lock().unwrap(), [17]);
    assert_eq!(
        source.stats.opens.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(
        source.stats.nexts.load(std::sync::atomic::Ordering::SeqCst),
        2
    );
    assert_eq!(
        source.stats.rows.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(
        source
            .stats
            .closes
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

#[test]
fn built_executor_checks_sql_killer_before_next() {
    let memory = crate::StatementMemory::default();
    let ctx = crate::StmtContext::for_query_with_memory(memory.clone());
    let mut executor = build(&dual(1, 1), &tidb_infoschema_perfschema::mock_catalog(), &ctx).unwrap();
    executor.open().unwrap();
    memory
        .sql_killer()
        .send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);

    let mut req = executor.new_chunk();
    assert!(matches!(
        executor.next(&mut req),
        Err(crate::ExecError::Killed(_))
    ));
    assert_eq!(req.num_rows(), 0);
    executor.close().unwrap();
}

#[test]
fn metered_executor_records_sql_killer_precheck_failures() {
    let memory = crate::StatementMemory::default();
    let plan = dual(1, 1);
    let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
    let ctx = crate::StmtContext::for_query_with_memory(memory.clone())
        .with_executor_runtime_stats_source(Some(coll.clone()));
    let child = PanickingExec {
        meta: ExecutorMeta::new(empty_schema(), 1, 1, 1),
        panic_at: PanicAt::Close,
    };
    let mut executor = ExecutorBuilder::new(&SessionExtendedInfoSchema::new(), &ctx).meter(&plan, Box::new(child));
    executor.open().unwrap();
    memory
        .sql_killer()
        .send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
    let mut req = executor.new_chunk();
    assert!(matches!(
        executor.next(&mut req),
        Err(crate::ExecError::Killed(_))
    ));

    // Go `exec.Next` records the call before its killer check fails.
    executor.close().ok();
    assert_eq!(basic_stats_of(&coll, 1).loops, 1);
}

struct KillOnNextExec {
    meta: ExecutorMeta,
    memory: crate::StatementMemory,
}

impl Executor for KillOnNextExec {
    fn open(&mut self) -> Result<(), crate::ExecError> {
        Ok(())
    }

    fn next(&mut self, _req: &mut Chunk) -> Result<(), crate::ExecError> {
        self.memory
            .sql_killer()
            .send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
        Ok(())
    }

    fn close(&mut self) -> Result<(), crate::ExecError> {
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

fn checked_executor(child: Box<dyn Executor>, memory: crate::StatementMemory) -> Box<dyn Executor> {
    Box::new(SqlKillerCheckExec {
        child,
        memory: Some(memory),
        runtime_stats: None,
        next_region: None,
        trace: None,
        top_profiling: None,
    })
}

#[test]
fn executor_rechecks_sql_killer_after_next() {
    let memory = crate::StatementMemory::default();
    let child = KillOnNextExec {
        meta: ExecutorMeta::new(empty_schema(), 1, 1, 1),
        memory: memory.clone(),
    };
    let mut executor = checked_executor(Box::new(child), memory);
    executor.open().unwrap();

    let mut req = executor.new_chunk();
    assert!(matches!(
        executor.next(&mut req),
        Err(crate::ExecError::Killed(_))
    ));
    executor.close().unwrap();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PanicAt {
    Open,
    Next,
    Close,
}

struct PanickingExec {
    meta: ExecutorMeta,
    panic_at: PanicAt,
}

impl PanickingExec {
    fn panic_if(&self, point: PanicAt) {
        if self.panic_at == point {
            tidb_goruntime::proc::sleep(Duration::from_millis(1));
            panic!("executor panic at {point:?}");
        }
    }
}

impl Executor for PanickingExec {
    fn open(&mut self) -> Result<(), crate::ExecError> {
        self.panic_if(PanicAt::Open);
        Ok(())
    }

    fn next(&mut self, _req: &mut Chunk) -> Result<(), crate::ExecError> {
        self.panic_if(PanicAt::Next);
        Ok(())
    }

    fn close(&mut self) -> Result<(), crate::ExecError> {
        self.panic_if(PanicAt::Close);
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

#[test]
fn built_executor_recovers_open_next_and_close_panics() {
    let memory = crate::StatementMemory::default();
    let build = |panic_at| {
        checked_executor(
            Box::new(PanickingExec {
                meta: ExecutorMeta::new(empty_schema(), 1, 1, 1),
                panic_at,
            }),
            memory.clone(),
        )
    };

    let mut open = build(PanicAt::Open);
    assert!(matches!(
        open.open(),
        Err(crate::ExecError::Internal(message)) if message == "executor panic at Open"
    ));

    let mut next = build(PanicAt::Next);
    next.open().unwrap();
    let mut req = next.new_chunk();
    assert!(matches!(
        next.next(&mut req),
        Err(crate::ExecError::Internal(message)) if message == "executor panic at Next"
    ));
    next.close().unwrap();

    let mut close = build(PanicAt::Close);
    close.open().unwrap();
    assert!(matches!(
        close.close(),
        Err(crate::ExecError::Internal(message)) if message == "executor panic at Close"
    ));
}

#[test]
fn metered_executor_records_lifecycle_time_when_child_panics() {
    let build = |panic_at| {
        let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
        let ctx = crate::StmtContext::for_query().with_executor_runtime_stats_source(Some(coll.clone()));
        let child = PanickingExec {
            meta: ExecutorMeta::new(empty_schema(), 1, 1, 1),
            panic_at,
        };
        let executor = ExecutorBuilder::new(&SessionExtendedInfoSchema::new(), &ctx).meter(&dual(1, 1), Box::new(child));
        (executor, coll)
    };

    let (mut open, open_coll) = build(PanicAt::Open);
    assert!(open.open().is_err());
    assert!(basic_stats_of(&open_coll, 1).open >= Duration::from_millis(1));

    let (mut next, next_coll) = build(PanicAt::Next);
    next.open().unwrap();
    let mut req = next.new_chunk();
    assert!(next.next(&mut req).is_err());
    let basic = basic_stats_of(&next_coll, 1);
    assert_eq!(basic.loops, 1);
    assert!(basic.time - basic.open >= Duration::from_millis(1), "{basic:?}");

    let (mut close, close_coll) = build(PanicAt::Close);
    close.open().unwrap();
    assert!(close.close().is_err());
    assert!(basic_stats_of(&close_coll, 1).close >= Duration::from_millis(1));
}

fn int_handles(values: &[i64]) -> Vec<TableHandle> {
    values.iter().copied().map(TableHandle::Int).collect()
}

fn int_values(handles: &[TableHandle]) -> Vec<i64> {
    handles
        .iter()
        .map(|handle| handle.int_value().expect("int handle"))
        .collect()
}

#[test]
fn physical_shuffle_builds_worker_receivers_and_reads_each_source_once() {
    use tidb_planner_core_operator_physicalop::PhysicalShuffle;
    let mut projection_base = BasePhysicalPlan::with_id(7, "Projection", 0);
    projection_base.base.set_schema(Some(empty_schema()));
    projection_base.set_children(vec![dual(1, 1)]);
    let projected = PhysicalPlan::Projection(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalProjection {
        base: projection_base,
        ..Default::default()
    }));
    let mut tails = Vec::new();
    for (id, source) in [(5, projected), (6, dual(2, 1))] {
        let mut base = BasePhysicalPlan::with_id(id, "Selection", 0);
        base.set_children(vec![source]);
        tails.push(PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSelection {
            base,
            ..Default::default()
        })));
    }
    let child = union(3, tails);
    let mut base = BasePhysicalPlan::with_id(4, "Shuffle", 0);
    base.set_children(vec![child]);
    let plan = PhysicalPlan::Shuffle(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalShuffle {
        base,
        concurrency: 3,
        tails: vec![5, 6],
        data_sources: vec![7, 2],
        by_item_arrays: vec![vec![], vec![]],
        ..Default::default()
    }));
    let mut plan = tidb_planner::post_optimize::eliminate_physical_projection(plan, &std::collections::BTreeSet::new());
    let ids = tidb_planner_core_base::PlanIdAllocator::new();
    for _ in 0..7 {
        ids.alloc();
    }
    tidb_planner_core_operator_physicalop::shuffle::install_receivers(&mut plan, &ids).unwrap();
    let mut exec = build(&plan, &tidb_infoschema_perfschema::mock_catalog(), &crate::StmtContext::default()).unwrap();
    for _ in 0..2 {
        exec.open().unwrap();
        let mut rows = 0;
        loop {
            let mut chunk = exec.new_chunk();
            exec.next(&mut chunk).unwrap();
            if chunk.num_rows() == 0 {
                break;
            }
            rows += chunk.num_rows();
        }
        exec.close().unwrap();
        assert_eq!(rows, 2);
    }
}

#[test]
fn retained_batch_point_handle_order_matches_go() {
    let mut signed = int_handles(&[5, -3, 1]);
    sort_handles_for_keep_order(&mut signed, false, false);
    assert_eq!(int_values(&signed), vec![-3, 1, 5]);
    sort_handles_for_keep_order(&mut signed, true, false);
    assert_eq!(int_values(&signed), vec![5, 1, -3]);

    let mut unsigned = int_handles(&[-1, 1, i64::MIN]);
    sort_handles_for_keep_order(&mut unsigned, false, true);
    assert_eq!(int_values(&unsigned), vec![1, i64::MIN, -1]);

    let mut common = vec![
        TableHandle::Common(vec![2, 0]),
        TableHandle::Common(vec![1, 9]),
    ];
    sort_handles_for_keep_order(&mut common, false, false);
    assert_eq!(common[0], TableHandle::Common(vec![1, 9]));
}

fn empty_schema() -> Schema {
    Schema::new(Vec::new())
}

/// Go `SetProcessInfo` encodes the brief binary plan before any executor
/// runs, so the process list never shows runtime statistics in it; the
/// deferred encoding renders that start-time text even when read after
/// executors recorded statistics.
#[test]
fn the_start_brief_plan_has_no_runtime_stats_whenever_it_is_read() {
    let plan = dual(7, 1);
    let catalog = tidb_infoschema_perfschema::mock_catalog();
    let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
    let ctx = crate::StmtContext::default().with_executor_runtime_stats_source(Some(coll.clone()));
    let start = tidb_planner::flat_plan::get_brief_binary_plan(&ctx, &plan, &catalog, &[], true);
    let info = crate::explain::process_plan_info_with_brief(&ctx, &plan, &catalog, true);
    // An executor runs before the process list reads the plan.
    coll.get_basic_runtime_stats(7, true)
        .unwrap()
        .record(Duration::from_millis(3), 1);
    let with_stats = tidb_planner::flat_plan::get_brief_binary_plan(&ctx, &plan, &catalog, &[], false);
    assert_ne!(start, with_stats, "the recorded statistics change an encoding made now");
    assert_eq!(&*info.published.brief_binary_plan.get(), start.as_str());
}

fn dual(id: i32, rows: usize) -> PhysicalPlan {
    let mut base = BasePhysicalPlan::with_id(id, "TableDual", 0);
    base.base.set_schema(Some(empty_schema()));
    PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableDual {
        base,
        row_count: rows,
    }))
}

fn union(id: i32, children: Vec<PhysicalPlan>) -> PhysicalPlan {
    let mut base = BasePhysicalPlan::with_id(id, "UnionAll", 0);
    base.base.set_schema(Some(empty_schema()));
    base.set_children(children);
    PhysicalPlan::UnionAll(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalUnionAll { base, mpp: false }))
}

fn cte_table(id: i32, storage_id: i32) -> PhysicalPlan {
    let mut base = BasePhysicalPlan::with_id(id, "CTETable", 0);
    base.base.set_schema(Some(empty_schema()));
    PhysicalPlan::CTETable(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalCTETable {
        base,
        id_for_storage: storage_id,
    }))
}

fn cte(
    id: i32,
    storage_id: i32,
    seed: PhysicalPlan,
    recursive: Option<PhysicalPlan>,
    distinct: bool,
    limit: Option<(u64, u64)>,
) -> PhysicalPlan {
    let mut base = BasePhysicalPlan::with_id(id, "CTE", 0);
    base.base.set_schema(Some(empty_schema()));
    PhysicalPlan::CTE(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalCTE {
        base,
        seed_plan: seed,
        recur_plan: recursive,

        cte_as_name: "r".to_owned(),
        cte_name: "r".to_owned(),

        cte: std::sync::Arc::new(tidb_goruntime::sync::RwLock::new(
            tidb_planner_core_operator_logicalop::cte::CteClass {
                id_for_storage: storage_id,
                is_distinct: distinct,
                has_limit: limit.is_some(),
                limit_beg: limit.map_or(0, |limit| limit.0),
                limit_end: limit.map_or(0, |limit| limit.1),
                ..Default::default()
            },
        )),
    }))
}

fn drain_row_count(mut executor: Box<dyn Executor>) -> Result<usize, crate::ExecError> {
    executor.open()?;
    let mut rows = 0;
    loop {
        let mut output = executor.new_chunk();
        executor.next(&mut output)?;
        if output.num_rows() == 0 {
            break;
        }
        rows += output.num_rows();
    }
    executor.close()?;
    Ok(rows)
}

#[test]
fn physical_cte_uses_the_recursive_delta_and_go_limit_window() {
    let plan = cte(
        3,
        41,
        dual(1, 1),
        Some(cte_table(2, 41)),
        false,
        Some((1, 4)),
    );
    let executor = build(&plan, &tidb_infoschema_perfschema::mock_catalog(), &crate::StmtContext::for_query())
        .expect("build recursive physical CTE");
    assert_eq!(drain_row_count(executor).expect("run recursive CTE"), 3);
}

#[test]
fn cached_physical_union_and_max_one_row_build_directly() {
    let catalog = tidb_infoschema_perfschema::mock_catalog();
    let ctx = crate::StmtContext::default();

    let mut union_executor = build(&union(3, vec![dual(1, 1), dual(2, 1)]), &catalog, &ctx)
        .expect("build cached union");
    union_executor.open().expect("open cached union");
    let mut output = union_executor.new_chunk();
    union_executor.next(&mut output).expect("first union row");
    assert_eq!(output.num_rows(), 1);
    union_executor.next(&mut output).expect("second union row");
    assert_eq!(output.num_rows(), 1);
    union_executor.next(&mut output).expect("union eof");
    assert_eq!(output.num_rows(), 0);

    let union = union(6, vec![dual(4, 1), dual(5, 1)]);
    let mut base = BasePhysicalPlan::with_id(7, "MaxOneRow", 0);
    base.base.set_schema(Some(empty_schema()));
    base.set_children(vec![union]);
    let max_one = PhysicalPlan::MaxOneRow(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalMaxOneRow { base }));
    let mut max_executor = build(&max_one, &catalog, &ctx).expect("build cached max-one-row");
    max_executor.open().expect("open cached max-one-row");
    let error = max_executor
        .next(&mut max_executor.new_chunk())
        .expect_err("two union rows violate MaxOneRow");
    assert!(matches!(
        error,
        crate::ExecError::Mysql(ref error)
            if error.equal(&tidb_exeerrors::ERR_SUBQUERY_MORE_THAN1_ROW)
    ));
}

fn long_column(name: &str, id: i64) -> tidb_table::column::Column {
    tidb_table::column::Column {
        info: tidb_model::GoShared::new(tidb_model::ColumnInfo {
            id: id,
            name: tidb_ast::CiString::new(name.to_owned()),
            field_type: FieldType::new(FieldTypeCode::LongLong),
            version: tidb_model::column::CURR_LATEST_COLUMN_INFO_VERSION,
            state: tidb_model::SchemaState::PUBLIC,
            ..tidb_model::ColumnInfo::default()
        }),
        generated: None,
        default_value: None,
        origin_default: None,
    }
}

fn two_long_schema() -> Schema {
    Schema::new(
        [1, 2]
            .into_iter()
            .enumerate()
            .map(|(index, id)| {
                let mut column = Column::new(id, FieldType::new(FieldTypeCode::LongLong));
                column.id = id;
                column.index = index as i64;
                column
            })
            .collect(),
    )
}

fn table_scan(id: i32, table_id: i64, low: i64, high: i64) -> PhysicalPlan {
    let schema = two_long_schema();
    let mut base = BasePhysicalPlan::with_id(id, "TableScan", 0);
    base.base.set_schema(Some(schema.clone()));
    PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableScan {
        base,
        physical_table_id: table_id,
        tbl_cols: std::sync::Arc::new(schema.columns),
        ranges: vec![tidb_ranger::types::Range {
            low_val: tidb_ranger::types::RangeBound::one(tidb_datatype::Datum::Int(low)),
            high_val: tidb_ranger::types::RangeBound::one(tidb_datatype::Datum::Int(high)),
            collators: tidb_ranger::types::Collators::from_iter([tidb_charset::Collation::Binary]),
            low_exclude: false,
            high_exclude: false,
        }].into(),
        ..PhysicalTableScan::default()
    }))
}


#[test]
fn table_reader_build_records_go_stmtctx_table_access() {
    let table_id = 40;
    let mut catalog = tidb_infoschema_perfschema::mock_catalog();
    catalog.register_kv(
        "reader",
        crate::TableCommon::new(
            table_id,
            vec![long_column("id", 1), long_column("value", 2)],
        ),
    );
    let mut scan = table_scan(1, table_id, 1, 1);
    // Go `ts.Table`, which the reader reads its table through.
    let PhysicalPlan::TableScan(ts) = &mut scan else {
        unreachable!();
    };
    ts.table = Some(catalog.kv_table_by_id(table_id).expect("registered").meta().clone());
    let mut base = BasePhysicalPlan::with_id(2, "TableReader", 0);
    base.base.set_schema(scan.schema().cloned());
    let plan = PhysicalPlan::TableReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableReader {
        base,
        table_plan: Some(scan),
        store_type: tidb_kv::store_type::StoreType::TiKv,
        is_common_handle: false,
        read_req_type: tidb_planner_core_operator_physicalop::physical_table_reader::ReadReqType::Cop,
        plan_part_info: None,
        table_scan_and_partition_infos: Vec::new(),
        exec_memo: Default::default(),
    }));

    let session = crate::SessionMemory::new(-1, crate::OomAction::Cancel, 7);
    let cancellation = session.begin_query_cancellation();
    cancellation.cancel();
    let ctx = crate::StmtContext::for_query_with_memory(session.statement())
        .with_txn_store(Box::new(tidb_store_driver_txn::cluster_storage_test_util::empty_mock_store()));
    let _executor = build(&plan, &catalog, &ctx).expect("build physical table reader");

    // Building the physical table reader is Go's non-empty
    // `StmtCtx.TableIDs`: `doSleep` keeps the kill for the rest of the
    // statement.
    let vars = tidb_expropt::SessionVarsPropReader
        .get_session_vars(&ctx as &dyn tidb_exprctx::Columns)
        .unwrap();
    assert!(vars.stmt_has_table_ids());
    assert!(vars.sql_killer().unwrap().handle_signal().is_some());
}


