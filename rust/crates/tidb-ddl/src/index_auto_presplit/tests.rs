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

//! Go `pkg/ddl/index_auto_presplit_test.go`.

use tidb_gocontext::GoContext as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use tidb_ddl_build::session_pool::ReorgSessionVars;
use tidb_goruntime::sync::Mutex;
use tidb_kv::region_map::RegionStore;
use tidb_model::{IndexArg, IndexArgSplitOpt, ModifyIndexArgs, ReorgType, SchemaState};
use tidb_stats::{ColAndIdxExistenceMap, Column, HistColl, StatsLoadedStatus, Table};

use super::*;
use crate::index_presplit::pre_split_index_regions;

const TEST_TABLE_SQL: &str = "create table t(a bigint, b bigint, index idx(b))";
const TWO_INDEXES_SQL: &str = "create table t(a bigint, b bigint, index idx1(b), index idx2(b, a))";

type ReadColumn = dyn Fn(&Context, i64, &GoShared<ColumnInfo>) -> Result<Option<Column>, MysqlError> + Send + Sync;

/// Go `fakeAutoPreSplitStatsProvider`.
#[derive(Default)]
struct FakeStats {
    stats: Option<Arc<Table>>,
    asked: AtomicUsize,
    reads: AtomicUsize,
    read_column: Option<Box<ReadColumn>>,
}

impl FakeStats {
    fn of(stats: Table) -> Self {
        Self { stats: Some(Arc::new(stats)), ..Self::default() }
    }

    fn reading(
        stats: Table,
        read: impl Fn(&Context, i64, &GoShared<ColumnInfo>) -> Result<Option<Column>, MysqlError> + Send + Sync + 'static,
    ) -> Self {
        Self { read_column: Some(Box::new(read)), ..Self::of(stats) }
    }
}

impl AutoPreSplitStatsProvider for FakeStats {
    fn get_physical_table_stats(&self, _: i64, _: &TableInfo) -> Option<Arc<Table>> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        self.stats.clone()
    }

    fn read_column_distribution_stats(
        &self,
        ctx: &Context,
        physical_table_id: i64,
        col_info: &GoShared<ColumnInfo>,
    ) -> Result<Option<Column>, MysqlError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let read = self.read_column.as_ref().expect("unexpected column stats read");
        read(ctx, physical_table_id, col_info)
    }
}

type Split = dyn Fn(&Context, usize) -> (Vec<u64>, Option<String>) + Send + Sync;

/// Go `fakeAutoPreSplitStore`: `split` gets the call's number, from 1.
struct FakeStore {
    calls: AtomicUsize,
    split: Box<Split>,
}

impl std::fmt::Debug for FakeStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FakeStore")
    }
}

impl FakeStore {
    fn new(split: impl Fn(&Context, usize) -> (Vec<u64>, Option<String>) + Send + Sync + 'static) -> Self {
        Self { calls: AtomicUsize::new(0), split: Box::new(split) }
    }

    fn ok() -> Self {
        Self::new(|_, _| (vec![1, 2, 3], None))
    }
}

impl RegionStore for FakeStore {
    fn split_regions(&self, ctx: &Context, _: Vec<Vec<u8>>, scatter: bool, group: Option<i64>) -> (Vec<u64>, Option<String>) {
        assert!(scatter);
        assert_eq!(group, Some(100));
        (self.split)(ctx, self.calls.fetch_add(1, Ordering::SeqCst) + 1)
    }
    fn wait_scatter_region_finish(&self, _: &Context, _: u64, _: i64) -> Result<(), String> {
        Ok(())
    }
    fn check_region_in_scattering(&self, _: u64) -> Result<bool, String> {
        Ok(false)
    }
    fn load_regions_in_key_range(&self, _: &[u8], _: &[u8]) -> Result<Vec<tidb_kv::region_map::RegionMeta>, String> {
        Ok(Vec::new())
    }
}

/// Go `newAutoPreSplitTestConfig`.
fn test_config() -> AutoPreSplitConfig {
    AutoPreSplitConfig {
        min_table_rows: 10,
        stats_load_timeout: Duration::from_secs(60),
        min_stats_healthy: 80,
        boundary_ratio_step: 0.2,
    }
}

/// Go `buildAutoPreSplitTestTableInfoFromSQL`.
fn table_info(create_sql: &str) -> TableInfo {
    let tidb_ast::Stmt::Ddl(ddl) = tidb_parser::parse(create_sql).expect("CREATE TABLE parses") else {
        panic!("not DDL: {create_sql}")
    };
    let tidb_ast::DdlStmt::CreateTable(ref create) = *ddl else { panic!("not CREATE TABLE: {create_sql}") };
    let mut info = tidb_ddl_build::create_table::build_table_info_with_stmt(
        &tidb_metabuild::Context::default(),
        create,
        None,
        "test",
        "utf8mb4",
        "utf8mb4_bin",
        None,
        false,
    )
    .expect("CREATE TABLE builds");
    info.id = 100;
    info
}

fn index(info: &TableInfo, at: usize) -> IndexInfo {
    info.indices.get(at).expect("the index").read().clone()
}

fn column_b(info: &TableInfo) -> GoShared<ColumnInfo> {
    info.columns.get(1).expect("column b")
}

/// Go `buildAutoPreSplitTestStats`'s column with `buildAutoPreSplitTopN`'s
/// TopN and `setAutoPreSplitTestHistogram`'s histogram.
fn column(
    col_info: &GoShared<ColumnInfo>,
    top_n: Option<TopN>,
    null_count: i64,
    bounds: Vec<(Datum, i64)>,
) -> Column {
    let (id, field_type) = {
        let info = col_info.read();
        (info.id, info.field_type.clone())
    };
    let mut histogram = Histogram::new(id, bounds.len() as i64, null_count, 1, &field_type, bounds.len(), 0);
    let mut cumulative = 0;
    for (bound, delta) in bounds {
        cumulative += delta;
        histogram.append_bucket(bound.clone(), bound, cumulative, delta);
    }
    Column {
        cmsketch: None,
        top_n,
        fm_sketch: None,
        info: Some(col_info.clone()),
        histogram,
        stats_loaded_status: StatsLoadedStatus::full_load(),
        physical_id: 100,
        stats_version: tidb_stats::stats_version::VERSION_2,
        is_handle: false,
    }
}

/// Go `buildAutoPreSplitTestStats`.
fn stats(row_count: i64, modify_count: i64, column: Column) -> Table {
    let id = column.info.as_ref().expect("the column's info").read().id;
    let mut existence = ColAndIdxExistenceMap::new_without_size();
    existence.insert_column(id, true);
    let hist_coll = HistColl::new(100, row_count, modify_count, 1, 0);
    hist_coll.set_column(id, column);
    Table {
        existence_map: Some(Arc::new(tidb_goruntime::sync::RwLock::new(existence))),
        hist_coll,
        version: 1,
        last_analyze_version: 1,
        ..Table::default()
    }
}

/// The column's statistics as the cache keeps them once evicted.
fn evicted(info: &TableInfo) -> Table {
    let mut column = column(&column_b(info), None, 0, Vec::new());
    column.stats_loaded_status = StatsLoadedStatus::all_evicted();
    stats(100, 0, column)
}

fn encode(zone: &SessionTimeZone, datum: Datum) -> Vec<u8> {
    tidb_codec::Encoder::new(tidb_datatype::new_collation_enabled())
        .encode_key_in_timezone(zone, &[datum])
        .expect("the value encodes")
}

fn top_n(values: impl IntoIterator<Item = (Datum, u64)>) -> TopN {
    let mut top_n = TopN::new(0);
    for (value, count) in values {
        top_n.append(&encode(SessionTimeZone::utc_ref(), value), count);
    }
    top_n.sort();
    top_n
}

fn ints(values: &[(i64, u64)]) -> TopN {
    top_n(values.iter().map(|&(value, count)| (Datum::Int(value), count)))
}

fn int_bounds(values: &[(i64, i64)]) -> Vec<(Datum, i64)> {
    values.iter().map(|&(value, delta)| (Datum::Int(value), delta)).collect()
}

/// Go `hotStatsTbl`'s column.
fn hot_column(info: &TableInfo) -> Column {
    column(&column_b(info), Some(ints(&[(20, 50), (30, 40)])), 0, int_bounds(&[(40, 10)]))
}

struct Session {
    expr_ctx: tidb_sessionctx::StmtContext,
    zone: SessionTimeZone,
}

impl Session {
    fn new(zone: SessionTimeZone) -> Self {
        let expr_ctx = tidb_ddl_build::table_info_build::default_ddl_statement_context()
            .with_lazy_clock(None, zone.clone())
            .for_reorg();
        Self { expr_ctx, zone }
    }

    fn utc() -> Self {
        Self::new(SessionTimeZone::utc())
    }

    fn planner<'a>(
        &'a self,
        provider: Option<&'a FakeStats>,
        tbl_info: &'a TableInfo,
        cfg: &'a AutoPreSplitConfig,
    ) -> AutoPreSplitPlanner<'a> {
        AutoPreSplitPlanner {
            stats_provider: provider.map(|provider| provider as _),
            tbl_info,
            expr_ctx: &self.expr_ctx,
            zone: &self.zone,
            cfg,
        }
    }

    /// Go `planAutoPreSplitWithCache` with a cache of its own.
    fn plan(
        &self,
        provider: Option<&FakeStats>,
        info: &TableInfo,
        cfg: &AutoPreSplitConfig,
    ) -> Result<AutoPreSplitPlan, String> {
        self.planner(provider, info, cfg)
            .plan(&Context::background(), &index(info, 0), &mut HashMap::new())
            .map_err(|error| error.to_string())
    }
}

fn planned(plan: Result<AutoPreSplitPlan, String>) -> Vec<Vec<u8>> {
    match plan {
        Ok(AutoPreSplitPlan::Planned(keys)) => keys,
        other => panic!("not planned: {other:?}"),
    }
}

/// Go `splitKeyFirstValuesForIndex`.
fn first_values(keys: &[Vec<u8>], index_id: i64) -> Vec<String> {
    keys.iter()
        .filter_map(|key| tidb_tablecodec::table_key::decode_index_key(key).ok())
        .filter(|(_, id, values)| *id == index_id && !values.is_empty())
        .map(|(_, _, values)| values[0].clone())
        .collect()
}

/// Go `countSplitKeysForIndex`.
fn count_keys(keys: &[Vec<u8>], index_id: i64) -> usize {
    keys.iter().filter(|key| tidb_tablecodec::table_key::decode_index_id(key) == Ok(index_id)).count()
}

/// Go `TestPlanAutoPreSplitIndexRegionsTopN`.
#[test]
fn test_plan_auto_pre_split_index_regions_top_n() {
    let session = Session::utc();
    let info = table_info(TEST_TABLE_SQL);
    let col = column_b(&info);
    let idx_id = index(&info, 0).id;
    let cfg = test_config();
    let five_buckets = || int_bounds(&[(20, 10), (40, 10), (60, 10), (80, 10), (100, 10)]);
    let three = || Some(ints(&[(10, 25), (50, 14), (90, 11)]));

    // NULL, whose decoded value is empty, comes first.
    let provider = FakeStats::of(stats(100, 0, column(&col, three(), 25, five_buckets())));
    let keys = planned(session.plan(Some(&provider), &info, &cfg));
    assert_eq!(first_values(&keys, idx_id), ["", "10", "50", "80"]);

    // All cached TopN entries are used.
    let many = ints(&(1..=1000).map(|value| (value, value as u64)).collect::<Vec<_>>());
    let values = session.planner(None, &info, &cfg).build_auto_pre_split_top_n_values(&many, &col.read()).unwrap();
    assert_eq!(values.iter().map(|value| value.value.clone()).collect::<Vec<_>>(), (1..=1000).map(Datum::Int).collect::<Vec<_>>());

    // Evicted statistics are read once, within the load timeout.
    let loaded = column(&col, three(), 0, five_buckets());
    let provider = FakeStats::reading(evicted(&info), move |ctx, physical_id, col_info| {
        let left = ctx.deadline().expect("a deadline").saturating_duration_since(Instant::now());
        assert!(left > Duration::from_secs(59) && left <= Duration::from_secs(60), "{left:?}");
        assert_eq!((physical_id, col_info.read().id), (100, loaded.info.as_ref().unwrap().read().id));
        Ok(Some(loaded.clone()))
    });
    let keys = planned(session.plan(Some(&provider), &info, &cfg));
    assert_eq!(first_values(&keys, idx_id), ["10", "40", "60", "90"]);
    assert_eq!(provider.reads.load(Ordering::SeqCst), 1);

    // The load's own timeout.
    let timeout = AutoPreSplitConfig { stats_load_timeout: Duration::from_millis(10), ..test_config() };
    let provider = FakeStats::reading(evicted(&info), |ctx, _, _| {
        let _ = ctx.done().recv();
        Err(MysqlError::unknown(ctx.err().expect("the deadline passed").to_string()))
    });
    let error = session.plan(Some(&provider), &info, &timeout).unwrap_err();
    assert!(error.contains("failed to read leading column statistics from storage: context deadline exceeded"), "{error}");
    assert_eq!(get_auto_pre_split_config().stats_load_timeout, Duration::from_secs(30));

    // One value that crosses several thresholds comes once.
    let provider =
        FakeStats::of(stats(100, 0, column(&col, Some(ints(&[(10, 60)])), 0, int_bounds(&[(20, 20), (40, 20)]))));
    assert_eq!(first_values(&planned(session.plan(Some(&provider), &info, &cfg)), idx_id), ["10", "20"]);

    // Equal TopN and histogram values are one.
    let provider =
        FakeStats::of(stats(40, 0, column(&col, Some(ints(&[(10, 15)])), 0, int_bounds(&[(10, 5), (20, 20)]))));
    let half = AutoPreSplitConfig { boundary_ratio_step: 0.5, ..test_config() };
    assert_eq!(first_values(&planned(session.plan(Some(&provider), &info, &half)), idx_id), ["10"]);

    // The ratio step decides how many boundaries there are.
    for (step, expected) in [(0.02, 49), (0.05, 19), (1.0, 0)] {
        let planner = session.planner(None, &info, &cfg);
        let values = (1..=100).map(|value| planner.new_value(Datum::Int(value), 1, &col.read()).unwrap()).collect();
        assert_eq!(sample_auto_pre_split_values(values, 100, step).len(), expected, "{step}");
    }

    // A failed load stops the planning.
    let provider = FakeStats::reading(evicted(&info), |_, _, _| Err(MysqlError::unknown("TopN unavailable")));
    let error = session.plan(Some(&provider), &info, &cfg).unwrap_err();
    assert!(error.contains("TopN unavailable"), "{error}");

    // Version 1 statistics are not used.
    let mut old = column(&col, None, 0, Vec::new());
    old.stats_version = 1;
    let provider = FakeStats::of(stats(100, 0, old));
    assert_eq!(
        session.plan(Some(&provider), &info, &cfg),
        Ok(AutoPreSplitPlan::Skipped("leading column stats version 1 is not Analyze V2".into()))
    );
}

/// Go "timestamp TopN and Histogram values in the session time zone are
/// merged".
#[test]
fn timestamp_values_merge_in_the_session_time_zone() {
    let zone = SessionTimeZone::Fixed { name: "+05".into(), offset_secs: 5 * 60 * 60 };
    let session = Session::new(zone.clone());
    let info = table_info("create table t(a bigint, b timestamp, index idx(b))");
    let col = column_b(&info);
    let cfg = test_config();
    let time = |text: &str| {
        let kind = tidb_datatype::TimeType::Timestamp;
        let parsed = tidb_datatype::parse_time(text, kind, 0, false, false, false, &chrono::Utc);
        Datum::Time(parsed.expect("a timestamp").time)
    };
    let encoded = encode(&zone, time("2026-01-01 15:00:00"));
    let mut top_n = TopN::new(1);
    top_n.append(&encoded, 15);
    let loaded = column(&col, None, 0, vec![(time("2026-01-01 10:00:00"), 20)]);

    let planner = session.planner(None, &info, &cfg);
    let mut values = planner.build_auto_pre_split_top_n_values(&top_n, &col.read()).unwrap();
    let from_histogram = planner.build_auto_pre_split_histogram_values(&loaded.histogram, &col.read()).unwrap();
    assert_eq!(from_histogram[0].encoded, encoded);
    values.extend(from_histogram);
    let (merged, total) = merge_auto_pre_split_values(values);
    assert_eq!((merged.len(), total), (1, 35));
}

/// Go's string cases: TopN values and histogram bounds are comparison bytes
/// already, and give the keys the strings themselves give.
#[test]
fn string_statistics_keep_their_comparison_bytes() {
    let session = Session::utc();
    for collation in ["utf8mb4_general_ci", "utf8mb4_bin"] {
        let info = table_info(&format!(
            "create table t(a bigint, b varchar(32) collate {collation}, index idx(b))"
        ));
        let col = column_b(&info);
        let field_type = col.read().field_type.clone();
        let key_bytes = |text: &str| Datum::Bytes(tidb_codec::convert_by_collation_string(text, &field_type));
        let expected = |values: &[&str]| {
            let rows: Vec<Vec<Datum>> = values
                .iter()
                .map(|value| {
                    vec![Datum::new_collation_string_datum(*value, field_type.collation())]
                })
                .collect();
            let mut keys = crate::index_presplit::get_split_idx_keys_from_value_list(
                &info,
                &index(&info, 0),
                &rows,
                SessionTimeZone::utc_ref(),
            )
            .unwrap();
            keys.sort_unstable();
            keys.dedup();
            keys
        };

        let cfg = AutoPreSplitConfig { boundary_ratio_step: 0.4, ..test_config() };
        let values = top_n([(key_bytes("A"), 50), (key_bytes("B"), 40)]);
        let weighted = session.planner(None, &info, &cfg).build_auto_pre_split_top_n_values(&values, &col.read()).unwrap();
        assert!(matches!(weighted[0].value, Datum::Bytes(_)));
        let provider = FakeStats::of(stats(90, 0, column(&col, Some(values), 0, Vec::new())));
        assert_eq!(planned(session.plan(Some(&provider), &info, &cfg)), expected(&["A", "B"]), "{collation}");

        let cfg = AutoPreSplitConfig { boundary_ratio_step: 0.5, ..test_config() };
        let bounds = vec![(key_bytes("aa"), 50), (key_bytes("bb"), 50)];
        let provider = FakeStats::of(stats(100, 0, column(&col, None, 0, bounds)));
        assert_eq!(planned(session.plan(Some(&provider), &info, &cfg)), expected(&["aa"]), "{collation}");
    }
}

/// Go `TestPlanAutoPreSplitIndexRegionsSkipUnreliableStats`.
#[test]
fn test_plan_auto_pre_split_index_regions_skip_unreliable_stats() {
    let session = Session::utc();
    let cfg = test_config();
    let info = table_info(TEST_TABLE_SQL);
    let col = column_b(&info);
    let empty = || column(&col, None, 0, Vec::new());
    let mut pseudo = stats(100, 0, empty());
    pseudo.hist_coll.pseudo = true;
    let outdated = stats(100, 80, column(&col, None, 0, int_bounds(&[(100, 100)])));
    let prefix = table_info("create table t(a bigint, b varchar(32) collate utf8mb4_general_ci, index idx(b(3)))");
    let prefix_stats = stats(100, 0, column(&column_b(&prefix), None, 0, Vec::new()));
    let partitioned =
        table_info("create table t(a bigint, b bigint, index idx(b)) partition by hash(a) partitions 2");
    let partial = table_info("create table t(a bigint, b bigint, index idx(b) where a = 1)");
    for (provider, info, reason) in [
        (Some(FakeStats::default()), &info, "stats health unavailable"),
        (Some(FakeStats::of(pseudo)), &info, "stats health unavailable"),
        (Some(FakeStats::of(outdated)), &info, "stats health 19 below threshold 80"),
        (Some(FakeStats::of(stats(5, 0, empty()))), &info, "row count 5 below threshold 10"),
        (None, &partitioned, "partitioned table"),
        (None, &partial, "partial index"),
        (Some(FakeStats::of(prefix_stats)), &prefix, "leading string column uses prefix index"),
    ] {
        assert_eq!(
            session.plan(provider.as_ref(), info, &cfg),
            Ok(AutoPreSplitPlan::Skipped(reason.to_owned()))
        );
    }
}

fn auto_arg() -> IndexArg {
    IndexArg { auto_pre_split: true, ..IndexArg::default() }
}

fn manual_arg() -> IndexArg {
    let split = IndexArgSplitOpt { num: 4, ..IndexArgSplitOpt::default() };
    IndexArg { split_opt: Some(GoShared::new(split)), ..IndexArg::default() }
}

/// Go `preSplitIndexRegions` over every index of the table, with the keys
/// each one handed to `beforePresplitIndex`.
struct Runner {
    captured: Arc<Mutex<Vec<Vec<u8>>>>,
    _point: tidb_failpoint::Guard,
}

impl Runner {
    fn new() -> Self {
        let captured = Arc::new(Mutex::new(Vec::new()));
        let keys = Arc::clone(&captured);
        let point = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/beforePresplitIndex",
            move |split_keys| {
                let split_keys = split_keys.downcast_mut::<Vec<Vec<u8>>>().expect("the split keys");
                keys.lock().unwrap().extend(split_keys.iter().cloned());
            },
        );
        Self { captured, _point: point }
    }

    fn run(
        &self,
        ctx: &Context,
        store: Option<&FakeStore>,
        info: &TableInfo,
        args: Vec<IndexArg>,
        provider: Option<&FakeStats>,
    ) -> (Result<(), DdlPlanError>, Vec<Vec<u8>>) {
        self.captured.lock().unwrap().clear();
        let indexes: Vec<GoShared<IndexInfo>> = info.indices.iter_deref().collect();
        let result = pre_split_index_regions(
            ctx,
            store.map(|store| store as _),
            info,
            &indexes,
            ReorgType::NONE,
            &ModifyIndexArgs { index_args: args.into(), ..ModifyIndexArgs::default() },
            &ReorgSessionVars { sql_mode: 0, time_zone: SessionTimeZone::utc() },
            Duration::from_secs(1),
            provider.map(|provider| provider as _),
        );
        (result, self.captured.lock().unwrap().clone())
    }
}

fn paused(job_id: i64) -> MysqlError {
    MysqlError::from_terror(&tidb_dbterror::ERR_PAUSED_DDL_JOB.gen_with_stack_by_args(&[job_id.into()]))
}

/// Cancels the job's context with `cause` once the split has started.
fn canceling_store(cause: MysqlError) -> (Context, FakeStore) {
    let (ctx, cancel) = Context::with_cancel_cause(&Context::background());
    let store = FakeStore::new(move |split_ctx, _| {
        cancel.cancel(Some(Arc::new(cause.clone())));
        let _ = split_ctx.done().recv();
        (Vec::new(), Some(split_ctx.err().expect("the split ended").to_string()))
    });
    (ctx, store)
}

/// Go `TestAutoPreSplitIndexRegionsGateAndManualOverride`.
#[test]
fn test_auto_pre_split_index_regions_gate_and_manual_override() {
    let background = Context::background();
    let runner = Runner::new();
    let info = table_info(TEST_TABLE_SQL);
    let idx_id = index(&info, 0).id;

    // Without AUTO nothing asks for statistics.
    let hot = FakeStats::of(stats(100, 0, hot_column(&info)));
    let (result, keys) = runner.run(&background, None, &info, vec![IndexArg::default()], Some(&hot));
    assert!(result.is_ok() && keys.is_empty() && hot.asked.load(Ordering::SeqCst) == 0);

    let _config =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockAutoPresplitConfig", "return(25)");

    // A bad TopN value, or a failed load, only skips AUTO.
    let mut bad = TopN::new(1);
    bad.append(&[0xff], 50);
    let provider = FakeStats::of(stats(100, 0, column(&column_b(&info), Some(bad), 0, Vec::new())));
    let (result, keys) = runner.run(&background, Some(&FakeStore::ok()), &info, vec![auto_arg()], Some(&provider));
    assert!(result.is_ok() && keys.is_empty());

    let two = table_info(TWO_INDEXES_SQL);
    let both = || vec![auto_arg(), auto_arg()];
    let provider = FakeStats::reading(evicted(&two), |_, _, _| Err(MysqlError::unknown("statistics unavailable")));
    let (result, keys) = runner.run(&background, Some(&FakeStore::ok()), &two, both(), Some(&provider));
    assert!(result.is_ok() && keys.is_empty());
    assert_eq!(provider.reads.load(Ordering::SeqCst), 1, "the failure is kept for the second index");

    // Two indexes with one leading column take one read of its statistics.
    let loaded = hot_column(&two);
    let provider = FakeStats::reading(evicted(&two), move |_, _, _| Ok(Some(loaded.clone())));
    for reads in 1..=2 {
        let (result, keys) = runner.run(&background, Some(&FakeStore::ok()), &two, both(), Some(&provider));
        assert!(result.is_ok());
        for at in 0..2 {
            assert_eq!(first_values(&keys, index(&two, at).id), ["20", "30", "40"]);
        }
        assert_eq!(provider.reads.load(Ordering::SeqCst), reads);
    }

    // A split's own outcome does not stop the job.
    let failing = || FakeStore::new(|_, _| (vec![1], Some("context deadline exceeded".into())));
    for store in [FakeStore::ok(), failing()] {
        let (result, keys) = runner.run(&background, Some(&store), &info, vec![auto_arg()], Some(&hot));
        assert!(result.is_ok());
        assert_eq!(count_keys(&keys, idx_id), 3);
    }

    // A store that cannot split: nothing is planned, for either kind.
    let untouched = FakeStats::of(stats(100, 0, hot_column(&info)));
    let (result, keys) = runner.run(&background, None, &info, vec![auto_arg()], Some(&untouched));
    assert!(result.is_ok() && keys.is_empty() && untouched.asked.load(Ordering::SeqCst) == 0);
    let too_many = IndexArgSplitOpt {
        value_lists: vec![vec!["1".to_owned(), "2".to_owned()].into()].into(),
        ..IndexArgSplitOpt::default()
    };
    let too_many = IndexArg { split_opt: Some(GoShared::new(too_many)), ..IndexArg::default() };
    assert!(runner.run(&background, None, &info, vec![too_many], None).0.is_ok());

    // A manual split is strict, and its keys are its own.
    let (result, keys) = runner.run(&background, None, &info, vec![manual_arg()], Some(&hot));
    assert!(result.is_ok() && keys.is_empty());
    let (result, keys) = runner.run(&background, Some(&FakeStore::ok()), &info, vec![manual_arg()], Some(&hot));
    assert!(result.is_ok());
    assert_eq!(count_keys(&keys, idx_id), 3);
    let _logs = tidb_logutil::global_logger_test_guard();
    let (logger, logs) = tidb_logutil::observer::new(tidb_log::Level::Error);
    let _restore = tidb_log::replace_globals(logger);
    let error = runner.run(&background, Some(&failing()), &info, vec![manual_arg()], Some(&hot)).0.unwrap_err();
    assert!(error.to_string().contains("context deadline exceeded"), "{error}");
    let failures = logs.filter_message("split table index region failed");
    assert_eq!(failures.len(), 1);
    let fields = format!("{:?}", failures[0]);
    assert!(fields.contains("\"t\"") && fields.contains("\"idx\""), "{fields}");
}

/// ADD INDEX splits before its first state change: the index, and the hidden
/// column of an expression index, are still in `StateNone`, which Go
/// `tables.NewIndex` takes and `tables.TableFromMeta` refuses.
#[test]
fn an_index_being_added_is_split() {
    let runner = Runner::new();
    let info = table_info(TEST_TABLE_SQL);
    let split = |values: IndexArgSplitOpt| IndexArg { split_opt: Some(GoShared::new(values)), ..IndexArg::default() };
    let args = || {
        [
            split(IndexArgSplitOpt {
                lower: vec!["1".to_owned()].into(),
                upper: vec!["100".to_owned()].into(),
                num: 3,
                ..IndexArgSplitOpt::default()
            }),
            split(IndexArgSplitOpt {
                value_lists: vec![vec!["10".to_owned()].into(), vec!["20".to_owned()].into()].into(),
                ..IndexArgSplitOpt::default()
            }),
        ]
    };
    let split_keys = || {
        args().map(|arg| {
            let (result, keys) =
                runner.run(&Context::background(), Some(&FakeStore::ok()), &info, vec![arg], None);
            result.expect("the index is split");
            keys
        })
    };
    let public = split_keys();
    assert!(public.iter().all(|keys| keys.len() == 3), "{public:?}");
    info.indices.iter_deref().next().unwrap().write().state = SchemaState::NONE;
    assert_eq!(split_keys(), public);
    let column = column_b(&info);
    column.write().state = SchemaState::NONE;
    column.write().hidden = true;
    assert_eq!(split_keys(), public);
}

/// Go "boundary planning failure is cached" and "boundary planning skip
/// reason is cached": the first index's outcome holds for the second, even
/// when the statistics change in between.
#[test]
fn boundary_outcomes_are_cached() {
    let session = Session::utc();
    let cfg = test_config();
    let info = table_info(TWO_INDEXES_SQL);
    let col = column_b(&info);
    let good = FakeStats::of(stats(100, 0, column(&col, Some(ints(&[(20, 50), (30, 50)])), 0, Vec::new())));
    let mut bad = TopN::new(1);
    bad.append(&[0xff], 50);
    let mut old = column(&col, None, 0, Vec::new());
    old.stats_version = 1;
    for first in [column(&col, Some(bad), 0, Vec::new()), old] {
        let first = FakeStats::of(stats(100, 0, first));
        let mut cache = HashMap::new();
        let mut plan = |provider: &FakeStats, at: usize| {
            session
                .planner(Some(provider), &info, &cfg)
                .plan(&Context::background(), &index(&info, at), &mut cache)
                .map_err(|error| error.to_string())
        };
        let outcome = plan(&first, 0);
        assert!(!matches!(outcome, Ok(AutoPreSplitPlan::Planned(_))), "{outcome:?}");
        assert_eq!(plan(&good, 1), outcome);
    }
    planned(session.plan(Some(&good), &info, &cfg));
}

/// Go "manual work consumes shared AUTO deadline".
#[test]
fn manual_work_consumes_the_shared_auto_deadline() {
    let _config =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockAutoPresplitConfig", "return(25)");
    let _timeout = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockAutoPresplitStatsLoadTimeout",
        "return(100)",
    );
    let info = table_info(
        "create table t(a bigint, b bigint, index idx_manual(a), index idx_auto1(b), index idx_auto2(b, a))",
    );
    let provider = FakeStats::of(stats(100, 0, hot_column(&info)));
    let first_auto_deadline = Mutex::new(None);
    let store = FakeStore::new(move |ctx, call| {
        let deadline = ctx.deadline().expect("a deadline");
        let left = deadline.saturating_duration_since(Instant::now());
        match call {
            1 => {}
            2 => {
                *first_auto_deadline.lock().unwrap() = Some(deadline);
                assert!(left < Duration::from_millis(900), "{left:?}");
            }
            _ => {
                assert_eq!(*first_auto_deadline.lock().unwrap(), Some(deadline));
                assert!(left < Duration::from_millis(600), "{left:?}");
                return (Vec::new(), None);
            }
        }
        let ended = ctx.sleep(Duration::from_millis(300));
        (Vec::new(), ended.then(|| "the split's context ended".to_owned()))
    });
    let args = vec![manual_arg(), auto_arg(), auto_arg()];
    Runner::new().run(&Context::background(), Some(&store), &info, args, Some(&provider)).0.unwrap();
    assert_eq!(store.calls.load(Ordering::SeqCst), 3);
}

/// Go's cancellation cases: a cancelled or paused job ends the step with its
/// own cause, whatever the split or the load then said.
#[test]
fn a_paused_job_stops_with_its_cause() {
    let _config =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockAutoPresplitConfig", "return(25)");
    let runner = Runner::new();
    let info = table_info(TEST_TABLE_SQL);
    let hot = FakeStats::of(stats(100, 0, hot_column(&info)));
    let canceled = MysqlError::from_terror(&tidb_dbterror::ERR_CANCELLED_DDL_JOB);
    for (cause, arg) in [(canceled, auto_arg()), (paused(1), auto_arg()), (paused(3), manual_arg())] {
        let (ctx, store) = canceling_store(cause.clone());
        let error = runner.run(&ctx, Some(&store), &info, vec![arg], Some(&hot)).0.unwrap_err();
        assert_eq!(error.to_string(), DdlPlanError::from_mysql_error(cause).to_string());
    }

    // A store that cannot split still reports the pause.
    let (ctx, cancel) = Context::with_cancel_cause(&Context::background());
    cancel.cancel(Some(Arc::new(paused(4))));
    let error = runner.run(&ctx, None, &info, vec![auto_arg()], Some(&hot)).0.unwrap_err();
    assert_eq!(error.to_string(), DdlPlanError::from_mysql_error(paused(4)).to_string());

    // The pause comes while the statistics load.
    let (ctx, cancel) = Context::with_cancel_cause(&Context::background());
    let provider = FakeStats::reading(evicted(&info), move |load_ctx, _, _| {
        cancel.cancel(Some(Arc::new(paused(2))));
        let _ = load_ctx.done().recv();
        Err(MysqlError::unknown(load_ctx.err().expect("the load ended").to_string()))
    });
    let error = runner.run(&ctx, Some(&FakeStore::ok()), &info, vec![auto_arg()], Some(&provider)).0.unwrap_err();
    assert_eq!(error.to_string(), DdlPlanError::from_mysql_error(paused(2)).to_string());
}
