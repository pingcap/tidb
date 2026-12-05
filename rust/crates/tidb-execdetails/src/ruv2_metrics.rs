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

//! Go `pkg/util/execdetails` `ruv2_metrics.go`: the live
//! statement-level `RUV2Metrics` container with its mutation/accessor surface
//! (`NewRUV2Metrics`, `SetBypass`/`Bypass`, every `Add*` counter method, every
//! getter, `IsZero`, `Clone`, `Merge`, `CalculateRUValues`, `TotalRU`), the
//! ingest functions (`UpdateRUV2MetricsFromRUV2`, `applyRawCounters`,
//! `SyncRUV2MetricsFromRUDetails`, `UpdateRUV2MetricsFromCommitDetails`), the
//! hot-path recorder (`ExecutorMetricRecorder`, `ResolveExecutorMetric`,
//! `execL1Kind`/`execL1KindForLabel`), the internal counter structures
//! (`ruv2ExecutorL1Counter`, `ruv2ExtraLabelCounter`, `ruv2MetricsExtra` and
//! their add/snapshot/sum/clone helpers), and the formatting entry points
//! (`FormatRUV2Summary`, `FormatRUV2Total`, `FormatRUV2Metrics`), plus
//! `runtime_stats.go`'s `RURuntimeStats` ([`RuRuntimeStats`]), which wraps
//! these metrics with `RUDetails` for EXPLAIN ANALYZE.
//!
//! [`RUV2Weights`] and the live metrics container are owned together here, as
//! they are in Go. Formatting snapshots the live atomics into local values in
//! one pass; there is no separate public snapshot API.
//!
//! Runtime mappings:
//! - `kvrpcpb.RUV2`, `kvrpcpb.ExecutorInputs`, and client-go `util.RUDetails`
//!   use the workspace's generated kvproto and canonical `tikv-client`
//!   implementations.
//! - Go context values use `tikv_client::TraceContext`; the lifecycle and
//!   lookup entry points live in the consuming execdetails module.
//! - Concurrency mapping: Go `atomic.Bool`/`atomic.AddInt64` become
//!   [`AtomicBool`]/[`AtomicI64`] with `Ordering::Relaxed` — the counters are
//!   commutative adds and independent loads, so no cross-field ordering is
//!   needed; Go's lazily CAS-allocated `atomic.Pointer[ruv2MetricsExtra]`
//!   becomes a [`OnceLock`]; Go's `sync.Map` of `*int64` label counters
//!   flattens into a `Mutex<BTreeMap<String, i64>>` (sorted iteration matches
//!   Go's sort-before-render).
//! - Go nil-receiver methods and nil-argument functions become free functions
//!   over `Option<&RUV2Metrics>` ([`total_ru`], [`update_ruv_2_metrics_from_ruv_2`],
//!   [`sync_ruv_2_metrics_from_ru_details`],
//!   [`update_ruv_2_metrics_from_commit_details`], [`format_ruv_2_summary`]);
//!   Go `Clone` (nil returns nil) becomes `impl Clone` on the non-nil case.
//! - Test narrowings: Go `defaultRUV2WeightsForTest` reads
//!   `config.DefaultRUV2Config()`; its weight values are copied here as exact
//!   literals. The Go subtest "known executor labels avoid per statement map
//!   allocations" (`testing.AllocsPerRun`) is not portable and is skipped.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{LazyLock, Mutex, OnceLock};

use prometheus::core::Collector;
use prometheus::{Counter, CounterVec, Opts};

pub use tikv_client::proto::kvrpcpb::{ExecutorInputs, Ruv2};
pub use tikv_client::RuDetails;

use std::fmt::Write as _;
use tikv_client::util::CommitDetails;

/// Go `RUV2Weights`: per-counter weights used by RU v2 accounting.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct RUV2Weights {
    /// Go `RUV2Weights.RUScale`.
    pub ru_scale: f64,
    /// Go `RUV2Weights.ResultChunkCells`.
    pub result_chunk_cells: f64,
    /// Go `RUV2Weights.ExecutorL1`.
    pub executor_l1: f64,
    /// Go `RUV2Weights.ExecutorL2`.
    pub executor_l2: f64,
    /// Go `RUV2Weights.ExecutorL3`.
    pub executor_l3: f64,
    /// Go `RUV2Weights.ExecutorL5InsertRows`.
    pub executor_l5_insert_rows: f64,
    /// Go `RUV2Weights.PlanCnt`.
    pub plan_cnt: f64,
    /// Go `RUV2Weights.PlanDeriveStatsPaths`.
    pub plan_derive_stats_paths: f64,
    /// Go `RUV2Weights.ResourceManagerReadCnt`.
    pub resource_manager_read_cnt: f64,
    /// Go `RUV2Weights.ResourceManagerWriteCnt`.
    pub resource_manager_write_cnt: f64,
    /// Go `RUV2Weights.WriteKeys`.
    pub write_keys: f64,
    /// Go `RUV2Weights.SessionParserTotal`.
    pub session_parser_total: f64,
    /// Go `RUV2Weights.TxnCnt`.
    pub txn_cnt: f64,
}

#[derive(Default)]
struct FormattingSnapshot {
    result_chunk_cells: i64,
    executor_l1: BTreeMap<String, i64>,
    executor_l2: BTreeMap<String, i64>,
    executor_l3: BTreeMap<String, i64>,
    executor_l5_insert_rows: i64,
    plan_cnt: i64,
    plan_derive_stats_paths: i64,
    session_parser_total: i64,
    txn_cnt: i64,
    resource_manager_read_cnt: i64,
    resource_manager_write_cnt: i64,
    write_keys: i64,
    write_size: i64,
    tikv_kv_engine_cache_miss: i64,
    tikv_coprocessor_executor_iterations: i64,
    tikv_coprocessor_response_bytes: i64,
    tikv_raftstore_store_write_trigger_wb: i64,
    tikv_storage_processed_keys_batch_get: i64,
    tikv_storage_processed_keys_get: i64,
    tikv_coprocessor_executor_work_total: BTreeMap<String, i64>,
}

impl FormattingSnapshot {
    fn is_zero(&self) -> bool {
        self.result_chunk_cells == 0
            && self.executor_l1.is_empty()
            && self.executor_l2.is_empty()
            && self.executor_l3.is_empty()
            && self.executor_l5_insert_rows == 0
            && self.plan_cnt == 0
            && self.plan_derive_stats_paths == 0
            && self.session_parser_total == 0
            && self.txn_cnt == 0
            && self.resource_manager_read_cnt == 0
            && self.resource_manager_write_cnt == 0
            && self.write_keys == 0
            && self.write_size == 0
            && self.tikv_kv_engine_cache_miss == 0
            && self.tikv_coprocessor_executor_iterations == 0
            && self.tikv_coprocessor_response_bytes == 0
            && self.tikv_raftstore_store_write_trigger_wb == 0
            && self.tikv_storage_processed_keys_batch_get == 0
            && self.tikv_storage_processed_keys_get == 0
            && self.tikv_coprocessor_executor_work_total.is_empty()
    }
}

/// Go `ruv2LabelBatchPointGetExec`.
const RUV2_LABEL_BATCH_POINT_GET_EXEC: &str = "BatchPointGetExec";
/// Go `ruv2LabelPointGetExecutor`.
const RUV2_LABEL_POINT_GET_EXECUTOR: &str = "PointGetExecutor";
/// Go `ruv2LabelLimitExec`.
const RUV2_LABEL_LIMIT_EXEC: &str = "LimitExec";

struct Ruv2PrometheusMetrics {
    result_chunk_cells: Counter,
    executor_l1: CounterVec,
    executor_l2: CounterVec,
    executor_l3: CounterVec,
    executor_l5_insert_rows: Counter,
    plan_cnt: Counter,
    plan_derive_stats_paths: Counter,
    resource_manager_read_cnt: Counter,
    resource_manager_write_cnt: Counter,
    write_keys: Counter,
    write_size: Counter,
    session_parser_total: Counter,
    txn_cnt: Counter,
    tikv_kv_engine_cache_miss: Counter,
    tikv_coprocessor_executor_iterations: Counter,
    tikv_coprocessor_response_bytes: Counter,
    tikv_raftstore_store_write_trigger_wb: Counter,
    tikv_storage_processed_keys_batch_get: Counter,
    tikv_storage_processed_keys_get: Counter,
    tikv_coprocessor_work_total: CounterVec,
}

fn ruv2_counter(name: &str, help: &str) -> Counter {
    Counter::with_opts(Opts::new(name, help).namespace("tidb").subsystem("ruv2"))
        .unwrap_or_else(|error| panic!("invalid RUv2 counter: {error}"))
}

fn ruv2_counter_vec(name: &str, help: &str) -> CounterVec {
    CounterVec::new(
        Opts::new(name, help).namespace("tidb").subsystem("ruv2"),
        &["type"],
    )
    .unwrap_or_else(|error| panic!("invalid RUv2 counter vector: {error}"))
}

fn register_ruv2_collector<C>(collector: &C)
where
    C: Collector + Clone + 'static,
{
    prometheus::default_registry()
        .register(Box::new(collector.clone()))
        .unwrap_or_else(|error| panic!("failed to register RUv2 metric: {error}"));
}

impl Ruv2PrometheusMetrics {
    fn new() -> Self {
        let metrics = Self {
            result_chunk_cells: ruv2_counter(
                "result_chunk_cells",
                "Counter of result chunk cells for RU v2.",
            ),
            executor_l1: ruv2_counter_vec(
                "executor_l1",
                "Counter of executor L1 input/output for RU v2.",
            ),
            executor_l2: ruv2_counter_vec(
                "executor_l2",
                "Counter of executor L2 input/output for RU v2.",
            ),
            executor_l3: ruv2_counter_vec(
                "executor_l3",
                "Counter of executor L3 input/output for RU v2.",
            ),
            executor_l5_insert_rows: ruv2_counter(
                "executor_l5_insert_rows",
                "Counter of insert rows for RU v2.",
            ),
            plan_cnt: ruv2_counter("plan_cnt", "Counter of plan builder executions for RU v2."),
            plan_derive_stats_paths: ruv2_counter(
                "plan_derive_stats_paths",
                "Counter of derive stats paths for RU v2.",
            ),
            resource_manager_read_cnt: ruv2_counter(
                "resource_manager_read_cnt",
                "Counter of resource manager read requests for RU v2.",
            ),
            resource_manager_write_cnt: ruv2_counter(
                "resource_manager_write_cnt",
                "Counter of resource manager write requests for RU v2.",
            ),
            write_keys: ruv2_counter("write_keys", "Counter of commit write keys for RU v2."),
            write_size: ruv2_counter(
                "write_size",
                "Shadow counter of commit write size for RU v2.",
            ),
            session_parser_total: ruv2_counter(
                "session_parser_total",
                "Counter of session parser executions for RU v2.",
            ),
            txn_cnt: ruv2_counter("txn_cnt", "Counter of transactions for RU v2."),
            tikv_kv_engine_cache_miss: ruv2_counter(
                "tikv_kv_engine_cache_miss",
                "Counter of TiKV KV engine cache miss for RU v2.",
            ),
            tikv_coprocessor_executor_iterations: ruv2_counter(
                "tikv_coprocessor_executor_iterations",
                "Counter of TiKV coprocessor executor iterations for RU v2.",
            ),
            tikv_coprocessor_response_bytes: ruv2_counter(
                "tikv_coprocessor_response_bytes",
                "Counter of TiKV coprocessor response bytes for RU v2.",
            ),
            tikv_raftstore_store_write_trigger_wb: ruv2_counter(
                "tikv_raftstore_store_write_trigger_wb_bytes",
                "Counter of TiKV raftstore write trigger WB bytes for RU v2.",
            ),
            tikv_storage_processed_keys_batch_get: ruv2_counter(
                "tikv_storage_processed_keys_batch_get",
                "Counter of TiKV storage processed keys (batch get) for RU v2.",
            ),
            tikv_storage_processed_keys_get: ruv2_counter(
                "tikv_storage_processed_keys_get",
                "Counter of TiKV storage processed keys (get) for RU v2.",
            ),
            tikv_coprocessor_work_total: ruv2_counter_vec(
                "tikv_coprocessor_executor_work_total",
                "Counter of TiKV coprocessor executor work for RU v2.",
            ),
        };
        register_ruv2_collector(&metrics.result_chunk_cells);
        register_ruv2_collector(&metrics.executor_l1);
        register_ruv2_collector(&metrics.executor_l2);
        register_ruv2_collector(&metrics.executor_l3);
        register_ruv2_collector(&metrics.executor_l5_insert_rows);
        register_ruv2_collector(&metrics.plan_cnt);
        register_ruv2_collector(&metrics.plan_derive_stats_paths);
        register_ruv2_collector(&metrics.resource_manager_read_cnt);
        register_ruv2_collector(&metrics.resource_manager_write_cnt);
        register_ruv2_collector(&metrics.write_keys);
        register_ruv2_collector(&metrics.write_size);
        register_ruv2_collector(&metrics.session_parser_total);
        register_ruv2_collector(&metrics.txn_cnt);
        register_ruv2_collector(&metrics.tikv_kv_engine_cache_miss);
        register_ruv2_collector(&metrics.tikv_coprocessor_executor_iterations);
        register_ruv2_collector(&metrics.tikv_coprocessor_response_bytes);
        register_ruv2_collector(&metrics.tikv_raftstore_store_write_trigger_wb);
        register_ruv2_collector(&metrics.tikv_storage_processed_keys_batch_get);
        register_ruv2_collector(&metrics.tikv_storage_processed_keys_get);
        register_ruv2_collector(&metrics.tikv_coprocessor_work_total);
        metrics
    }

    fn executor_counter(&self, level: i64, label: &str) -> Option<Counter> {
        if !(1..=3).contains(&level) {
            return None;
        }
        thread_local! {
            static EXEC_COUNTER_CACHE: std::cell::RefCell<Vec<(i64, String, Counter)>> =
                const { std::cell::RefCell::new(Vec::new()) };
        }
        EXEC_COUNTER_CACHE.with(|cache| {
            let mut cache = cache.borrow_mut();
            if let Some((_, _, counter)) = cache
                .iter()
                .find(|(l, lbl, _)| *l == level && lbl.as_str() == label)
            {
                return Some(counter.clone());
            }
            let counter = match level {
                1 => self.executor_l1.with_label_values(&[label]),
                2 => self.executor_l2.with_label_values(&[label]),
                3 => self.executor_l3.with_label_values(&[label]),
                _ => return None,
            };
            if cache.len() < 64 {
                cache.push((level, label.to_owned(), counter.clone()));
            }
            Some(counter)
        })
    }

    fn inc_executor_counter(&self, level: i64, label: &str, delta: i64) -> bool {
        if !(1..=3).contains(&level) {
            return false;
        }
        assert!(delta >= 0, "counter cannot decrease");
        thread_local! {
            static EXEC_COUNTER_CACHE_INC: std::cell::RefCell<Vec<(i64, String, Counter)>> =
                const { std::cell::RefCell::new(Vec::new()) };
        }
        EXEC_COUNTER_CACHE_INC.with(|cache| {
            let mut cache = cache.borrow_mut();
            if let Some((_, _, counter)) = cache
                .iter()
                .find(|(l, lbl, _)| *l == level && lbl.as_str() == label)
            {
                counter.inc_by(delta as f64);
                return true;
            }
            let counter = match level {
                1 => self.executor_l1.with_label_values(&[label]),
                2 => self.executor_l2.with_label_values(&[label]),
                3 => self.executor_l3.with_label_values(&[label]),
                _ => return false,
            };
            counter.inc_by(delta as f64);
            if cache.len() < 64 {
                cache.push((level, label.to_owned(), counter));
            }
            true
        })
    }
}

static RUV2_PROMETHEUS: LazyLock<Ruv2PrometheusMetrics> = LazyLock::new(Ruv2PrometheusMetrics::new);

fn add_prometheus_i64(counter: &Counter, delta: i64) {
    assert!(delta >= 0, "counter cannot decrease");
    counter.inc_by(delta as f64);
}

/// Go `execL1Kind`: selects one of the hot L1 executor counter fields;
/// `None` (Go `execL1None`) means none.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum ExecL1Kind {
    #[default]
    None,
    BatchPointGet,
    PointGet,
    Limit,
}

/// Go `execL1KindForLabel`.
fn exec_l1_kind_for_label(label: &str) -> ExecL1Kind {
    match label {
        RUV2_LABEL_BATCH_POINT_GET_EXEC => ExecL1Kind::BatchPointGet,
        RUV2_LABEL_POINT_GET_EXECUTOR => ExecL1Kind::PointGet,
        RUV2_LABEL_LIMIT_EXEC => ExecL1Kind::Limit,
        _ => ExecL1Kind::None,
    }
}

/// Go `ruv2ExtraLabelCounter`: Go's lazily CAS-allocated `sync.Map` of
/// `*int64` flattens into a mutexed sorted map (see module header).
#[derive(Debug, Default)]
struct Ruv2ExtraLabelCounter {
    values: Mutex<BTreeMap<String, i64>>,
}

impl Ruv2ExtraLabelCounter {
    /// Go `addRUV2ExtraLabelCounter`.
    fn add(&self, label: &str, delta: i64) {
        let mut values = self.values.lock().expect("label counter mutex poisoned");
        *values.entry(label.to_owned()).or_insert(0) += delta;
    }

    /// Go `snapshotRUV2ExtraLabelCounter`: copies non-zero labels into `out`.
    fn snapshot_into(&self, out: &mut BTreeMap<String, i64>) {
        let values = self.values.lock().expect("label counter mutex poisoned");
        for (label, value) in values.iter() {
            if *value != 0 {
                out.insert(label.clone(), *value);
            }
        }
    }

    /// Go `sumRUV2ExtraLabelCounter`.
    fn sum(&self) -> i64 {
        let values = self.values.lock().expect("label counter mutex poisoned");
        values.values().sum()
    }

    /// Go `cloneRUV2ExtraLabelCounter`: adds this counter's non-zero labels
    /// into `dst`.
    fn clone_into(&self, dst: &Ruv2ExtraLabelCounter) {
        let values = self.values.lock().expect("label counter mutex poisoned");
        for (label, value) in values.iter() {
            if *value != 0 {
                dst.add(label, *value);
            }
        }
    }
}

/// Go `ruv2ExecutorL1Counter`: three hot fixed slots plus an extra label map.
#[derive(Debug, Default)]
struct Ruv2ExecutorL1Counter {
    batch_point_get_exec: AtomicI64,
    point_get_executor: AtomicI64,
    limit_exec: AtomicI64,
    extra: Ruv2ExtraLabelCounter,
}

impl Ruv2ExecutorL1Counter {
    /// Go `(*ruv2ExecutorL1Counter).add`.
    fn add(&self, label: &str, delta: i64) {
        if let Some(field) = self.field_by_kind(exec_l1_kind_for_label(label)) {
            field.fetch_add(delta, Ordering::Relaxed);
            return;
        }
        self.extra.add(label, delta);
    }

    /// Go `(*ruv2ExecutorL1Counter).fieldByKind`.
    fn field_by_kind(&self, kind: ExecL1Kind) -> Option<&AtomicI64> {
        match kind {
            ExecL1Kind::BatchPointGet => Some(&self.batch_point_get_exec),
            ExecL1Kind::PointGet => Some(&self.point_get_executor),
            ExecL1Kind::Limit => Some(&self.limit_exec),
            ExecL1Kind::None => None,
        }
    }

    /// Go `(*ruv2ExecutorL1Counter).snapshot` (with `addRUV2LabelValue`'s
    /// skip-zero behavior).
    fn snapshot(&self) -> BTreeMap<String, i64> {
        let mut out = BTreeMap::new();
        add_ruv2_label_value(
            &mut out,
            RUV2_LABEL_BATCH_POINT_GET_EXEC,
            self.batch_point_get_exec.load(Ordering::Relaxed),
        );
        add_ruv2_label_value(
            &mut out,
            RUV2_LABEL_POINT_GET_EXECUTOR,
            self.point_get_executor.load(Ordering::Relaxed),
        );
        add_ruv2_label_value(
            &mut out,
            RUV2_LABEL_LIMIT_EXEC,
            self.limit_exec.load(Ordering::Relaxed),
        );
        self.extra.snapshot_into(&mut out);
        out
    }

    /// Go `(*ruv2ExecutorL1Counter).sum`.
    fn sum(&self) -> i64 {
        self.batch_point_get_exec.load(Ordering::Relaxed)
            + self.point_get_executor.load(Ordering::Relaxed)
            + self.limit_exec.load(Ordering::Relaxed)
            + self.extra.sum()
    }

    /// Go `(*ruv2ExecutorL1Counter).isZero`.
    fn is_zero(&self) -> bool {
        self.sum() == 0
    }

    /// Go `cloneRUV2ExecutorL1Counter`: adds this counter into `dst`.
    fn clone_into(&self, dst: &Ruv2ExecutorL1Counter) {
        add_ruv2_fixed_counter(
            &dst.batch_point_get_exec,
            self.batch_point_get_exec.load(Ordering::Relaxed),
        );
        add_ruv2_fixed_counter(
            &dst.point_get_executor,
            self.point_get_executor.load(Ordering::Relaxed),
        );
        add_ruv2_fixed_counter(&dst.limit_exec, self.limit_exec.load(Ordering::Relaxed));
        self.extra.clone_into(&dst.extra);
    }
}

/// Go `addRUV2LabelValue`: skip-zero map insert.
fn add_ruv2_label_value(out: &mut BTreeMap<String, i64>, label: &str, value: i64) {
    if value != 0 {
        out.insert(label.to_owned(), value);
    }
}

/// Go `addRUV2FixedCounter`: skip-zero atomic add.
fn add_ruv2_fixed_counter(dst: &AtomicI64, delta: i64) {
    if delta != 0 {
        dst.fetch_add(delta, Ordering::Relaxed);
    }
}

/// Go `ruv2MetricsExtra`: the cold counters Go allocates lazily.
#[derive(Debug, Default)]
struct Ruv2MetricsExtra {
    executor_l2: Ruv2ExtraLabelCounter,
    executor_l3: Ruv2ExtraLabelCounter,

    executor_l5_insert_rows: AtomicI64,
    plan_derive_stats_paths: AtomicI64,

    resource_manager_write_cnt: AtomicI64,
    write_keys: AtomicI64,
    write_size: AtomicI64,

    tikv_coprocessor_executor_iterations: AtomicI64,
    tikv_coprocessor_response_bytes: AtomicI64,
    tikv_raftstore_store_write_trigger_wb: AtomicI64,
    tikv_coprocessor_work_total: Ruv2ExtraLabelCounter,
}

impl Ruv2MetricsExtra {
    /// Go `cloneRUV2MetricsExtra`: adds this extra block into `dst`.
    fn clone_into(&self, dst: &Ruv2MetricsExtra) {
        self.executor_l2.clone_into(&dst.executor_l2);
        self.executor_l3.clone_into(&dst.executor_l3);
        add_ruv2_fixed_counter(
            &dst.executor_l5_insert_rows,
            self.executor_l5_insert_rows.load(Ordering::Relaxed),
        );
        add_ruv2_fixed_counter(
            &dst.plan_derive_stats_paths,
            self.plan_derive_stats_paths.load(Ordering::Relaxed),
        );
        add_ruv2_fixed_counter(
            &dst.resource_manager_write_cnt,
            self.resource_manager_write_cnt.load(Ordering::Relaxed),
        );
        add_ruv2_fixed_counter(&dst.write_keys, self.write_keys.load(Ordering::Relaxed));
        add_ruv2_fixed_counter(&dst.write_size, self.write_size.load(Ordering::Relaxed));
        add_ruv2_fixed_counter(
            &dst.tikv_coprocessor_executor_iterations,
            self.tikv_coprocessor_executor_iterations
                .load(Ordering::Relaxed),
        );
        add_ruv2_fixed_counter(
            &dst.tikv_coprocessor_response_bytes,
            self.tikv_coprocessor_response_bytes.load(Ordering::Relaxed),
        );
        add_ruv2_fixed_counter(
            &dst.tikv_raftstore_store_write_trigger_wb,
            self.tikv_raftstore_store_write_trigger_wb
                .load(Ordering::Relaxed),
        );
        self.tikv_coprocessor_work_total
            .clone_into(&dst.tikv_coprocessor_work_total);
    }
}

/// Go `RUV2Metrics`: stores statement-level RUv2 metrics.
#[derive(Debug, Default)]
pub struct RUV2Metrics {
    bypass: AtomicBool,

    result_chunk_cells: AtomicI64,

    executor_l1: Ruv2ExecutorL1Counter,

    plan_cnt: AtomicI64,
    session_parser_total: AtomicI64,
    txn_cnt: AtomicI64,

    resource_manager_read_cnt: AtomicI64,

    tikv_kv_engine_cache_miss: AtomicI64,
    tikv_storage_processed_keys_batch_get: AtomicI64,
    tikv_storage_processed_keys_get: AtomicI64,

    /// Go `extra atomic.Pointer[ruv2MetricsExtra]` (CAS-once allocation).
    extra: OnceLock<Ruv2MetricsExtra>,
}

/// Go `int64(v)` over a `uint64` protobuf counter: two's-complement wrap.
#[expect(clippy::cast_possible_wrap, reason = "Go int64(uint64) conversion")]
fn go_i64(v: u64) -> i64 {
    v as i64
}

impl RUV2Metrics {
    /// Go `NewRUV2Metrics`: creates a new RUv2 metrics container.
    pub fn new() -> Self {
        Self::default()
    }

    /// Resets all counters and clears any lazily allocated `extra` state so a
    /// uniquely owned `Arc<RUV2Metrics>` can be reused by the next statement.
    pub fn reset(&mut self) {
        *self.bypass.get_mut() = false;
        *self.result_chunk_cells.get_mut() = 0;
        *self.executor_l1.batch_point_get_exec.get_mut() = 0;
        *self.executor_l1.point_get_executor.get_mut() = 0;
        *self.executor_l1.limit_exec.get_mut() = 0;
        if let Ok(map) = self.executor_l1.extra.values.get_mut() {
            map.clear();
        }
        *self.plan_cnt.get_mut() = 0;
        *self.session_parser_total.get_mut() = 0;
        *self.txn_cnt.get_mut() = 0;
        *self.resource_manager_read_cnt.get_mut() = 0;
        *self.tikv_kv_engine_cache_miss.get_mut() = 0;
        *self.tikv_storage_processed_keys_batch_get.get_mut() = 0;
        *self.tikv_storage_processed_keys_get.get_mut() = 0;
        let _ = self.extra.take();
    }

    /// Go `loadExtra`.
    fn load_extra(&self) -> Option<&Ruv2MetricsExtra> {
        self.extra.get()
    }

    /// Go `ensureExtra`.
    fn ensure_extra(&self) -> &Ruv2MetricsExtra {
        self.extra.get_or_init(Ruv2MetricsExtra::default)
    }

    /// Go `SetBypass`: marks whether statement-level RU accounting should be
    /// skipped.
    pub fn set_bypass(&self, enabled: bool) {
        self.bypass.store(enabled, Ordering::Relaxed);
    }

    /// Go `Bypass`: whether statement-level RU accounting should be skipped.
    pub fn bypass(&self) -> bool {
        self.bypass.load(Ordering::Relaxed)
    }

    /// Go `AddResultChunkCells`: records result cells written by the current
    /// statement.
    pub fn add_result_chunk_cells(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        add_prometheus_i64(&RUV2_PROMETHEUS.result_chunk_cells, delta);
        self.result_chunk_cells.fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `AddExecutorMetric`: records a statement-level executor metric for
    /// the given RUv2 level.
    pub fn add_executor_metric(&self, level: i64, label: &str, delta: i64) {
        if self.bypass() || delta == 0 || label.is_empty() {
            return;
        }
        if !RUV2_PROMETHEUS.inc_executor_counter(level, label, delta) {
            return;
        }
        match level {
            1 => self.executor_l1.add(label, delta),
            2 => self.ensure_extra().executor_l2.add(label, delta),
            3 => self.ensure_extra().executor_l3.add(label, delta),
            _ => {}
        }
    }

    /// Go `AddExecutorL5InsertRows`: records insert rows multiplied by
    /// inserted column count for RUv2 accounting.
    pub fn add_executor_l_5_insert_rows(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        add_prometheus_i64(&RUV2_PROMETHEUS.executor_l5_insert_rows, delta);
        self.ensure_extra()
            .executor_l5_insert_rows
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `AddPlanCnt`: records plan builder invocations for the current
    /// statement.
    pub fn add_plan_cnt(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        add_prometheus_i64(&RUV2_PROMETHEUS.plan_cnt, delta);
        self.plan_cnt.fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `AddPlanDeriveStatsPaths`: records derived stats paths for the
    /// current statement.
    pub fn add_plan_derive_stats_paths(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        add_prometheus_i64(&RUV2_PROMETHEUS.plan_derive_stats_paths, delta);
        self.ensure_extra()
            .plan_derive_stats_paths
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `AddSessionParserTotal`: records parser executions for the current
    /// statement.
    pub fn add_session_parser_total(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        add_prometheus_i64(&RUV2_PROMETHEUS.session_parser_total, delta);
        self.session_parser_total
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `AddTxnCnt`: records transaction completions attributed to the
    /// current statement.
    pub fn add_txn_cnt(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        add_prometheus_i64(&RUV2_PROMETHEUS.txn_cnt, delta);
        self.txn_cnt.fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `AddResourceManagerReadCnt`: records TiKV read RPCs charged to
    /// resource management.
    pub fn add_resource_manager_read_cnt(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        add_prometheus_i64(&RUV2_PROMETHEUS.resource_manager_read_cnt, delta);
        self.resource_manager_read_cnt
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `AddResourceManagerWriteCnt`: records TiKV write RPCs charged to
    /// resource management.
    pub fn add_resource_manager_write_cnt(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        add_prometheus_i64(&RUV2_PROMETHEUS.resource_manager_write_cnt, delta);
        self.ensure_extra()
            .resource_manager_write_cnt
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `AddWriteKeys`: records commit write keys for RUv2 accounting.
    pub fn add_write_keys(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        add_prometheus_i64(&RUV2_PROMETHEUS.write_keys, delta);
        self.ensure_extra()
            .write_keys
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `AddWriteSize`: records commit write size for RUv2 shadow
    /// accounting.
    pub fn add_write_size(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        add_prometheus_i64(&RUV2_PROMETHEUS.write_size, delta);
        self.ensure_extra()
            .write_size
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `AddTiKVKVEngineCacheMiss`: records TiKV kv_engine_cache_miss
    /// counters from ExecDetailsV2.
    pub fn add_tikv_kv_engine_cache_miss(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        add_prometheus_i64(&RUV2_PROMETHEUS.tikv_kv_engine_cache_miss, delta);
        self.tikv_kv_engine_cache_miss
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `AddTiKVCoprocessorExecutorIterations`: records TiKV coprocessor
    /// iteration counters.
    pub fn add_tikv_coprocessor_executor_iterations(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        add_prometheus_i64(&RUV2_PROMETHEUS.tikv_coprocessor_executor_iterations, delta);
        self.ensure_extra()
            .tikv_coprocessor_executor_iterations
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `AddTiKVCoprocessorResponseBytes`: records TiKV coprocessor
    /// response bytes.
    pub fn add_tikv_coprocessor_response_bytes(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        add_prometheus_i64(&RUV2_PROMETHEUS.tikv_coprocessor_response_bytes, delta);
        self.ensure_extra()
            .tikv_coprocessor_response_bytes
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `AddTiKVRaftstoreStoreWriteTriggerWB`: records TiKV raftstore
    /// write trigger bytes.
    pub fn add_tikv_raftstore_store_write_trigger_wb(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        add_prometheus_i64(
            &RUV2_PROMETHEUS.tikv_raftstore_store_write_trigger_wb,
            delta,
        );
        self.ensure_extra()
            .tikv_raftstore_store_write_trigger_wb
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `AddTiKVStorageProcessedKeysBatchGet`: records TiKV batch-get
    /// processed keys.
    pub fn add_tikv_storage_processed_keys_batch_get(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        add_prometheus_i64(
            &RUV2_PROMETHEUS.tikv_storage_processed_keys_batch_get,
            delta,
        );
        self.tikv_storage_processed_keys_batch_get
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `AddTiKVStorageProcessedKeysGet`: records TiKV get processed keys.
    pub fn add_tikv_storage_processed_keys_get(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        add_prometheus_i64(&RUV2_PROMETHEUS.tikv_storage_processed_keys_get, delta);
        self.tikv_storage_processed_keys_get
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `AddTiKVCoprocessorWorkTotal`: records TiKV executor input
    /// counters by executor type.
    pub fn add_tikv_coprocessor_work_total(&self, label: &str, delta: i64) {
        if self.bypass() || delta == 0 || label.is_empty() {
            return;
        }
        add_prometheus_i64(
            &RUV2_PROMETHEUS
                .tikv_coprocessor_work_total
                .with_label_values(&[label]),
            delta,
        );
        self.ensure_extra()
            .tikv_coprocessor_work_total
            .add(label, delta);
    }

    /// Go `applyRawCounters`: writes `ru` into `self`. Caller must check
    /// bypass.
    fn apply_raw_counters(&self, ru: &Ruv2) {
        if ru.read_rpc_count != 0 {
            RUV2_PROMETHEUS
                .resource_manager_read_cnt
                .inc_by(ru.read_rpc_count as f64);
            self.resource_manager_read_cnt
                .fetch_add(go_i64(ru.read_rpc_count), Ordering::Relaxed);
        }
        if ru.kv_engine_cache_miss != 0 {
            RUV2_PROMETHEUS
                .tikv_kv_engine_cache_miss
                .inc_by(ru.kv_engine_cache_miss as f64);
            self.tikv_kv_engine_cache_miss
                .fetch_add(go_i64(ru.kv_engine_cache_miss), Ordering::Relaxed);
        }
        if ru.storage_processed_keys_batch_get != 0 {
            RUV2_PROMETHEUS
                .tikv_storage_processed_keys_batch_get
                .inc_by(ru.storage_processed_keys_batch_get as f64);
            self.tikv_storage_processed_keys_batch_get.fetch_add(
                go_i64(ru.storage_processed_keys_batch_get),
                Ordering::Relaxed,
            );
        }
        if ru.storage_processed_keys_get != 0 {
            RUV2_PROMETHEUS
                .tikv_storage_processed_keys_get
                .inc_by(ru.storage_processed_keys_get as f64);
            self.tikv_storage_processed_keys_get
                .fetch_add(go_i64(ru.storage_processed_keys_get), Ordering::Relaxed);
        }

        if ru.write_rpc_count != 0 {
            RUV2_PROMETHEUS
                .resource_manager_write_cnt
                .inc_by(ru.write_rpc_count as f64);
            self.ensure_extra()
                .resource_manager_write_cnt
                .fetch_add(go_i64(ru.write_rpc_count), Ordering::Relaxed);
        }
        if ru.coprocessor_executor_iterations != 0 {
            RUV2_PROMETHEUS
                .tikv_coprocessor_executor_iterations
                .inc_by(ru.coprocessor_executor_iterations as f64);
            self.ensure_extra()
                .tikv_coprocessor_executor_iterations
                .fetch_add(
                    go_i64(ru.coprocessor_executor_iterations),
                    Ordering::Relaxed,
                );
        }
        if ru.coprocessor_response_bytes != 0 {
            RUV2_PROMETHEUS
                .tikv_coprocessor_response_bytes
                .inc_by(ru.coprocessor_response_bytes as f64);
            self.ensure_extra()
                .tikv_coprocessor_response_bytes
                .fetch_add(go_i64(ru.coprocessor_response_bytes), Ordering::Relaxed);
        }
        if ru.raftstore_store_write_trigger_wb_bytes != 0 {
            RUV2_PROMETHEUS
                .tikv_raftstore_store_write_trigger_wb
                .inc_by(ru.raftstore_store_write_trigger_wb_bytes as f64);
            self.ensure_extra()
                .tikv_raftstore_store_write_trigger_wb
                .fetch_add(
                    go_i64(ru.raftstore_store_write_trigger_wb_bytes),
                    Ordering::Relaxed,
                );
        }
        if let Some(inputs) = &ru.executor_inputs {
            let add_work = |label: &str, v: u64| {
                if v == 0 {
                    return;
                }
                RUV2_PROMETHEUS
                    .tikv_coprocessor_work_total
                    .with_label_values(&[label])
                    .inc_by(v as f64);
                self.ensure_extra()
                    .tikv_coprocessor_work_total
                    .add(label, go_i64(v));
            };
            add_work(
                "BatchIndexScan",
                inputs.tikv_coprocessor_executor_work_total_batch_index_scan,
            );
            add_work(
                "BatchTableScan",
                inputs.tikv_coprocessor_executor_work_total_batch_table_scan,
            );
            add_work(
                "BatchSelection",
                inputs.tikv_coprocessor_executor_work_total_batch_selection,
            );
            add_work(
                "BatchTopN",
                inputs.tikv_coprocessor_executor_work_total_batch_top_n,
            );
            add_work(
                "BatchLimit",
                inputs.tikv_coprocessor_executor_work_total_batch_limit,
            );
            add_work(
                "BatchSimpleAggr",
                inputs.tikv_coprocessor_executor_work_total_batch_simple_aggr,
            );
            add_work(
                "BatchFastHashAggr",
                inputs.tikv_coprocessor_executor_work_total_batch_fast_hash_aggr,
            );
        }
    }

    /// Go `Merge`: merges another metrics container into the receiver.
    pub fn merge(&self, other: &RUV2Metrics) {
        if self.bypass() || other.bypass() {
            return;
        }
        self.result_chunk_cells
            .fetch_add(other.result_chunk_cells(), Ordering::Relaxed);
        other.executor_l1.clone_into(&self.executor_l1);
        self.plan_cnt.fetch_add(other.plan_cnt(), Ordering::Relaxed);
        self.session_parser_total
            .fetch_add(other.session_parser_total(), Ordering::Relaxed);
        self.txn_cnt.fetch_add(other.txn_cnt(), Ordering::Relaxed);
        self.resource_manager_read_cnt
            .fetch_add(other.resource_manager_read_cnt(), Ordering::Relaxed);
        self.tikv_kv_engine_cache_miss
            .fetch_add(other.tikv_kv_engine_cache_miss(), Ordering::Relaxed);
        self.tikv_storage_processed_keys_batch_get.fetch_add(
            other.tikv_storage_processed_keys_batch_get(),
            Ordering::Relaxed,
        );
        self.tikv_storage_processed_keys_get
            .fetch_add(other.tikv_storage_processed_keys_get(), Ordering::Relaxed);
        if let Some(extra) = other.load_extra() {
            extra.clone_into(self.ensure_extra());
        }
    }

    /// Go `ResultChunkCells`.
    pub fn result_chunk_cells(&self) -> i64 {
        self.result_chunk_cells.load(Ordering::Relaxed)
    }

    /// Go `ExecutorL5InsertRows`.
    pub fn executor_l5_insert_rows(&self) -> i64 {
        self.load_extra().map_or(0, |extra| {
            extra.executor_l5_insert_rows.load(Ordering::Relaxed)
        })
    }

    /// Go `PlanCnt`.
    pub fn plan_cnt(&self) -> i64 {
        self.plan_cnt.load(Ordering::Relaxed)
    }

    /// Go `PlanDeriveStatsPaths`.
    pub fn plan_derive_stats_paths(&self) -> i64 {
        self.load_extra().map_or(0, |extra| {
            extra.plan_derive_stats_paths.load(Ordering::Relaxed)
        })
    }

    /// Go `SessionParserTotal`.
    pub fn session_parser_total(&self) -> i64 {
        self.session_parser_total.load(Ordering::Relaxed)
    }

    /// Go `TxnCnt`.
    pub fn txn_cnt(&self) -> i64 {
        self.txn_cnt.load(Ordering::Relaxed)
    }

    /// Go `ResourceManagerReadCnt`.
    pub fn resource_manager_read_cnt(&self) -> i64 {
        self.resource_manager_read_cnt.load(Ordering::Relaxed)
    }

    /// Go `ResourceManagerWriteCnt`.
    pub fn resource_manager_write_cnt(&self) -> i64 {
        self.load_extra().map_or(0, |extra| {
            extra.resource_manager_write_cnt.load(Ordering::Relaxed)
        })
    }

    /// Go `WriteKeys`.
    pub fn write_keys(&self) -> i64 {
        self.load_extra()
            .map_or(0, |extra| extra.write_keys.load(Ordering::Relaxed))
    }

    /// Go `WriteSize`.
    pub fn write_size(&self) -> i64 {
        self.load_extra()
            .map_or(0, |extra| extra.write_size.load(Ordering::Relaxed))
    }

    /// Go `TiKVKVEngineCacheMiss`.
    pub fn tikv_kv_engine_cache_miss(&self) -> i64 {
        self.tikv_kv_engine_cache_miss.load(Ordering::Relaxed)
    }

    /// Go `TiKVCoprocessorExecutorIterations`.
    pub fn tikv_coprocessor_executor_iterations(&self) -> i64 {
        self.load_extra().map_or(0, |extra| {
            extra
                .tikv_coprocessor_executor_iterations
                .load(Ordering::Relaxed)
        })
    }

    /// Go `TiKVCoprocessorResponseBytes`.
    pub fn tikv_coprocessor_response_bytes(&self) -> i64 {
        self.load_extra().map_or(0, |extra| {
            extra
                .tikv_coprocessor_response_bytes
                .load(Ordering::Relaxed)
        })
    }

    /// Go `TiKVRaftstoreStoreWriteTriggerWB`.
    pub fn tikv_raftstore_store_write_trigger_wb(&self) -> i64 {
        self.load_extra().map_or(0, |extra| {
            extra
                .tikv_raftstore_store_write_trigger_wb
                .load(Ordering::Relaxed)
        })
    }

    /// Go `TiKVStorageProcessedKeysBatchGet`.
    pub fn tikv_storage_processed_keys_batch_get(&self) -> i64 {
        self.tikv_storage_processed_keys_batch_get
            .load(Ordering::Relaxed)
    }

    /// Go `TiKVStorageProcessedKeysGet`.
    pub fn tikv_storage_processed_keys_get(&self) -> i64 {
        self.tikv_storage_processed_keys_get.load(Ordering::Relaxed)
    }

    /// Go `IsZero`: checks whether all metrics are zero (a bypassed
    /// container counts as zero).
    pub fn is_zero(&self) -> bool {
        if self.bypass() {
            return true;
        }
        if self.result_chunk_cells() != 0
            || !self.executor_l1.is_zero()
            || self.plan_cnt() != 0
            || self.session_parser_total() != 0
            || self.txn_cnt() != 0
            || self.resource_manager_read_cnt() != 0
            || self.tikv_kv_engine_cache_miss() != 0
            || self.tikv_storage_processed_keys_batch_get() != 0
            || self.tikv_storage_processed_keys_get() != 0
        {
            return false;
        }
        match self.load_extra() {
            None => true,
            Some(extra) => {
                extra.executor_l2.sum() == 0
                    && extra.executor_l3.sum() == 0
                    && self.executor_l5_insert_rows() == 0
                    && self.plan_derive_stats_paths() == 0
                    && self.resource_manager_write_cnt() == 0
                    && self.write_keys() == 0
                    && self.write_size() == 0
                    && self.tikv_coprocessor_executor_iterations() == 0
                    && self.tikv_coprocessor_response_bytes() == 0
                    && self.tikv_raftstore_store_write_trigger_wb() == 0
                    && extra.tikv_coprocessor_work_total.sum() == 0
            }
        }
    }

    /// Go `CalculateRUValues`: calculates the current TiDB RU from the
    /// metrics using the provided weights (0 when bypassed; Go's nil
    /// receiver is handled by [`total_ru`]).
    pub fn calculate_ru_values(&self, weights: RUV2Weights) -> f64 {
        if self.bypass() {
            return 0.0;
        }
        self.calculate_ru_values_with_weights(weights)
    }

    /// Go `calculateRUValuesWithWeights`.
    #[expect(clippy::cast_precision_loss, reason = "Go float64(int64) conversion")]
    fn calculate_ru_values_with_weights(&self, weights: RUV2Weights) -> f64 {
        let mut executor_l2 = 0i64;
        let mut executor_l3 = 0i64;
        let mut executor_l5_insert_rows = 0i64;
        let mut plan_derive_stats_paths = 0i64;
        let mut resource_manager_write_cnt = 0i64;
        let mut write_keys = 0i64;
        if let Some(extra) = self.load_extra() {
            executor_l2 = extra.executor_l2.sum();
            executor_l3 = extra.executor_l3.sum();
            executor_l5_insert_rows = extra.executor_l5_insert_rows.load(Ordering::Relaxed);
            plan_derive_stats_paths = extra.plan_derive_stats_paths.load(Ordering::Relaxed);
            resource_manager_write_cnt = extra.resource_manager_write_cnt.load(Ordering::Relaxed);
            write_keys = extra.write_keys.load(Ordering::Relaxed);
        }
        let tidb_ru_float = self.result_chunk_cells() as f64 * weights.result_chunk_cells
            + self.executor_l1.sum() as f64 * weights.executor_l1
            + executor_l2 as f64 * weights.executor_l2
            + executor_l3 as f64 * weights.executor_l3
            + executor_l5_insert_rows as f64 * weights.executor_l5_insert_rows
            + self.plan_cnt() as f64 * weights.plan_cnt
            + plan_derive_stats_paths as f64 * weights.plan_derive_stats_paths
            + self.resource_manager_read_cnt() as f64 * weights.resource_manager_read_cnt
            + resource_manager_write_cnt as f64 * weights.resource_manager_write_cnt
            + write_keys as f64 * weights.write_keys
            + self.session_parser_total() as f64 * weights.session_parser_total
            + self.txn_cnt() as f64 * weights.txn_cnt;

        tidb_ru_float * weights.ru_scale
    }

    /// Loads the values read by Go `FormatRUV2Summary` in one pass.
    fn formatting_snapshot(&self) -> FormattingSnapshot {
        let mut snapshot = FormattingSnapshot {
            result_chunk_cells: self.result_chunk_cells(),
            executor_l1: self.executor_l1.snapshot(),
            plan_cnt: self.plan_cnt(),
            session_parser_total: self.session_parser_total(),
            txn_cnt: self.txn_cnt(),
            resource_manager_read_cnt: self.resource_manager_read_cnt(),
            tikv_kv_engine_cache_miss: self.tikv_kv_engine_cache_miss(),
            tikv_storage_processed_keys_batch_get: self.tikv_storage_processed_keys_batch_get(),
            tikv_storage_processed_keys_get: self.tikv_storage_processed_keys_get(),
            ..FormattingSnapshot::default()
        };
        if let Some(extra) = self.load_extra() {
            extra.executor_l2.snapshot_into(&mut snapshot.executor_l2);
            extra.executor_l3.snapshot_into(&mut snapshot.executor_l3);
            snapshot.executor_l5_insert_rows =
                extra.executor_l5_insert_rows.load(Ordering::Relaxed);
            snapshot.plan_derive_stats_paths =
                extra.plan_derive_stats_paths.load(Ordering::Relaxed);
            snapshot.resource_manager_write_cnt =
                extra.resource_manager_write_cnt.load(Ordering::Relaxed);
            snapshot.write_keys = extra.write_keys.load(Ordering::Relaxed);
            snapshot.write_size = extra.write_size.load(Ordering::Relaxed);
            snapshot.tikv_coprocessor_executor_iterations = extra
                .tikv_coprocessor_executor_iterations
                .load(Ordering::Relaxed);
            snapshot.tikv_coprocessor_response_bytes = extra
                .tikv_coprocessor_response_bytes
                .load(Ordering::Relaxed);
            snapshot.tikv_raftstore_store_write_trigger_wb = extra
                .tikv_raftstore_store_write_trigger_wb
                .load(Ordering::Relaxed);
            extra
                .tikv_coprocessor_work_total
                .snapshot_into(&mut snapshot.tikv_coprocessor_executor_work_total);
        }
        snapshot
    }
}

/// Go `Clone`: a copy of the current metrics for reporting (Go's nil-in
/// nil-out is the caller's `Option`).
impl Clone for RUV2Metrics {
    fn clone(&self) -> Self {
        let cloned = RUV2Metrics::new();
        cloned.bypass.store(self.bypass(), Ordering::Relaxed);
        cloned
            .result_chunk_cells
            .store(self.result_chunk_cells(), Ordering::Relaxed);
        self.executor_l1.clone_into(&cloned.executor_l1);
        cloned.plan_cnt.store(self.plan_cnt(), Ordering::Relaxed);
        cloned
            .session_parser_total
            .store(self.session_parser_total(), Ordering::Relaxed);
        cloned.txn_cnt.store(self.txn_cnt(), Ordering::Relaxed);
        cloned
            .resource_manager_read_cnt
            .store(self.resource_manager_read_cnt(), Ordering::Relaxed);
        cloned
            .tikv_kv_engine_cache_miss
            .store(self.tikv_kv_engine_cache_miss(), Ordering::Relaxed);
        cloned.tikv_storage_processed_keys_batch_get.store(
            self.tikv_storage_processed_keys_batch_get(),
            Ordering::Relaxed,
        );
        cloned
            .tikv_storage_processed_keys_get
            .store(self.tikv_storage_processed_keys_get(), Ordering::Relaxed);
        if let Some(extra) = self.load_extra() {
            extra.clone_into(cloned.ensure_extra());
        }
        cloned
    }
}

/// Go `TotalRU`: the statement RU v2 total as TiDB + TiKV + TiFlash, on a
/// possibly-nil (Go) receiver.
pub fn total_ru(
    metrics: Option<&RUV2Metrics>,
    weights: RUV2Weights,
    tikv_ru: f64,
    tiflash_ru: f64,
) -> f64 {
    match metrics {
        None => tikv_ru + tiflash_ru,
        Some(m) if m.bypass() => 0.0,
        Some(m) => m.calculate_ru_values(weights) + tikv_ru + tiflash_ru,
    }
}

/// Go `UpdateRUV2MetricsFromRUV2`: adds raw RUv2 counters into the
/// statement-level metrics snapshot.
pub fn update_ruv_2_metrics_from_ruv_2(metrics: Option<&RUV2Metrics>, ru: Option<&Ruv2>) {
    let (Some(metrics), Some(ru)) = (metrics, ru) else {
        return;
    };
    if metrics.bypass() {
        return;
    }
    metrics.apply_raw_counters(ru);
}

/// Go `SyncRUV2MetricsFromRUDetails`: drains the raw RUv2 counters
/// accumulated in `RUDetails` since the last drain and adds them into the
/// statement-level metrics. Safe to call multiple times; each call transfers
/// only the delta.
pub fn sync_ruv_2_metrics_from_ru_details(
    metrics: Option<&RUV2Metrics>,
    ru_details: Option<&RuDetails>,
) {
    let (Some(metrics), Some(ru_details)) = (metrics, ru_details) else {
        return;
    };
    if metrics.bypass() {
        return;
    }
    update_ruv_2_metrics_from_ruv_2(Some(metrics), ru_details.drain_ru_v2().as_ref());
}

/// Go `UpdateRUV2MetricsFromCommitDetails`: adds commit write counters into
/// RUv2 metrics.
pub fn update_ruv_2_metrics_from_commit_details(
    metrics: Option<&RUV2Metrics>,
    commit_details: Option<&CommitDetails>,
) {
    let (Some(metrics), Some(commit_details)) = (metrics, commit_details) else {
        return;
    };
    if metrics.bypass() {
        return;
    }
    if commit_details.write_keys != 0 {
        metrics.add_write_keys(commit_details.write_keys as i64);
    }
    if commit_details.write_size != 0 {
        metrics.add_write_size(commit_details.write_size as i64);
    }
}

/// Go `ExecutorMetricRecorder`: a pre-resolved recorder for one hot L1
/// executor metric. Callers must check [`Self::available`] before recording.
#[derive(Clone, Debug, Default)]
pub struct ExecutorMetricRecorder {
    counter: Option<Counter>,
    kind: ExecL1Kind,
}

impl ExecutorMetricRecorder {
    /// Go `Available`: reports whether this recorder was resolved.
    pub fn available(&self) -> bool {
        self.kind != ExecL1Kind::None
    }

    /// Go `Record`: applies `delta`. Caller must ensure `m` is not bypassed.
    pub fn record(&self, m: &RUV2Metrics, delta: i64) {
        add_prometheus_i64(
            self.counter
                .as_ref()
                .expect("Record called on unavailable ExecutorMetricRecorder"),
            delta,
        );
        m.executor_l1
            .field_by_kind(self.kind)
            .expect("Record called on unavailable ExecutorMetricRecorder")
            .fetch_add(delta, Ordering::Relaxed);
    }
}

/// Go `ResolveExecutorMetric`: returns a pre-resolved recorder for hot L1
/// executor labels, or the zero recorder for everything else.
pub fn resolve_executor_metric(level: i64, label: &str) -> ExecutorMetricRecorder {
    if level != 1 {
        return ExecutorMetricRecorder::default();
    }
    let kind = exec_l1_kind_for_label(label);
    if kind == ExecL1Kind::None {
        return ExecutorMetricRecorder::default();
    }
    let Some(counter) = RUV2_PROMETHEUS.executor_counter(level, label) else {
        return ExecutorMetricRecorder::default();
    };
    ExecutorMetricRecorder {
        counter: Some(counter),
        kind,
    }
}

fn format_ruv2_label_map(values: &BTreeMap<String, i64>) -> String {
    let mut builder = String::new();
    for (key, value) in values {
        if *value == 0 {
            continue;
        }
        builder.push(if builder.is_empty() { '{' } else { ',' });
        builder.push_str(key);
        builder.push(':');
        let _ = write!(builder, "{value}");
    }
    if !builder.is_empty() {
        builder.push('}');
    }
    builder
}

/// Go `FormatRUV2Summary`: formats the RUv2 total and detailed metrics in
/// one pass over the live metrics.
pub fn format_ruv_2_summary(
    metrics: Option<&RUV2Metrics>,
    weights: RUV2Weights,
    tikv_ru: f64,
    tiflash_ru: f64,
) -> (String, String) {
    if metrics.is_some_and(RUV2Metrics::bypass) {
        return (String::new(), String::new());
    }
    let snapshot = metrics.map_or_else(FormattingSnapshot::default, |metrics| {
        metrics.formatting_snapshot()
    });
    let tidb_ru = metrics.map_or(0.0, |metrics| {
        metrics.calculate_ru_values_with_weights(weights)
    });
    if snapshot.is_zero() && tikv_ru == 0.0 && tiflash_ru == 0.0 {
        return (String::new(), String::new());
    }

    let mut parts = Vec::with_capacity(19);
    let append_int = |parts: &mut Vec<String>, key: &str, value: i64| {
        if value != 0 {
            parts.push(format!("{key}:{value}"));
        }
    };
    let append_float = |parts: &mut Vec<String>, key: &str, value: f64| {
        parts.push(format!("{key}:{value:.2}"));
    };
    let append_map = |parts: &mut Vec<String>, key: &str, values: &BTreeMap<String, i64>| {
        let formatted = format_ruv2_label_map(values);
        if !formatted.is_empty() {
            parts.push(format!("{key}:{formatted}"));
        }
    };

    let total_ru = tidb_ru + tikv_ru + tiflash_ru;
    append_float(&mut parts, "total_ru", total_ru);
    append_float(&mut parts, "tidb_ru", tidb_ru);
    append_float(&mut parts, "tikv_ru", tikv_ru);
    append_float(&mut parts, "tiflash_ru", tiflash_ru);
    append_int(
        &mut parts,
        "result_chunk_cells",
        snapshot.result_chunk_cells,
    );
    append_map(&mut parts, "executor_l1", &snapshot.executor_l1);
    append_map(&mut parts, "executor_l2", &snapshot.executor_l2);
    append_map(&mut parts, "executor_l3", &snapshot.executor_l3);
    append_int(
        &mut parts,
        "executor_l5_insert_rows",
        snapshot.executor_l5_insert_rows,
    );
    append_int(&mut parts, "plan_cnt", snapshot.plan_cnt);
    append_int(
        &mut parts,
        "plan_derive_stats_paths",
        snapshot.plan_derive_stats_paths,
    );
    append_int(
        &mut parts,
        "session_parser_total",
        snapshot.session_parser_total,
    );
    append_int(&mut parts, "txn_cnt", snapshot.txn_cnt);
    append_int(
        &mut parts,
        "resource_manager_read_cnt",
        snapshot.resource_manager_read_cnt,
    );
    append_int(
        &mut parts,
        "resource_manager_write_cnt",
        snapshot.resource_manager_write_cnt,
    );
    append_int(&mut parts, "write_keys", snapshot.write_keys);
    append_int(&mut parts, "write_size", snapshot.write_size);
    append_int(
        &mut parts,
        "tikv_kv_engine_cache_miss",
        snapshot.tikv_kv_engine_cache_miss,
    );
    append_int(
        &mut parts,
        "tikv_coprocessor_executor_iterations",
        snapshot.tikv_coprocessor_executor_iterations,
    );
    append_int(
        &mut parts,
        "tikv_coprocessor_response_bytes",
        snapshot.tikv_coprocessor_response_bytes,
    );
    append_int(
        &mut parts,
        "tikv_raftstore_store_write_trigger_wb_bytes",
        snapshot.tikv_raftstore_store_write_trigger_wb,
    );
    append_int(
        &mut parts,
        "tikv_storage_processed_keys_batch_get",
        snapshot.tikv_storage_processed_keys_batch_get,
    );
    append_int(
        &mut parts,
        "tikv_storage_processed_keys_get",
        snapshot.tikv_storage_processed_keys_get,
    );
    append_map(
        &mut parts,
        "tikv_coprocessor_executor_work_total",
        &snapshot.tikv_coprocessor_executor_work_total,
    );
    (format!("{total_ru:.2}"), parts.join(", "))
}

/// Go `FormatRUV2Total`: formats the RUv2 total into a slow log string.
pub fn format_ruv_2_total(
    metrics: Option<&RUV2Metrics>,
    weights: RUV2Weights,
    tikv_ru: f64,
    tiflash_ru: f64,
) -> String {
    format_ruv_2_summary(metrics, weights, tikv_ru, tiflash_ru).0
}

/// Go `FormatRUV2Metrics`: formats RUv2 metrics into a compact detail string.
pub fn format_ruv_2_metrics(
    metrics: Option<&RUV2Metrics>,
    weights: RUV2Weights,
    tikv_ru: f64,
    tiflash_ru: f64,
) -> String {
    format_ruv_2_summary(metrics, weights, tikv_ru, tiflash_ru).1
}

/// Go `RURuntimeStats` (`runtime_stats.go`): the RU details and
/// statement-level RU v2 metrics EXPLAIN ANALYZE registers on its target
/// plan. `ru_version` picks the accounting shown: v2 is the RU v2 total,
/// v1 or any other value is `RRU + WRU`.
#[derive(Debug, Default)]
pub struct RuRuntimeStats {
    /// Go `RURuntimeStats.RUDetails` (embedded `*util.RUDetails`).
    pub ru_details: Option<RuDetails>,
    /// Go `RURuntimeStats.Metrics`.
    pub metrics: Option<RUV2Metrics>,
    /// Go `RURuntimeStats.Weights`.
    pub weights: RUV2Weights,
    /// Go `RURuntimeStats.RUVersion`.
    pub ru_version: tidb_pd_client::rm_client::RuVersion,
}

impl RuRuntimeStats {
    /// Go `RURuntimeStats.String`.
    #[must_use]
    pub fn string(&self) -> String {
        let format = |value: f64| tidb_goruntime::go_strconv::format_float(value, b'f', 2, 64);
        if self.ru_version == tidb_pd_client::rm_client::RuVersion::V2 {
            let (tikv_ru, tiflash_ru) = self.ru_details.as_ref().map_or((0.0, 0.0), |details| {
                (details.tikv_ru_v2(), details.tiflash_ru())
            });
            let total_ru = total_ru(self.metrics.as_ref(), self.weights, tikv_ru, tiflash_ru);
            if total_ru == 0.0 {
                return String::new();
            }
            return format!("RU:{}", format(total_ru));
        }
        match &self.ru_details {
            Some(details) => format!("RU:{}", format(details.read_ru() + details.write_ru())),
            None => String::new(),
        }
    }

    /// Go `RURuntimeStats.Clone`.
    #[must_use]
    pub fn clone_stats(&self) -> Self {
        Self {
            ru_details: self.ru_details.as_ref().map(RuDetails::cloned),
            metrics: self.metrics.clone(),
            weights: self.weights,
            ru_version: self.ru_version,
        }
    }

    /// Go `RURuntimeStats.Merge`.
    pub fn merge(&mut self, other: &Self) {
        match (&self.ru_details, &other.ru_details) {
            (Some(details), Some(other)) => details.merge(other),
            (None, Some(other)) => self.ru_details = Some(other.cloned()),
            _ => {}
        }
        match &self.metrics {
            Some(metrics) => {
                if let Some(other) = &other.metrics {
                    metrics.merge(other);
                }
            }
            None => self.metrics = other.metrics.clone(),
        }
        if self.weights == RUV2Weights::default() {
            self.weights = other.weights;
        }
        if self.ru_version == tidb_pd_client::rm_client::RuVersion::UNSPECIFIED {
            self.ru_version = other.ru_version;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ru_runtime_stats(
        ru_details: Option<RuDetails>,
        ru_version: tidb_pd_client::rm_client::RuVersion,
    ) -> RuRuntimeStats {
        RuRuntimeStats {
            ru_details,
            metrics: Some(RUV2Metrics::new()),
            weights: default_ruv2_weights_for_test(),
            ru_version,
        }
    }

    fn tiflash_and_tikv_ru(details: &RuDetails) {
        details.add_tikv_ru_v2(200.0);
        details.update_tiflash(&tikv_client::proto::resource_manager::Consumption {
            r_r_u: 100.0,
            w_r_u: 200.0,
            ..Default::default()
        });
    }

    /// Port of Go `TestRURuntimeStatsStringIncludesTiFlashRU` and
    /// `TestRURuntimeStatsStringV2`.
    #[test]
    fn ru_runtime_stats_string_v2() {
        let stats = ru_runtime_stats(
            Some(RuDetails::new()),
            tidb_pd_client::rm_client::RuVersion::V2,
        );
        tiflash_and_tikv_ru(stats.ru_details.as_ref().unwrap());
        assert_eq!(stats.string(), "RU:500.00");
    }

    /// Port of Go `TestRURuntimeStatsStringV2ZeroRU`.
    #[test]
    fn ru_runtime_stats_string_v2_zero_ru() {
        let stats = ru_runtime_stats(None, tidb_pd_client::rm_client::RuVersion::V2);
        assert_eq!(stats.string(), "");
    }

    /// Port of Go `TestRURuntimeStatsStringV1`, `TestRURuntimeStatsStringV1NilDetails`
    /// and `TestRURuntimeStatsStringDefaultVersion`.
    #[test]
    fn ru_runtime_stats_string_v1() {
        let details = || Some(RuDetails::new_with(10.5, 20.3, std::time::Duration::ZERO));
        let v1 = ru_runtime_stats(details(), tidb_pd_client::rm_client::RuVersion::V1);
        assert_eq!(v1.string(), "RU:30.80");
        let nil = ru_runtime_stats(None, tidb_pd_client::rm_client::RuVersion::V1);
        assert_eq!(nil.string(), "");
        let default = ru_runtime_stats(details(), tidb_pd_client::rm_client::RuVersion::UNSPECIFIED);
        assert_eq!(default.string(), "RU:30.80");
    }

    /// Port of Go `TestRURuntimeStatsClonePreservesRUVersion` and
    /// `TestRURuntimeStatsCloneNilPreservesZeroVersion`.
    #[test]
    fn ru_runtime_stats_clone_preserves_ru_version() {
        let stats = ru_runtime_stats(
            Some(RuDetails::new_with(10.0, 20.0, std::time::Duration::ZERO)),
            tidb_pd_client::rm_client::RuVersion::V1,
        );
        let cloned = stats.clone_stats();
        assert_eq!(cloned.ru_version, tidb_pd_client::rm_client::RuVersion::V1);
        assert_eq!(cloned.string(), stats.string());
        assert_eq!(
            RuRuntimeStats::default().clone_stats().ru_version,
            tidb_pd_client::rm_client::RuVersion::UNSPECIFIED
        );
    }

    /// Port of Go `TestRURuntimeStatsMergeRUVersion` and
    /// `TestRURuntimeStatsMergeKeepsExistingRUVersion`, plus the details merge.
    #[test]
    fn ru_runtime_stats_merge() {
        let mut dst = ru_runtime_stats(None, tidb_pd_client::rm_client::RuVersion::UNSPECIFIED);
        let src = ru_runtime_stats(
            Some(RuDetails::new_with(1.0, 2.0, std::time::Duration::ZERO)),
            tidb_pd_client::rm_client::RuVersion::V2,
        );
        dst.merge(&src);
        assert_eq!(dst.ru_version, tidb_pd_client::rm_client::RuVersion::V2);
        assert_eq!(dst.ru_details.as_ref().unwrap().read_ru(), 1.0);
        dst.merge(&src);
        assert_eq!(dst.ru_details.as_ref().unwrap().write_ru(), 4.0);

        let mut keep = ru_runtime_stats(None, tidb_pd_client::rm_client::RuVersion::V1);
        keep.merge(&src);
        assert_eq!(keep.ru_version, tidb_pd_client::rm_client::RuVersion::V1);
    }

    /// Go `defaultRUV2WeightsForTest`, sourced from
    /// `config.DefaultRUV2Config()`.
    fn default_ruv2_weights_for_test() -> RUV2Weights {
        let config = tidb_config::config_tree::RuV2Config::default();
        RUV2Weights {
            ru_scale: config.ru_scale,
            result_chunk_cells: config.result_chunk_cells,
            executor_l1: config.executor_l1,
            executor_l2: config.executor_l2,
            executor_l3: config.executor_l3,
            executor_l5_insert_rows: config.executor_l5_insert_rows,
            plan_cnt: config.plan_cnt,
            plan_derive_stats_paths: config.plan_derive_stats_paths,
            resource_manager_read_cnt: config.resource_manager_read_cnt,
            resource_manager_write_cnt: config.resource_manager_write_cnt,
            write_keys: config.write_keys,
            session_parser_total: config.session_parser_total,
            txn_cnt: config.txn_cnt,
        }
    }

    /// Go `require.InEpsilon`: relative error of `actual` against `expected`
    /// must not exceed `epsilon`.
    fn assert_in_epsilon(expected: f64, actual: f64, epsilon: f64) {
        let rel = ((expected - actual) / expected).abs();
        assert!(
            rel <= epsilon,
            "expected {expected}, got {actual} (relative error {rel} > {epsilon})"
        );
    }

    /// Port of Go `TestRUV2MetricsSnapshotCalculateRUValues`, including its
    /// "zero scale stays zero", "bypass keeps total zero", and "nil metrics
    /// keep tikv and tiflash ru" subtests. The Go "known executor labels
    /// avoid per statement map allocations" subtest (`testing.AllocsPerRun`)
    /// is not portable and is skipped.
    #[test]
    fn ruv2_metrics_snapshot_calculate_ru_values() {
        let weights = default_ruv2_weights_for_test();
        let metrics = RUV2Metrics::new();
        metrics.add_result_chunk_cells(1000);
        metrics.add_executor_metric(1, "TableReader", 5);
        metrics.add_executor_metric(1, "Projection", 7);
        metrics.add_executor_metric(2, "Selection", 11);
        metrics.add_executor_metric(3, "HashJoin", 13);
        metrics.add_executor_l_5_insert_rows(17);
        metrics.add_plan_cnt(19);
        metrics.add_plan_derive_stats_paths(23);
        metrics.add_resource_manager_read_cnt(29);
        metrics.add_resource_manager_write_cnt(31);
        metrics.add_write_keys(3);
        metrics.add_write_size(66);
        metrics.add_session_parser_total(37);
        metrics.add_txn_cnt(41);
        metrics.add_tikv_kv_engine_cache_miss(43);
        metrics.add_tikv_coprocessor_work_total("BatchSelection", 53);
        metrics.add_tikv_coprocessor_work_total("BatchTopN", 59);
        metrics.add_tikv_coprocessor_executor_iterations(61);
        metrics.add_tikv_coprocessor_response_bytes(67);
        metrics.add_tikv_raftstore_store_write_trigger_wb(71);
        metrics.add_tikv_storage_processed_keys_batch_get(73);
        metrics.add_tikv_storage_processed_keys_get(79);

        let tidb_ru = metrics.calculate_ru_values(weights);
        let tikv_ru = 157_258.0_f64;
        let tiflash_ru = 24_680.0_f64;
        let total = total_ru(Some(&metrics), weights, tikv_ru, tiflash_ru);
        assert_in_epsilon(42.285_178_330_9, tidb_ru, 0.01);
        assert_in_epsilon(157_258.0, tikv_ru, 0.01);
        assert_in_epsilon(24_680.0, tiflash_ru, 0.01);
        assert_in_epsilon(181_980.285_178_330_9, total, 0.01);
        assert_eq!(3, metrics.write_keys());
        assert_eq!(66, metrics.write_size());

        // Go subtest "zero scale stays zero".
        let mut zero_scale_weights = weights;
        zero_scale_weights.ru_scale = 0.0;
        assert_eq!(0.0, metrics.calculate_ru_values(zero_scale_weights));
        assert_eq!(
            tikv_ru + tiflash_ru,
            total_ru(Some(&metrics), zero_scale_weights, tikv_ru, tiflash_ru)
        );

        // Go subtest "bypass keeps total zero".
        let bypassed = RUV2Metrics::new();
        bypassed.set_bypass(true);
        bypassed.add_result_chunk_cells(1000);
        bypassed.add_plan_cnt(2);

        assert_eq!(0.0, bypassed.calculate_ru_values(weights));
        assert_eq!(0.0, total_ru(Some(&bypassed), weights, tikv_ru, tiflash_ru));
        let (total, detail) = format_ruv_2_summary(Some(&bypassed), weights, tikv_ru, tiflash_ru);
        assert!(total.is_empty());
        assert!(detail.is_empty());

        // Go subtest "nil metrics keep tikv and tiflash ru".
        assert_eq!(
            tikv_ru + tiflash_ru,
            total_ru(None, weights, tikv_ru, tiflash_ru)
        );
    }

    /// The remaining `format_ruv_2_summary` arms Go's fixture leaves cold:
    /// nil metrics with zero RU renders nothing, bypass renders nothing,
    /// and non-zero counters render weighted tidb_ru plus the int and
    /// label-map arms in Go's arm order.
    #[test]
    fn format_ruv2_summary_arm_coverage() {
        let weights = RUV2Weights {
            ru_scale: 1.0,
            plan_cnt: 2.0,
            ..RUV2Weights::default()
        };
        assert_eq!(
            (String::new(), String::new()),
            format_ruv_2_summary(None, weights, 0.0, 0.0)
        );

        let bypassed = RUV2Metrics::new();
        bypassed.set_bypass(true);
        assert_eq!(
            (String::new(), String::new()),
            format_ruv_2_summary(Some(&bypassed), weights, 3.0, 0.0)
        );

        let metrics = RUV2Metrics::new();
        metrics.add_plan_cnt(5);
        metrics.add_executor_metric(1, "TableReader", 3);
        metrics.add_executor_metric(1, "Zero", 0);
        let (total, detail) = format_ruv_2_summary(Some(&metrics), weights, 1.0, 0.5);
        assert_eq!("11.50", total);
        assert_eq!(
            "total_ru:11.50, tidb_ru:10.00, tikv_ru:1.00, tiflash_ru:0.50, \
             executor_l1:{TableReader:3}, plan_cnt:5",
            detail
        );
    }

    /// Port of Go `TestUpdateRUV2MetricsFromCommitDetails`.
    #[test]
    fn update_ruv2_metrics_from_commit_details_test() {
        let metrics = RUV2Metrics::new();
        let weights = default_ruv2_weights_for_test();
        let before_ru = metrics.calculate_ru_values(weights);

        update_ruv_2_metrics_from_commit_details(
            Some(&metrics),
            Some(&CommitDetails {
                write_keys: 3,
                write_size: 66,
                ..CommitDetails::default()
            }),
        );

        assert_eq!(3, metrics.write_keys());
        assert_eq!(66, metrics.write_size());
        assert_in_epsilon(
            before_ru + 3.0 * weights.write_keys * weights.ru_scale,
            metrics.calculate_ru_values(weights),
            0.01,
        );

        let detail = format_ruv_2_metrics(Some(&metrics), weights, 0.0, 0.0);
        assert!(detail.contains("write_keys:3"), "detail: {detail}");
        assert!(detail.contains("write_size:66"), "detail: {detail}");

        let bypassed = RUV2Metrics::new();
        bypassed.set_bypass(true);
        update_ruv_2_metrics_from_commit_details(
            Some(&bypassed),
            Some(&CommitDetails {
                write_keys: 1,
                write_size: 2,
                ..CommitDetails::default()
            }),
        );
        assert_eq!(0, bypassed.write_keys());
        assert_eq!(0, bypassed.write_size());
    }

    /// Port of Go `TestRUV2MetricsSnapshotFreezesRUValues`.
    #[test]
    fn ruv2_metrics_snapshot_freezes_ru_values() {
        let weights = default_ruv2_weights_for_test();
        let metrics = RUV2Metrics::new();
        metrics.add_result_chunk_cells(1000);
        metrics.add_plan_cnt(2);

        let baseline = metrics.calculate_ru_values(weights);

        let mut updated = weights;
        updated.result_chunk_cells *= 10.0;
        updated.plan_cnt *= 10.0;

        assert_ne!(baseline, metrics.calculate_ru_values(updated));
    }

    /// Port of Go `TestUpdateRUV2MetricsFromRUV2`.
    #[test]
    fn update_ruv2_metrics_from_ruv2_test() {
        let metrics = RUV2Metrics::new();
        update_ruv_2_metrics_from_ruv_2(
            Some(&metrics),
            Some(&Ruv2 {
                read_rpc_count: 2,
                write_rpc_count: 3,
                kv_engine_cache_miss: 5,
                coprocessor_executor_iterations: 7,
                coprocessor_response_bytes: 11,
                raftstore_store_write_trigger_wb_bytes: 13,
                storage_processed_keys_batch_get: 17,
                storage_processed_keys_get: 19,
                executor_inputs: Some(ExecutorInputs {
                    tikv_coprocessor_executor_work_total_batch_index_scan: 23,
                    tikv_coprocessor_executor_work_total_batch_table_scan: 29,
                    tikv_coprocessor_executor_work_total_batch_selection: 31,
                    tikv_coprocessor_executor_work_total_batch_top_n: 37,
                    tikv_coprocessor_executor_work_total_batch_limit: 41,
                    tikv_coprocessor_executor_work_total_batch_simple_aggr: 43,
                    tikv_coprocessor_executor_work_total_batch_fast_hash_aggr: 47,
                }),
            }),
        );
        assert_eq!(2, metrics.resource_manager_read_cnt());
        assert_eq!(3, metrics.resource_manager_write_cnt());
        assert_eq!(5, metrics.tikv_kv_engine_cache_miss());
        assert_eq!(7, metrics.tikv_coprocessor_executor_iterations());
        assert_eq!(11, metrics.tikv_coprocessor_response_bytes());
        assert_eq!(13, metrics.tikv_raftstore_store_write_trigger_wb());
        assert_eq!(17, metrics.tikv_storage_processed_keys_batch_get());
        assert_eq!(19, metrics.tikv_storage_processed_keys_get());

        let detail = format_ruv_2_metrics(Some(&metrics), default_ruv2_weights_for_test(), 0.0, 0.0);
        assert!(
            detail.contains("resource_manager_read_cnt:2"),
            "detail: {detail}"
        );
        assert!(
            detail.contains("resource_manager_write_cnt:3"),
            "detail: {detail}"
        );
        assert!(
            detail.contains("tikv_storage_processed_keys_batch_get:17"),
            "detail: {detail}"
        );
        assert!(
            detail.contains("tikv_storage_processed_keys_get:19"),
            "detail: {detail}"
        );
        assert!(detail.contains("BatchFastHashAggr:47"), "detail: {detail}");
    }

    /// Port of Go `TestSyncRUV2MetricsFromRUDetailsIncremental`.
    #[test]
    fn sync_ruv2_metrics_from_ru_details_incremental() {
        let metrics = RUV2Metrics::new();
        let ru_details = RuDetails::new();
        ru_details.add_ru_v2(Some(&Ruv2 {
            read_rpc_count: 2,
            write_rpc_count: 3,
            kv_engine_cache_miss: 5,
            raftstore_store_write_trigger_wb_bytes: 17,
            storage_processed_keys_batch_get: 7,
            storage_processed_keys_get: 19,
            executor_inputs: Some(ExecutorInputs {
                tikv_coprocessor_executor_work_total_batch_index_scan: 11,
                tikv_coprocessor_executor_work_total_batch_fast_hash_aggr: 23,
                ..ExecutorInputs::default()
            }),
            ..Ruv2::default()
        }));

        // First drain picks up all counters.
        sync_ruv_2_metrics_from_ru_details(Some(&metrics), Some(&ru_details));
        assert_eq!(2, metrics.resource_manager_read_cnt());
        assert_eq!(3, metrics.resource_manager_write_cnt());
        assert_eq!(5, metrics.tikv_kv_engine_cache_miss());
        assert_eq!(17, metrics.tikv_raftstore_store_write_trigger_wb());
        assert_eq!(7, metrics.tikv_storage_processed_keys_batch_get());
        assert_eq!(19, metrics.tikv_storage_processed_keys_get());

        // Second drain without new data is a no-op.
        sync_ruv_2_metrics_from_ru_details(Some(&metrics), Some(&ru_details));
        assert_eq!(2, metrics.resource_manager_read_cnt());
        assert_eq!(3, metrics.resource_manager_write_cnt());

        // New counters accumulate after the first drain.
        ru_details.add_ru_v2(Some(&Ruv2 {
            read_rpc_count: 10,
            storage_processed_keys_batch_get: 100,
            ..Ruv2::default()
        }));
        sync_ruv_2_metrics_from_ru_details(Some(&metrics), Some(&ru_details));
        assert_eq!(12, metrics.resource_manager_read_cnt());
        assert_eq!(107, metrics.tikv_storage_processed_keys_batch_get());

        let detail = format_ruv_2_metrics(Some(&metrics), default_ruv2_weights_for_test(), 0.0, 0.0);
        assert!(
            detail.contains("resource_manager_read_cnt:12"),
            "detail: {detail}"
        );
        assert!(
            detail.contains("resource_manager_write_cnt:3"),
            "detail: {detail}"
        );
        assert!(
            detail.contains("tikv_storage_processed_keys_batch_get:107"),
            "detail: {detail}"
        );
        assert!(
            detail.contains("tikv_storage_processed_keys_get:19"),
            "detail: {detail}"
        );
        assert!(detail.contains("BatchIndexScan:11"), "detail: {detail}");
        assert!(detail.contains("BatchFastHashAggr:23"), "detail: {detail}");
    }

    /// Port of Go `TestSyncRUV2MetricsFromRUDetailsBypass`.
    #[test]
    fn sync_ruv2_metrics_from_ru_details_bypass() {
        let metrics = RUV2Metrics::new();
        metrics.set_bypass(true);
        let ru_details = RuDetails::new();
        ru_details.add_ru_v2(Some(&Ruv2 {
            storage_processed_keys_batch_get: 7,
            ..Ruv2::default()
        }));

        sync_ruv_2_metrics_from_ru_details(Some(&metrics), Some(&ru_details));
        assert_eq!(0, metrics.resource_manager_read_cnt());
        assert_eq!(0, metrics.resource_manager_write_cnt());
        assert_eq!(0, metrics.tikv_storage_processed_keys_batch_get());
    }

    /// Port of Go `TestUpdateRUV2MetricsFromRUV2Bypass`.
    #[test]
    fn update_ruv2_metrics_from_ruv2_bypass() {
        let metrics = RUV2Metrics::new();
        metrics.set_bypass(true);
        update_ruv_2_metrics_from_ruv_2(
            Some(&metrics),
            Some(&Ruv2 {
                read_rpc_count: 1,
                write_rpc_count: 1,
                storage_processed_keys_batch_get: 1,
                ..Ruv2::default()
            }),
        );
        assert_eq!(0, metrics.resource_manager_read_cnt());
        assert_eq!(0, metrics.resource_manager_write_cnt());
        assert_eq!(0, metrics.tikv_storage_processed_keys_batch_get());
    }

    /// Port of Go `TestExecutorMetricRecorderFastPath`.
    #[test]
    fn executor_metric_recorder_fast_path() {
        for label in [
            RUV2_LABEL_BATCH_POINT_GET_EXEC,
            RUV2_LABEL_POINT_GET_EXECUTOR,
            RUV2_LABEL_LIMIT_EXEC,
        ] {
            assert!(resolve_executor_metric(1, label).available(), "{label}");
        }

        assert!(!resolve_executor_metric(1, "Unknown").available());
        assert!(!resolve_executor_metric(2, "HashAggExec").available());
        assert!(!resolve_executor_metric(3, "SortExec").available());
        assert!(!resolve_executor_metric(0, RUV2_LABEL_BATCH_POINT_GET_EXEC).available());

        let zero = ExecutorMetricRecorder::default();
        assert!(!zero.available());

        let fast = RUV2Metrics::new();
        let slow = RUV2Metrics::new();
        resolve_executor_metric(1, RUV2_LABEL_BATCH_POINT_GET_EXEC).record(&fast, 7);
        resolve_executor_metric(1, RUV2_LABEL_POINT_GET_EXECUTOR).record(&fast, 3);
        resolve_executor_metric(1, RUV2_LABEL_LIMIT_EXEC).record(&fast, 5);
        slow.add_executor_metric(1, RUV2_LABEL_BATCH_POINT_GET_EXEC, 7);
        slow.add_executor_metric(1, RUV2_LABEL_POINT_GET_EXECUTOR, 3);
        slow.add_executor_metric(1, RUV2_LABEL_LIMIT_EXEC, 5);

        assert_eq!(slow.executor_l1.snapshot(), fast.executor_l1.snapshot());
    }

    /// Port of Go `TestFormatRUV2MetricsIncludesRUValuesFirst`.
    #[test]
    fn format_ruv2_metrics_includes_ru_values_first() {
        let weights = default_ruv2_weights_for_test();
        let metrics = RUV2Metrics::new();
        metrics.add_result_chunk_cells(1000);
        metrics.add_resource_manager_write_cnt(20);
        metrics.add_tikv_coprocessor_work_total("BatchTopN", 10);
        let (total, formatted) = format_ruv_2_summary(Some(&metrics), weights, 10987.0, 246.0);

        assert_eq!("11236.09", total);
        assert_eq!(
            total,
            format_ruv_2_total(Some(&metrics), weights, 10987.0, 246.0)
        );
        assert_eq!(
            formatted,
            format_ruv_2_metrics(Some(&metrics), weights, 10987.0, 246.0)
        );
        assert!(formatted.contains("tidb_ru:"));
        assert!(formatted.contains("tikv_ru:"));
        assert!(formatted.contains("tiflash_ru:"));
        assert!(formatted.contains("total_ru:"));
        assert!(formatted.starts_with("total_ru:"));

        let parts: Vec<&str> = formatted.split(", ").collect();
        assert_eq!(7, parts.len(), "formatted: {formatted}");
        assert_eq!("total_ru:11236.09", parts[0]);
        assert_eq!("tidb_ru:3.09", parts[1]);
        assert_eq!("tikv_ru:10987.00", parts[2]);
        assert_eq!("tiflash_ru:246.00", parts[3]);
    }
}
