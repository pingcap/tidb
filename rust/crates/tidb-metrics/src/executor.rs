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

//! Go `pkg/metrics/executor.go`: the executor families the TiDB-Overview and TiDB-Query dashboards read.
//!
//! Every definition mirrors its Go `pkg/metrics` declaration one for one
//! (name, help, labels). `init_dashboard_series` materializes the series
//! Go's subsystem startup writes, so the dashboards under
//! `pkg/metrics/grafana` resolve the same family set against the Rust node
//! as against Go master.
//!
//! Copyright note: metric names, help strings, and label schemas are
//! transcribed from the Apache-2.0-licensed pingcap/tidb source tree.

use prometheus::{Counter, CounterVec, GaugeVec, HistogramOpts, HistogramVec, Opts};
use std::sync::LazyLock;

fn register<C: prometheus::core::Collector + Clone + 'static>(
    collector: prometheus::Result<C>,
) -> C {
    let collector = collector.expect("valid metric definition");
    prometheus::default_registry()
        .register(Box::new(collector.clone()))
        .expect("metric registered once");
    collector
}

/// Go `AffectedRowsCounter` (`pkg/metrics`).
pub static AFFECTED_ROWS: LazyLock<CounterVec> = LazyLock::new(|| {
    register(CounterVec::new(
        Opts::new(
            "tidb_executor_affected_rows",
            "Counters of server affected rows.",
        ),
        &["sql_type"],
    ))
});

/// Go `AffectedRowsCounterInsert`, bound in `InitExecutorMetrics`.
pub static AFFECTED_ROWS_COUNTER_INSERT: LazyLock<Counter> = LazyLock::new(|| AFFECTED_ROWS.with_label_values(&["Insert"]));
/// Go `AffectedRowsCounterUpdate`, bound in `InitExecutorMetrics`.
pub static AFFECTED_ROWS_COUNTER_UPDATE: LazyLock<Counter> = LazyLock::new(|| AFFECTED_ROWS.with_label_values(&["Update"]));
/// Go `AffectedRowsCounterDelete`, bound in `InitExecutorMetrics`.
pub static AFFECTED_ROWS_COUNTER_DELETE: LazyLock<Counter> = LazyLock::new(|| AFFECTED_ROWS.with_label_values(&["Delete"]));
/// Go `AffectedRowsCounterReplace`, bound in `InitExecutorMetrics`.
pub static AFFECTED_ROWS_COUNTER_REPLACE: LazyLock<Counter> = LazyLock::new(|| AFFECTED_ROWS.with_label_values(&["Replace"]));
/// Go `AffectedRowsCounterNTDMLUpdate`, bound in `InitExecutorMetrics`.
pub static AFFECTED_ROWS_COUNTER_NTDML_UPDATE: LazyLock<Counter> = LazyLock::new(|| AFFECTED_ROWS.with_label_values(&["NTDML-Update"]));
/// Go `AffectedRowsCounterNTDMLDelete`, bound in `InitExecutorMetrics`.
pub static AFFECTED_ROWS_COUNTER_NTDML_DELETE: LazyLock<Counter> = LazyLock::new(|| AFFECTED_ROWS.with_label_values(&["NTDML-Delete"]));
/// Go `AffectedRowsCounterNTDMLInsert`, bound in `InitExecutorMetrics`.
pub static AFFECTED_ROWS_COUNTER_NTDML_INSERT: LazyLock<Counter> = LazyLock::new(|| AFFECTED_ROWS.with_label_values(&["NTDML-Insert"]));
/// Go `AffectedRowsCounterNTDMLReplace`, bound in `InitExecutorMetrics`.
pub static AFFECTED_ROWS_COUNTER_NTDML_REPLACE: LazyLock<Counter> = LazyLock::new(|| AFFECTED_ROWS.with_label_values(&["NTDML-Replace"]));
/// Go `AffectedRowsCounterPurgeMLog`, bound in `InitExecutorMetrics`.
pub static AFFECTED_ROWS_COUNTER_PURGE_MLOG: LazyLock<Counter> = LazyLock::new(|| AFFECTED_ROWS.with_label_values(&["PurgeMLog"]));
/// Go `AffectedRowsCounterRefreshMV`, bound in `InitExecutorMetrics`.
pub static AFFECTED_ROWS_COUNTER_REFRESH_MV: LazyLock<Counter> = LazyLock::new(|| AFFECTED_ROWS.with_label_values(&["RefreshMV"]));

/// Go `ExecutorCounter` (`pkg/metrics`).
pub static EXPENSIVE_TOTAL: LazyLock<CounterVec> = LazyLock::new(|| {
    register(CounterVec::new(
        Opts::new(
            "tidb_executor_expensive_total",
            "Counter of Expensive Executors.",
        ),
        &["type"],
    ))
});

/// Go `IndexLookUpCopTaskCount` (`pkg/metrics`).
pub static INDEX_LOOKUP_COP_TASK_COUNT: LazyLock<CounterVec> = LazyLock::new(|| {
    register(CounterVec::new(
        Opts::new(
            "tidb_executor_index_lookup_cop_task_count",
            "Counter for index lookup cop tasks",
        ),
        &["type"],
    ))
});

/// Go `IndexLookRowsCounter` (`pkg/metrics`).
pub static INDEX_LOOKUP_ROWS: LazyLock<CounterVec> = LazyLock::new(|| {
    register(CounterVec::new(
        Opts::new(
            "tidb_executor_index_lookup_rows",
            "Counter of index lookup push-down rows.",
        ),
        &["type"],
    ))
});

/// Go `MppCoordinatorStats` (`pkg/metrics`).
pub static MPP_COORDINATOR_STATS: LazyLock<GaugeVec> = LazyLock::new(|| {
    register(GaugeVec::new(
        Opts::new(
            "tidb_executor_mpp_coordinator_stats",
            "Mpp Coordinator related stats",
        ),
        &["type"],
    ))
});

/// Go `NetworkTransmissionStats` (`pkg/metrics`).
pub static NETWORK_TRANSMISSION: LazyLock<CounterVec> = LazyLock::new(|| {
    register(CounterVec::new(
        Opts::new(
            "tidb_executor_network_transmission",
            "Counter of network transmission bytes.",
        ),
        &["type"],
    ))
});

/// Go `StmtNodeCounter` (`pkg/metrics`).
pub static STATEMENT_TOTAL: LazyLock<tikv_client::metrics::ShardedCounterVec> = LazyLock::new(|| {
    register(tikv_client::metrics::ShardedCounterVec::new(
        Opts::new("tidb_executor_statement_total", "Counter of StmtNode."),
        &["db", "resource_group", "type"],
    ))
});

/// Go `DbStmtNodeCounter`.
pub static DB_STATEMENT_TOTAL: LazyLock<tikv_client::metrics::ShardedCounterVec> = LazyLock::new(|| {
    register(tikv_client::metrics::ShardedCounterVec::new(
        Opts::new("tidb_executor_statement_db_total", "Counter of StmtNode by Database."),
        &["db", "type"],
    ))
});

/// Materializes the series Go's subsystem startup writes, mirroring the
/// exported label combinations exactly.
pub fn init_dashboard_series() {
    let _ = AFFECTED_ROWS.with_label_values(&["Delete"]);
    let _ = EXPENSIVE_TOTAL.with_label_values(&["HashAggExec"]);
    let _ = INDEX_LOOKUP_COP_TASK_COUNT.with_label_values(&["index_scan_normal"]);
    let _ = INDEX_LOOKUP_ROWS.with_label_values(&["index_lookup_push_down_hit"]);
    let _ = MPP_COORDINATOR_STATS.with_label_values(&["active"]);
    let _ = NETWORK_TRANSMISSION.with_label_values(&["received_tiflash_cross_zone"]);
    let _ = STATEMENT_TOTAL.with_label_values(&["", "default", "AnalyzeTable"]);
}

/// Go `IndexLookUpExecutorDuration` (`pkg/metrics`).
pub static INDEX_LOOKUP_EXECUTE_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    register(HistogramVec::new(
        HistogramOpts::new(
            "tidb_executor_index_lookup_execute_duration_seconds",
            "Bucketed histogram of processing time (s) in running index-lookup executor.",
        )
        .buckets(prometheus::exponential_buckets(0.0001, 2.0, 30).expect("valid buckets")),
        &["type"],
    ))
});

/// Go `IndexLookUpExecutorRowNumber` (`pkg/metrics`).
pub static INDEX_LOOKUP_ROW_NUMBER: LazyLock<HistogramVec> = LazyLock::new(|| {
    register(HistogramVec::new(
        HistogramOpts::new(
            "tidb_executor_index_lookup_row_number",
            "Row number for each index lookup executor",
        )
        .buckets(prometheus::exponential_buckets(1.0, 2.0, 10).expect("valid buckets")),
        &["type"],
    ))
});

/// Go `MppCoordinatorLatency` (`pkg/metrics`).
pub static MPP_COORDINATOR_LATENCY: LazyLock<HistogramVec> = LazyLock::new(|| {
    register(HistogramVec::new(
        HistogramOpts::new(
            "tidb_executor_mpp_coordinator_latency",
            "Bucketed histogram of processing time (ms) of mpp coordinator operations.",
        )
        .buckets(prometheus::exponential_buckets(0.001, 2.0, 28).expect("valid buckets")),
        &["type"],
    ))
});

/// Go `OngoingTxnDurationHistogram` (`pkg/metrics`).
pub static ONGOING_TXN_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    register(HistogramVec::new(
        HistogramOpts::new(
            "tidb_executor_ongoing_txn_duration_seconds",
            "Bucketed histogram of processing time (s) of ongoing transactions.",
        )
        .buckets(prometheus::exponential_buckets(60.0, 2.0, 15).expect("valid buckets")),
        &["type"],
    ))
});

/// The (fq name, help, kind) of every histogram family in this module,
/// for the exposition header shim that mirrors Go's registered-family output.
pub fn histogram_definitions() -> Vec<(&'static str, &'static str)> {
    vec![
        (
            "tidb_executor_index_lookup_execute_duration_seconds",
            "Bucketed histogram of processing time (s) in running index-lookup executor.",
        ),
        (
            "tidb_executor_index_lookup_row_number",
            "Row number for each index lookup executor",
        ),
        (
            "tidb_executor_mpp_coordinator_latency",
            "Bucketed histogram of processing time (ms) of mpp coordinator operations.",
        ),
        (
            "tidb_executor_ongoing_txn_duration_seconds",
            "Bucketed histogram of processing time (s) of ongoing transactions.",
        ),
    ]
}
