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

//! Go `pkg/metrics/stmtsummary.go`: statement-summary window gauges and the
//! evicted-log counter.
//!
//! Every definition mirrors its Go `pkg/metrics` declaration one for one
//! (name, help, labels). `init_dashboard_series` materializes the series
//! Go's subsystem startup writes, so the dashboards under
//! `pkg/metrics/grafana` resolve the same family set against the Rust node
//! as against Go master.
//!
//! Copyright note: metric names, help strings, and label schemas are
//! transcribed from the Apache-2.0-licensed pingcap/tidb source tree.

use prometheus::{CounterVec, Gauge, GaugeVec, Opts};
use std::sync::LazyLock;

/// Go `StmtSummaryWindowEvictedCount` (`pkg/metrics`).
pub static WINDOW_EVICTED_COUNT: LazyLock<GaugeVec> = LazyLock::new(|| {
    crate::register(GaugeVec::new(
        Opts::new(
            "tidb_stmt_summary_window_evicted_count",
            "The number of LRU evictions in the current statement summary window.",
        ),
        &["type"],
    ))
});

/// Go `StmtSummaryWindowRecordCount` (`pkg/metrics`).
pub static WINDOW_RECORD_COUNT: LazyLock<GaugeVec> = LazyLock::new(|| {
    crate::register(GaugeVec::new(
        Opts::new(
            "tidb_stmt_summary_window_record_count",
            "The number of statement summary records currently tracked by statement summary.",
        ),
        &["type"],
    ))
});

/// Go `StmtSummaryTypeV1`: the in-memory statement summary.
pub const STMT_SUMMARY_TYPE_V1: &str = "v1";
/// Go `StmtSummaryTypeV2`: the persistent statement summary.
pub const STMT_SUMMARY_TYPE_V2: &str = "v2";
/// Go `StmtSummaryEvictedLogResultPersisted`.
pub const STMT_SUMMARY_EVICTED_LOG_RESULT_PERSISTED: &str = "persisted";
/// Go `StmtSummaryEvictedLogResultDropped`.
pub const STMT_SUMMARY_EVICTED_LOG_RESULT_DROPPED: &str = "dropped";

/// Go `StmtSummaryEvictedLogCounter`.
pub static EVICTED_LOG_COUNTER: LazyLock<CounterVec> = LazyLock::new(|| {
    crate::register(CounterVec::new(
        Opts::new(
            "tidb_stmt_summary_evicted_log_total",
            "The number of v2 statement summary evicted-log records by result.",
        ),
        &["type", "result"],
    ))
});

/// Go `getStmtSummaryWindowMetricsLocked`'s two gauges of one type.
struct WindowGauges {
    record_count: Gauge,
    evicted_count: Gauge,
}

impl WindowGauges {
    fn new(typ: &str) -> Self {
        Self {
            record_count: WINDOW_RECORD_COUNT.with_label_values(&[typ]),
            evicted_count: WINDOW_EVICTED_COUNT.with_label_values(&[typ]),
        }
    }
}

static WINDOW_V1: LazyLock<WindowGauges> = LazyLock::new(|| WindowGauges::new(STMT_SUMMARY_TYPE_V1));
static WINDOW_V2: LazyLock<WindowGauges> = LazyLock::new(|| WindowGauges::new(STMT_SUMMARY_TYPE_V2));

/// Go `SetStmtSummaryWindowMetrics`.
pub fn set_stmt_summary_window_metrics(typ: &str, record_count: f64, evicted_count: f64) {
    let gauges = if typ == STMT_SUMMARY_TYPE_V2 { &*WINDOW_V2 } else { &*WINDOW_V1 };
    gauges.record_count.set(record_count);
    gauges.evicted_count.set(evicted_count);
}

/// Materializes the series Go's subsystem startup writes, mirroring the
/// exported label combinations exactly.
pub fn init_dashboard_series() {
    let _ = WINDOW_EVICTED_COUNT.with_label_values(&["v1"]);
    let _ = WINDOW_RECORD_COUNT.with_label_values(&["v1"]);
    LazyLock::force(&EVICTED_LOG_COUNTER);
}
