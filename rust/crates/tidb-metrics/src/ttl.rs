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

//! Go `pkg/metrics/ttl.go`.

use std::sync::LazyLock;

use prometheus::{Counter, CounterVec, GaugeVec, HistogramOpts, HistogramVec, Opts};

/// Go `TTLEventCounter` (`pkg/metrics/ttl.go`).
pub static TTL_EVENT_COUNTER: LazyLock<CounterVec> = LazyLock::new(|| {
    crate::register(CounterVec::new(
        Opts::new("tidb_server_ttl_event_count", "Counter of ttl event."),
        &["type"],
    ))
});

/// Go `TTLInsertRowsCount` (`pkg/metrics/ttl.go`).
pub static TTL_INSERT_ROWS_COUNT: LazyLock<Counter> = LazyLock::new(|| {
    crate::register(Counter::new(
        "tidb_server_ttl_insert_rows",
        "The count of TTL rows inserted",
    ))
});

/// Go `TTLJobStatus` (`pkg/metrics/ttl.go`).
pub static TTL_JOB_STATUS: LazyLock<GaugeVec> = LazyLock::new(|| {
    crate::register(GaugeVec::new(
        Opts::new(
            "tidb_server_ttl_job_status",
            "The jobs count in the specified status",
        ),
        &["type"],
    ))
});

/// Go `TTLPhaseTime` (`pkg/metrics/ttl.go`).
pub static TTL_PHASE_TIME: LazyLock<CounterVec> = LazyLock::new(|| {
    crate::register(CounterVec::new(
        Opts::new("tidb_server_ttl_phase_time", "The time spent in each phase"),
        &["phase", "type"],
    ))
});

/// Go `TTLProcessedExpiredRowsCounter` (`pkg/metrics/ttl.go`).
pub static TTL_PROCESSED_EXPIRED_ROWS_COUNTER: LazyLock<CounterVec> = LazyLock::new(|| {
    crate::register(CounterVec::new(
        Opts::new(
            "tidb_server_ttl_processed_expired_rows",
            "The count of expired rows processed in TTL jobs",
        ),
        &["result", "sql_type"],
    ))
});

/// Go `TTLTaskStatus` (`pkg/metrics/ttl.go`).
pub static TTL_TASK_STATUS: LazyLock<GaugeVec> = LazyLock::new(|| {
    crate::register(GaugeVec::new(
        Opts::new(
            "tidb_server_ttl_task_status",
            "The tasks count in the specified status",
        ),
        &["type"],
    ))
});

/// Go `TTLWatermarkDelay` (`pkg/metrics/ttl.go`).
pub static TTL_WATERMARK_DELAY: LazyLock<GaugeVec> = LazyLock::new(|| {
    crate::register(GaugeVec::new(
        Opts::new(
            "tidb_server_ttl_watermark_delay",
            "Bucketed delay time in seconds for TTL tables.",
        ),
        &["name", "type"],
    ))
});

/// Go `TTLQueryDuration` (`pkg/metrics/ttl.go`).
pub static TTL_QUERY_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    crate::register(HistogramVec::new(
        HistogramOpts::new(
            "tidb_server_ttl_query_duration",
            "Bucketed histogram of processing time (s) of handled TTL queries.",
        )
        .buckets(prometheus::exponential_buckets(0.01, 2.0, 20).expect("valid buckets")),
        &["sql_type", "result"],
    ))
});
