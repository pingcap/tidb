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

//! Go `pkg/metrics/domain.go` (dashboard subset): schema cache and lease
//! families. The plan-replayer counters Go declares in stats.go live in
//! `tidb-stats-handle-metrics` here.
//!
//! Every definition mirrors its Go `pkg/metrics` declaration one for one
//! (name, help, labels). `init_dashboard_series` materializes the series
//! Go's subsystem startup writes, so the dashboards under
//! `pkg/metrics/grafana` resolve the same family set against the Rust node
//! as against Go master.
//!
//! Copyright note: metric names, help strings, and label schemas are
//! transcribed from the Apache-2.0-licensed pingcap/tidb source tree.

use prometheus::{Counter, CounterVec, Gauge, Histogram, HistogramOpts, HistogramVec, Opts};
use std::sync::LazyLock;
use tikv_client::metrics::{ShardedHistogram, ShardedHistogramVec};

/// Go `InfoCacheCounters` (`pkg/metrics`), sharded per thread: every
/// statement reads the latest schema.
pub static INFOCACHE_COUNTERS: LazyLock<tikv_client::metrics::ShardedCounterVec> = LazyLock::new(|| {
    crate::register(tikv_client::metrics::ShardedCounterVec::new(
        Opts::new(
            "tidb_domain_infocache_counters",
            "Counters of infoCache: get/hit.",
        ),
        &["action", "type"],
    ))
});

/// Counts latest-schema cache lookup attempts.
pub static INFOCACHE_GET_LATEST: LazyLock<tikv_client::metrics::ShardedCounter> =
    LazyLock::new(|| INFOCACHE_COUNTERS.with_label_values(&["get", "latest"]));

/// Counts schema-version cache lookup attempts.
pub static INFOCACHE_GET_VERSION: LazyLock<tikv_client::metrics::ShardedCounter> =
    LazyLock::new(|| INFOCACHE_COUNTERS.with_label_values(&["get", "version"]));

/// Counts snapshot-timestamp cache lookup attempts.
pub static INFOCACHE_GET_TS: LazyLock<tikv_client::metrics::ShardedCounter> =
    LazyLock::new(|| INFOCACHE_COUNTERS.with_label_values(&["get", "ts"]));

/// Counts latest-schema cache lookup hits.
pub static INFOCACHE_HIT_LATEST: LazyLock<tikv_client::metrics::ShardedCounter> =
    LazyLock::new(|| INFOCACHE_COUNTERS.with_label_values(&["hit", "latest"]));

/// Counts schema-version cache lookup hits.
pub static INFOCACHE_HIT_VERSION: LazyLock<tikv_client::metrics::ShardedCounter> =
    LazyLock::new(|| INFOCACHE_COUNTERS.with_label_values(&["hit", "version"]));

/// Counts snapshot-timestamp cache lookup hits.
pub static INFOCACHE_HIT_TS: LazyLock<tikv_client::metrics::ShardedCounter> =
    LazyLock::new(|| INFOCACHE_COUNTERS.with_label_values(&["hit", "ts"]));

/// Go `InfoSchemaV2CacheCounter` (`pkg/metrics`).
///
/// Counted at every catalog lookup from every worker: sharded per thread.
pub static INFOSCHEMA_V2_CACHE_COUNTER: LazyLock<tikv_client::metrics::ShardedCounterVec> = LazyLock::new(|| {
    crate::register(tikv_client::metrics::ShardedCounterVec::new(
        Opts::new(
            "tidb_domain_infoschema_v2_cache",
            "infoschema cache v2 hit, evict and miss number",
        ),
        &["type"],
    ))
});

/// Go `InfoSchemaV2CacheCount` (`pkg/metrics`).
pub static INFOSCHEMA_V2_CACHE_COUNT: LazyLock<Gauge> = LazyLock::new(|| {
    crate::register(Gauge::with_opts(Opts::new(
        "tidb_domain_infoschema_v2_cache_count",
        "infoschema cache v2 table count",
    )))
});

/// Go `InfoSchemaV2CacheLimit` (`pkg/metrics`).
pub static INFOSCHEMA_V2_CACHE_LIMIT: LazyLock<Gauge> = LazyLock::new(|| {
    crate::register(Gauge::with_opts(Opts::new(
        "tidb_domain_infoschema_v2_cache_limit",
        "infoschema cache v2 limit",
    )))
});

/// Go `InfoSchemaV2CacheSize` (`pkg/metrics`).
pub static INFOSCHEMA_V2_CACHE_SIZE: LazyLock<Gauge> = LazyLock::new(|| {
    crate::register(Gauge::with_opts(Opts::new(
        "tidb_domain_infoschema_v2_cache_size",
        "infoschema cache v2 size",
    )))
});

/// Go `LeaseExpireTime` (`pkg/metrics`).
pub static LEASE_EXPIRE_TIME: LazyLock<Gauge> = LazyLock::new(|| {
    crate::register(Gauge::with_opts(Opts::new(
        "tidb_domain_lease_expire_time",
        "When the last time the lease is expired, it is in seconds",
    )))
});

/// Go `LoadSchemaCounter` (`pkg/metrics`).
pub static LOAD_SCHEMA_COUNTER: LazyLock<CounterVec> = LazyLock::new(|| {
    crate::register(CounterVec::new(
        Opts::new("tidb_domain_load_schema_total", "Counter of load schema"),
        &["type"],
    ))
});

/// Go `infoschema_metrics.LoadSchemaCounterSnapshot`.
pub static LOAD_SCHEMA_COUNTER_SNAPSHOT: LazyLock<Counter> =
    LazyLock::new(|| LOAD_SCHEMA_COUNTER.with_label_values(&["snapshot"]));

/// Go `LoadPrivilegeCounter`, by [`crate::ret_label`].
pub static LOAD_PRIVILEGE_COUNTER: LazyLock<CounterVec> = LazyLock::new(|| {
    crate::register(CounterVec::new(
        Opts::new("tidb_domain_load_privilege_total", "Counter of load privilege"),
        &["type"],
    ))
});

/// Go `LoadSysVarCacheCounter`, by [`crate::ret_label`].
pub static LOAD_SYS_VAR_CACHE_COUNTER: LazyLock<CounterVec> = LazyLock::new(|| {
    crate::register(CounterVec::new(
        Opts::new("tidb_domain_load_sysvarcache_total", "Counter of load sysvar cache"),
        &["type"],
    ))
});

/// Materializes the series Go's subsystem startup writes, mirroring the
/// exported label combinations exactly.
pub fn init_dashboard_series() {
    LazyLock::force(&TABLE_BY_NAME_HIT_DURATION);
    LazyLock::force(&TABLE_BY_NAME_MISS_DURATION);
    LazyLock::force(&INFOCACHE_GET_LATEST);
    LazyLock::force(&INFOCACHE_GET_VERSION);
    LazyLock::force(&INFOCACHE_GET_TS);
    LazyLock::force(&INFOCACHE_HIT_LATEST);
    LazyLock::force(&INFOCACHE_HIT_VERSION);
    LazyLock::force(&INFOCACHE_HIT_TS);
    let _ = INFOSCHEMA_V2_CACHE_COUNTER.with_label_values(&["evict"]);
    LazyLock::force(&INFOSCHEMA_V2_CACHE_COUNT);
    LazyLock::force(&INFOSCHEMA_V2_CACHE_LIMIT);
    LazyLock::force(&INFOSCHEMA_V2_CACHE_SIZE);
    LazyLock::force(&LEASE_EXPIRE_TIME);
    LazyLock::force(&LOAD_SCHEMA_COUNTER_SNAPSHOT);
    LazyLock::force(&LOAD_SCHEMA_DURATION_TOTAL);
    LazyLock::force(&LOAD_SCHEMA_DURATION_LOAD_DIFF);
    LazyLock::force(&LOAD_SCHEMA_DURATION_LOAD_ALL);
}

/// Go `LoadSchemaDuration` (`pkg/metrics`).
pub static DOMAIN_LOAD_SCHEMA_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    crate::register(HistogramVec::new(
        HistogramOpts::new(
            "tidb_domain_load_schema_duration_seconds",
            "Bucketed histogram of processing time (s) in load schema.",
        )
        .buckets(prometheus::exponential_buckets(0.001, 2.0, 20).expect("valid buckets")),
        &["action"],
    ))
});

/// Go `infoschema_metrics.LoadSchemaDurationTotal`.
pub static LOAD_SCHEMA_DURATION_TOTAL: LazyLock<Histogram> =
    LazyLock::new(|| DOMAIN_LOAD_SCHEMA_DURATION.with_label_values(&["total"]));

/// Go `infoschema_metrics.LoadSchemaDurationLoadDiff`.
pub static LOAD_SCHEMA_DURATION_LOAD_DIFF: LazyLock<Histogram> =
    LazyLock::new(|| DOMAIN_LOAD_SCHEMA_DURATION.with_label_values(&["load-diff"]));

/// Go `infoschema_metrics.LoadSchemaDurationLoadAll`.
pub static LOAD_SCHEMA_DURATION_LOAD_ALL: LazyLock<Histogram> =
    LazyLock::new(|| DOMAIN_LOAD_SCHEMA_DURATION.with_label_values(&["load-all"]));

/// Go `TableByNameDuration` (`pkg/metrics`).
pub static TABLE_BY_NAME_DURATION: LazyLock<ShardedHistogramVec> = LazyLock::new(|| {
    crate::register(ShardedHistogramVec::new(
        HistogramOpts::new(
            "tidb_infoschema_table_by_name_duration_nanoseconds",
            "infoschema v2 TableByName API duration",
        )
        .buckets(prometheus::exponential_buckets(1.0, 2.0, 30).expect("valid buckets")),
        &["type"],
    ))
});

/// Go `TableByNameHitDuration`.
pub static TABLE_BY_NAME_HIT_DURATION: LazyLock<ShardedHistogram> =
    LazyLock::new(|| TABLE_BY_NAME_DURATION.with_label_values(&["hit"]));

/// Go `TableByNameMissDuration`.
pub static TABLE_BY_NAME_MISS_DURATION: LazyLock<ShardedHistogram> =
    LazyLock::new(|| TABLE_BY_NAME_DURATION.with_label_values(&["miss"]));

/// The (fq name, help, kind) of every histogram family in this module,
/// for the exposition header shim that mirrors Go's registered-family output.
pub fn histogram_definitions() -> Vec<(&'static str, &'static str)> {
    vec![
        (
            "tidb_domain_load_schema_duration_seconds",
            "Bucketed histogram of processing time (s) in load schema.",
        ),
        (
            "tidb_infoschema_table_by_name_duration_nanoseconds",
            "infoschema v2 TableByName API duration",
        ),
    ]
}
