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

//! Go `pkg/metrics/ddl.go` (dashboard subset): DDL job and worker families.
//!
//! Every definition mirrors its Go `pkg/metrics` declaration one for one
//! (name, help, labels). `init_dashboard_series` materializes the series
//! Go's subsystem startup writes, so the dashboards under
//! `pkg/metrics/grafana` resolve the same family set against the Rust node
//! as against Go master.
//!
//! Copyright note: metric names, help strings, and label schemas are
//! transcribed from the Apache-2.0-licensed pingcap/tidb source tree.

use prometheus::{CounterVec, GaugeVec, HistogramOpts, HistogramVec, Opts};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

/// Go `SyncerInit`.
pub const SYNCER_INIT: &str = "init";
/// Go `SyncerRestart`.
pub const SYNCER_RESTART: &str = "restart";
/// Go `SyncerClear`.
pub const SYNCER_CLEAR: &str = "clear";
/// Go `SyncerRewatch`.
pub const SYNCER_REWATCH: &str = "rewatch";
/// Go `StateSyncerInit`.
pub const STATE_SYNCER_INIT: &str = "init_global_state";
/// Go `OwnerUpdateGlobalVersion`.
pub const OWNER_UPDATE_GLOBAL_VERSION: &str = "update_global_version";
/// Go `OwnerCheckAllVersions`.
pub const OWNER_CHECK_ALL_VERSIONS: &str = "check_all_versions";
/// Go `UpdateGlobalState`.
pub const UPDATE_GLOBAL_STATE: &str = "update_global_state";

/// Go `DDLRunningJobCount` (`pkg/metrics`).
/// Go `RetryableErrorCount`: retryable errors met by DDL's and DXF's retry
/// loops, by error text.
pub static RETRYABLE_ERROR_COUNT: LazyLock<CounterVec> = LazyLock::new(|| {
    crate::register(CounterVec::new(
        Opts::new("tidb_ddl_retryable_error_total", "Retryable error count during ddl."),
        &["type"],
    ))
});

/// Go `DDLRunningJobCount` (`pkg/metrics`).
pub static DDL_RUNNING_JOB_COUNT: LazyLock<GaugeVec> = LazyLock::new(|| {
    crate::register(GaugeVec::new(
        Opts::new("tidb_ddl_running_job_count", "Running DDL jobs count"),
        &["type"],
    ))
});

/// Go `JobsGauge` (`pkg/metrics`).
pub static JOBS_GAUGE: LazyLock<GaugeVec> = LazyLock::new(|| {
    crate::register(GaugeVec::new(
        Opts::new("tidb_ddl_waiting_jobs", "Gauge of jobs."),
        &["type"],
    ))
});

/// Go `DDLCounter` (`pkg/metrics`).
pub static DDL_COUNTER: LazyLock<CounterVec> = LazyLock::new(|| {
    crate::register(CounterVec::new(
        Opts::new(
            "tidb_ddl_worker_operation_total",
            "Counter of creating ddl/worker and isowner.",
        ),
        &["type"],
    ))
});

/// Go `HandleJobHistogram` (`pkg/metrics`).
pub static DDL_HANDLE_JOB_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    crate::register(HistogramVec::new(
        HistogramOpts::new(
            "tidb_ddl_handle_job_duration_seconds",
            "Bucketed histogram of processing time (s) of handle jobs",
        )
        .buckets(prometheus::exponential_buckets(0.01, 2.0, 24).expect("valid buckets")),
        &["type", "result"],
    ))
});

/// Go `DDLJobTableDuration` (`pkg/metrics`).
pub static DDL_JOB_TABLE_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    crate::register(HistogramVec::new(
        HistogramOpts::new(
            "tidb_ddl_job_table_duration_seconds",
            "Bucketed histogram of processing time (s) of the 3 DDL job tables",
        )
        .buckets(prometheus::exponential_buckets(0.001, 2.0, 20).expect("valid buckets")),
        &["type"],
    ))
});

/// Go `DDLWorkerHistogram` (`pkg/metrics`).
pub static DDL_WORKER_OPERATION_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    crate::register(HistogramVec::new(
        HistogramOpts::new(
            "tidb_ddl_worker_operation_duration_seconds",
            "Bucketed histogram of processing time (s) of ddl worker operations",
        )
        .buckets(prometheus::exponential_buckets(0.001, 2.0, 28).expect("valid buckets")),
        &["type", "action", "result"],
    ))
});

/// Go `DDLWorkerHistogram.WithLabelValues(operation, action, result).Observe(time.Since(start).Seconds())`.
pub fn observe_ddl_worker_operation(operation: &str, action: &str, result: &str, start: std::time::Instant) {
    DDL_WORKER_OPERATION_DURATION.with_label_values(&[operation, action, result]).observe(start.elapsed().as_secs_f64());
}

/// Go `DeploySyncerHistogram` (`pkg/metrics/ddl.go`): 1ms ~ 524s buckets.
pub static DDL_DEPLOY_SYNCER_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    crate::register(HistogramVec::new(
        HistogramOpts::new(
            "tidb_ddl_deploy_syncer_duration_seconds",
            "Bucketed histogram of processing time (s) of deploy syncer",
        )
        .buckets(prometheus::exponential_buckets(0.001, 2.0, 20).expect("valid buckets")),
        &["type", "result"],
    ))
});

/// Go `UpdateSelfVersionHistogram` (`pkg/metrics/ddl.go`).
pub static DDL_UPDATE_SELF_VER_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    crate::register(HistogramVec::new(
        HistogramOpts::new(
            "tidb_ddl_update_self_ver_duration_seconds",
            "Bucketed histogram of processing time (s) of update self version",
        )
        .buckets(prometheus::exponential_buckets(0.001, 2.0, 20).expect("valid buckets")),
        &["result"],
    ))
});

/// Go `OwnerHandleSyncerHistogram` (`pkg/metrics/ddl.go`).
pub static DDL_OWNER_HANDLE_SYNCER_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    crate::register(HistogramVec::new(
        HistogramOpts::new(
            "tidb_ddl_owner_handle_syncer_duration_seconds",
            "Bucketed histogram of processing time (s) of handle syncer",
        )
        .buckets(prometheus::exponential_buckets(0.001, 2.0, 20).expect("valid buckets")),
        &["type", "result"],
    ))
});

/// Go `LblAddIndex`, of [`BACKFILL_PROGRESS_GAUGE`].
pub const LBL_ADD_INDEX: &str = "add_index";
/// Go `LblAddIndexMerge`.
pub const LBL_ADD_INDEX_MERGE: &str = "add_index_merge_tmp";
/// Go `LblModifyColumn`.
pub const LBL_MODIFY_COLUMN: &str = "modify_column";
/// Go `LblReorgPartition`.
pub const LBL_REORG_PARTITION: &str = "reorganize_partition";
/// Go `LblAddIdxRate`, of [`BACKFILL_TOTAL_COUNTER`].
pub const LBL_ADD_IDX_RATE: &str = "add_idx_rate";
/// Go `LblMergeTmpIdxRate`.
pub const LBL_MERGE_TMP_IDX_RATE: &str = "merge_tmp_idx_rate";
/// Go `LblCleanupIdxRate`.
pub const LBL_CLEANUP_IDX_RATE: &str = "cleanup_idx_rate";
/// Go `LblUpdateColRate`.
pub const LBL_UPDATE_COL_RATE: &str = "update_col_rate";
/// Go `LblReorgPartitionRate`.
pub const LBL_REORG_PARTITION_RATE: &str = "reorg_partition_rate";

/// Go `BackfillTotalCounter`: the entries a backfill wrote.
pub static BACKFILL_TOTAL_COUNTER: LazyLock<CounterVec> = LazyLock::new(|| {
    crate::register(CounterVec::new(Opts::new("tidb_ddl_add_index_total", "Speed of add index"), &["type"]))
});

/// Go `BackfillProgressGauge`.
pub static BACKFILL_PROGRESS_GAUGE: LazyLock<GaugeVec> = LazyLock::new(|| {
    crate::register(GaugeVec::new(
        Opts::new("tidb_ddl_backfill_percentage_progress", "Percentage progress of backfill"),
        &["type"],
    ))
});

/// Go `backfillMetricsRegistry`: the type labels of each table's backfill
/// series, which go when its DDL job ends.
fn backfill_metrics_registry() -> MutexGuard<'static, HashMap<i64, HashSet<String>>> {
    static REGISTRY: LazyLock<Mutex<HashMap<i64, HashSet<String>>>> = LazyLock::new(Mutex::default);
    REGISTRY.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Go `generateReorgLabel`: several columns or indexes come joined by "+".
fn generate_reorg_label(label: &str, schema_name: &str, table_name: &str, col_or_idx_names: &str) -> String {
    let mut type_label = format!("{label}-{schema_name}-{table_name}");
    if !col_or_idx_names.is_empty() {
        type_label.push('-');
        type_label.push_str(col_or_idx_names);
    }
    type_label
}

/// Go `GetBackfillTotalByTableID`: the counter, tracked under `table_id` for
/// [`ddl_clear_backfill_metrics`].
pub fn get_backfill_total_by_table_id(
    table_id: i64,
    label: &str,
    schema_name: &str,
    table_name: &str,
    optional_col_or_idx_name: &str,
) -> prometheus::Counter {
    let type_label = generate_reorg_label(label, schema_name, table_name, optional_col_or_idx_name);
    let counter = BACKFILL_TOTAL_COUNTER.with_label_values(&[type_label.as_str()]);
    backfill_metrics_registry().entry(table_id).or_default().insert(type_label);
    counter
}

/// Go `GetBackfillProgressByTableID`.
pub fn get_backfill_progress_by_table_id(
    table_id: i64,
    label: &str,
    schema_name: &str,
    table_name: &str,
    optional_col_or_idx_name: &str,
) -> prometheus::Gauge {
    let type_label = generate_reorg_label(label, schema_name, table_name, optional_col_or_idx_name);
    let gauge = BACKFILL_PROGRESS_GAUGE.with_label_values(&[type_label.as_str()]);
    backfill_metrics_registry().entry(table_id).or_default().insert(type_label);
    gauge
}

/// Go `DDLClearBackfillMetrics`: removes every backfill series tracked under
/// `table_id`.
pub fn ddl_clear_backfill_metrics(table_id: i64) {
    let labels = backfill_metrics_registry().remove(&table_id).unwrap_or_default();
    for type_label in &labels {
        // Each label is a series of one of the two families.
        let _ = BACKFILL_PROGRESS_GAUGE.remove_label_values(&[type_label.as_str()]);
        let _ = BACKFILL_TOTAL_COUNTER.remove_label_values(&[type_label.as_str()]);
    }
}

/// Go `DDLHasBackfillMetrics`.
pub fn ddl_has_backfill_metrics() -> bool {
    !backfill_metrics_registry().is_empty()
}

/// Go `GetBackfillLabelsForTest`.
pub fn get_backfill_labels_for_test(table_id: i64) -> HashSet<String> {
    backfill_metrics_registry().get(&table_id).cloned().unwrap_or_default()
}

type RegisteredJobMetrics = HashMap<i64, Arc<tidb_lightning_metric::Common>>;

/// Go `registeredJobMetrics`: the ingest metrics of each running job.
fn registered_job_metrics() -> MutexGuard<'static, RegisteredJobMetrics> {
    static REGISTRY: LazyLock<Mutex<RegisteredJobMetrics>> = LazyLock::new(Mutex::default);
    REGISTRY.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Go `RegisterLightningCommonMetricsForDDL`: the job's metrics, registered
/// once.
#[must_use]
pub fn register_lightning_common_metrics_for_ddl(job_id: i64) -> Arc<tidb_lightning_metric::Common> {
    let mut registered = registered_job_metrics();
    let metrics = registered.entry(job_id).or_insert_with(|| {
        let metrics = tidb_lightning_metric::Common::new(
            tidb_promutil::new_default_factory().as_ref(),
            "tidb",
            "ddl",
            HashMap::from([("job_id".to_owned(), job_id.to_string())]),
        );
        metrics.register_to(prometheus::default_registry());
        Arc::new(metrics)
    });
    Arc::clone(metrics)
}

/// Go `UnregisterLightningCommonMetricsForDDL`.
pub fn unregister_lightning_common_metrics_for_ddl(job_id: i64, metrics: &tidb_lightning_metric::Common) {
    let mut registered = registered_job_metrics();
    metrics.unregister_from(prometheus::default_registry());
    registered.remove(&job_id);
}

/// Go `GetRegisteredJob`, which tests use.
#[must_use]
pub fn get_registered_job() -> RegisteredJobMetrics {
    registered_job_metrics().clone()
}

/// The (fq name, help, kind) of every histogram family in this module,
/// for the exposition header shim that mirrors Go's registered-family output.
pub fn histogram_definitions() -> Vec<(&'static str, &'static str)> {
    vec![
        (
            "tidb_ddl_handle_job_duration_seconds",
            "Bucketed histogram of processing time (s) of handle jobs",
        ),
        (
            "tidb_ddl_job_table_duration_seconds",
            "Bucketed histogram of processing time (s) of the 3 DDL job tables",
        ),
        (
            "tidb_ddl_worker_operation_duration_seconds",
            "Bucketed histogram of processing time (s) of ddl worker operations",
        ),
        (
            "tidb_ddl_deploy_syncer_duration_seconds",
            "Bucketed histogram of processing time (s) of deploy syncer",
        ),
        (
            "tidb_ddl_update_self_ver_duration_seconds",
            "Bucketed histogram of processing time (s) of update self version",
        ),
        (
            "tidb_ddl_owner_handle_syncer_duration_seconds",
            "Bucketed histogram of processing time (s) of handle syncer",
        ),
    ]
}
