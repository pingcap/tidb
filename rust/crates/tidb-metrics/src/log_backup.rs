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

//! Go `pkg/metrics/log_backup.go`: Prometheus families for the PiTR log backup
//! checkpoint advancer (`tidb_log_backup_*`).
//!
//! Every definition mirrors its Go `pkg/metrics/log_backup.go` declaration one
//! for one (name, help, labels, buckets). `init_dashboard_series` forces
//! registration at server startup so `/metrics` exposes the same families as
//! Go TiDB, including `tidb_log_backup_last_checkpoint` which PiTR monitoring
//! and test harnesses poll to observe checkpoint progress.

use std::sync::LazyLock;

use prometheus::{CounterVec, Gauge, GaugeVec, HistogramOpts, HistogramVec, Opts};

fn register<C: prometheus::core::Collector + Clone + 'static>(
    collector: prometheus::Result<C>,
) -> C {
    let collector = collector.expect("valid log_backup metric definition");
    prometheus::default_registry()
        .register(Box::new(collector.clone()))
        .expect("log_backup metric registered once");
    collector
}

/// Go `LastCheckpoint` (`pkg/metrics/log_backup.go`).
pub static LAST_CHECKPOINT: LazyLock<GaugeVec> = LazyLock::new(|| {
    register(GaugeVec::new(
        Opts::new("last_checkpoint", "The last global checkpoint of log backup.")
            .namespace("tidb")
            .subsystem("log_backup"),
        &["task"],
    ))
});

/// Go `ExternalStorageCheckpoint` (`pkg/metrics/log_backup.go`).
pub static EXTERNAL_STORAGE_CHECKPOINT: LazyLock<GaugeVec> = LazyLock::new(|| {
    register(GaugeVec::new(
        Opts::new(
            "external_storage_checkpoint",
            "The global checkpoint that has been successfully persisted to external storage.",
        )
        .namespace("tidb")
        .subsystem("log_backup"),
        &["task"],
    ))
});

/// Go `AdvancerOwner` (`pkg/metrics/log_backup.go`).
pub static ADVANCER_OWNER: LazyLock<Gauge> = LazyLock::new(|| {
    register(Gauge::with_opts(
        Opts::new(
            "advancer_owner",
            "If the node is the owner of advancers, set this to `1`, otherwise `0`.",
        )
        .namespace("tidb")
        .subsystem("log_backup"),
    ))
});

/// Go `AdvancerTickDuration` (`pkg/metrics/log_backup.go`).
pub static ADVANCER_TICK_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    register(HistogramVec::new(
        HistogramOpts::new(
            "advancer_tick_duration_sec",
            "The time cost of each step during advancer ticking.",
        )
        .namespace("tidb")
        .subsystem("log_backup")
        .buckets(prometheus::exponential_buckets(0.01, 3.0, 8).expect("valid tick duration buckets")),
        &["step"],
    ))
});

/// Go `GetCheckpointBatchSize` (`pkg/metrics/log_backup.go`).
pub static GET_CHECKPOINT_BATCH_SIZE: LazyLock<HistogramVec> = LazyLock::new(|| {
    register(HistogramVec::new(
        HistogramOpts::new(
            "advancer_batch_size",
            "The batch size of scanning region or get region checkpoint.",
        )
        .namespace("tidb")
        .subsystem("log_backup")
        .buckets(prometheus::exponential_buckets(1.0, 2.0, 12).expect("valid batch size buckets")),
        &["type"],
    ))
});

/// Go `RegionCheckpointRequest` (`pkg/metrics/log_backup.go`).
pub static REGION_CHECKPOINT_REQUEST: LazyLock<CounterVec> = LazyLock::new(|| {
    register(CounterVec::new(
        Opts::new(
            "region_request",
            "The failure / success stat requesting region checkpoints.",
        )
        .namespace("tidb")
        .subsystem("log_backup"),
        &["result"],
    ))
});

/// Go `RegionCheckpointFailure` (`pkg/metrics/log_backup.go`).
pub static REGION_CHECKPOINT_FAILURE: LazyLock<CounterVec> = LazyLock::new(|| {
    register(CounterVec::new(
        Opts::new(
            "region_request_failure",
            "The failure reasons of requesting region checkpoints.",
        )
        .namespace("tidb")
        .subsystem("log_backup"),
        &["reason"],
    ))
});

/// Go `RegionCheckpointSubscriptionEvent` (`pkg/metrics/log_backup.go`).
pub static REGION_CHECKPOINT_SUBSCRIPTION_EVENT: LazyLock<HistogramVec> = LazyLock::new(|| {
    register(HistogramVec::new(
        HistogramOpts::new("region_checkpoint_event", "The region flush event size.")
            .namespace("tidb")
            .subsystem("log_backup")
            .buckets(prometheus::exponential_buckets(8.0, 2.0, 12).expect("valid event size buckets")),
        &["store"],
    ))
});

/// Go `LogBackupCurrentLastRegionID` (`pkg/metrics/log_backup.go`).
pub static LOG_BACKUP_CURRENT_LAST_REGION_ID: LazyLock<Gauge> = LazyLock::new(|| {
    register(Gauge::with_opts(
        Opts::new(
            "current_last_region_id",
            "The id of the region have minimal checkpoint ts in the current running task.",
        )
        .namespace("tidb")
        .subsystem("log_backup"),
    ))
});

/// Go `LogBackupCurrentLastRegionLeaderStoreID` (`pkg/metrics/log_backup.go`).
pub static LOG_BACKUP_CURRENT_LAST_REGION_LEADER_STORE_ID: LazyLock<Gauge> = LazyLock::new(|| {
    register(Gauge::with_opts(
        Opts::new(
            "current_last_region_leader_store_id",
            "The leader's store id of the region have minimal checkpoint ts in the current running task.",
        )
        .namespace("tidb")
        .subsystem("log_backup"),
    ))
});

/// Force-registers all log backup Prometheus families at server startup,
/// matching Go's `InitLogBackupMetrics` + `RegisterMetrics`.
pub fn init_dashboard_series() {
    LazyLock::force(&LAST_CHECKPOINT);
    LazyLock::force(&EXTERNAL_STORAGE_CHECKPOINT);
    LazyLock::force(&ADVANCER_OWNER);
    LazyLock::force(&ADVANCER_TICK_DURATION);
    LazyLock::force(&GET_CHECKPOINT_BATCH_SIZE);
    LazyLock::force(&REGION_CHECKPOINT_REQUEST);
    LazyLock::force(&REGION_CHECKPOINT_FAILURE);
    LazyLock::force(&REGION_CHECKPOINT_SUBSCRIPTION_EVENT);
    LazyLock::force(&LOG_BACKUP_CURRENT_LAST_REGION_ID);
    LazyLock::force(&LOG_BACKUP_CURRENT_LAST_REGION_LEADER_STORE_ID);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registers_log_backup_metrics_with_go_names() {
        init_dashboard_series();
        LAST_CHECKPOINT.with_label_values(&["unit-test-task"]).set(42.0);
        EXTERNAL_STORAGE_CHECKPOINT.with_label_values(&["unit-test-task"]).set(41.0);
        ADVANCER_OWNER.set(1.0);

        let names: std::collections::HashSet<String> = prometheus::default_registry()
            .gather()
            .into_iter()
            .map(|mf| mf.name().to_owned())
            .collect();

        assert!(names.contains("tidb_log_backup_last_checkpoint"));
        assert!(names.contains("tidb_log_backup_external_storage_checkpoint"));
        assert!(names.contains("tidb_log_backup_advancer_owner"));
        assert!(names.contains("tidb_log_backup_current_last_region_id"));
        assert!(names.contains("tidb_log_backup_current_last_region_leader_store_id"));

        let _ = LAST_CHECKPOINT.remove_label_values(&["unit-test-task"]);
        let _ = EXTERNAL_STORAGE_CHECKPOINT.remove_label_values(&["unit-test-task"]);
        ADVANCER_OWNER.set(0.0);
    }
}
