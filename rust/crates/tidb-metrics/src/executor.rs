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

use prometheus::{Counter, CounterVec, GaugeVec, Histogram, HistogramOpts, HistogramVec, Opts};
use std::sync::LazyLock;

use tikv_client::metrics::{ShardedCounter, ShardedCounterVec, SummaryObserver, SummaryVec};

/// Go `AffectedRowsCounter` (`pkg/metrics`).
pub static AFFECTED_ROWS: LazyLock<CounterVec> = LazyLock::new(|| {
    crate::register(CounterVec::new(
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
pub static EXPENSIVE_TOTAL: LazyLock<ShardedCounterVec> = LazyLock::new(|| {
    crate::register(ShardedCounterVec::new(
        Opts::new(
            "tidb_executor_expensive_total",
            "Counter of Expensive Executors.",
        ),
        &["type"],
    ))
});
/// Go `ExecutorCounterMergeJoinExec`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_COUNTER_MERGE_JOIN_EXEC: LazyLock<ShardedCounter> = LazyLock::new(|| EXPENSIVE_TOTAL.with_label_values(&["MergeJoinExec"]));
/// Go `ExecutorCountHashJoinExec`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_COUNT_HASH_JOIN_EXEC: LazyLock<ShardedCounter> = LazyLock::new(|| EXPENSIVE_TOTAL.with_label_values(&["HashJoinExec"]));
/// Go `ExecutorCounterHashAggExec`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_COUNTER_HASH_AGG_EXEC: LazyLock<ShardedCounter> = LazyLock::new(|| EXPENSIVE_TOTAL.with_label_values(&["HashAggExec"]));
/// Go `ExecutorStreamAggExec`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_STREAM_AGG_EXEC: LazyLock<ShardedCounter> = LazyLock::new(|| EXPENSIVE_TOTAL.with_label_values(&["StreamAggExec"]));
/// Go `ExecutorCounterSortExec`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_COUNTER_SORT_EXEC: LazyLock<ShardedCounter> = LazyLock::new(|| EXPENSIVE_TOTAL.with_label_values(&["SortExec"]));
/// Go `ExecutorCounterTopNExec`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_COUNTER_TOPN_EXEC: LazyLock<ShardedCounter> = LazyLock::new(|| EXPENSIVE_TOTAL.with_label_values(&["TopNExec"]));
/// Go `ExecutorCounterNestedLoopApplyExec`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_COUNTER_NESTED_LOOP_APPLY_EXEC: LazyLock<ShardedCounter> = LazyLock::new(|| EXPENSIVE_TOTAL.with_label_values(&["NestedLoopApplyExec"]));
/// Go `ExecutorCounterIndexLookUpJoin`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_COUNTER_INDEX_LOOKUP_JOIN: LazyLock<ShardedCounter> = LazyLock::new(|| EXPENSIVE_TOTAL.with_label_values(&["IndexLookUpJoin"]));
/// Go `ExecutorCounterIndexLookUpExecutor`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_COUNTER_INDEX_LOOKUP_EXECUTOR: LazyLock<ShardedCounter> = LazyLock::new(|| EXPENSIVE_TOTAL.with_label_values(&["IndexLookUpExecutor"]));
/// Go `ExecutorCounterIndexMergeReaderExecutor`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_COUNTER_INDEX_MERGE_READER_EXECUTOR: LazyLock<ShardedCounter> = LazyLock::new(|| EXPENSIVE_TOTAL.with_label_values(&["IndexMergeReaderExecutor"]));

/// Go `IndexLookUpCopTaskCount` (`pkg/metrics`).
pub static INDEX_LOOKUP_COP_TASK_COUNT: LazyLock<ShardedCounterVec> = LazyLock::new(|| {
    crate::register(ShardedCounterVec::new(
        Opts::new(
            "tidb_executor_index_lookup_cop_task_count",
            "Counter for index lookup cop tasks",
        ),
        &["type"],
    ))
});
/// Go `IndexLookUpIndexScanCopTasksNormal`, bound in `InitExecutorMetrics`.
pub static INDEX_LOOKUP_INDEX_SCAN_COP_TASKS_NORMAL: LazyLock<ShardedCounter> = LazyLock::new(|| INDEX_LOOKUP_COP_TASK_COUNT.with_label_values(&["index_scan_normal"]));
/// Go `IndexLookUpIndexScanCopTasksWithPushDownEnabled`, bound in `InitExecutorMetrics`.
pub static INDEX_LOOKUP_INDEX_SCAN_COP_TASKS_WITH_PUSH_DOWN_ENABLED: LazyLock<ShardedCounter> = LazyLock::new(|| INDEX_LOOKUP_COP_TASK_COUNT.with_label_values(&["index_scan_with_lookup_push_down"]));

/// Go `IndexLookRowsCounter` (`pkg/metrics`).
pub static INDEX_LOOKUP_ROWS: LazyLock<ShardedCounterVec> = LazyLock::new(|| {
    crate::register(ShardedCounterVec::new(
        Opts::new(
            "tidb_executor_index_lookup_rows",
            "Counter of index lookup push-down rows.",
        ),
        &["type"],
    ))
});
/// Go `IndexLookUpNormalRowsCounter`, bound in `InitExecutorMetrics`.
pub static INDEX_LOOKUP_NORMAL_ROWS_COUNTER: LazyLock<ShardedCounter> = LazyLock::new(|| INDEX_LOOKUP_ROWS.with_label_values(&["normal"]));
/// Go `IndexLookUpPushDownRowsCounterHit`, bound in `InitExecutorMetrics`.
pub static INDEX_LOOKUP_PUSH_DOWN_ROWS_COUNTER_HIT: LazyLock<ShardedCounter> = LazyLock::new(|| INDEX_LOOKUP_ROWS.with_label_values(&["index_lookup_push_down_hit"]));
/// Go `IndexLookUpPushDownRowsCounterMiss`, bound in `InitExecutorMetrics`.
pub static INDEX_LOOKUP_PUSH_DOWN_ROWS_COUNTER_MISS: LazyLock<ShardedCounter> = LazyLock::new(|| INDEX_LOOKUP_ROWS.with_label_values(&["index_lookup_push_down_miss"]));

/// Go `MppCoordinatorStats` (`pkg/metrics`).
pub static MPP_COORDINATOR_STATS: LazyLock<GaugeVec> = LazyLock::new(|| {
    crate::register(GaugeVec::new(
        Opts::new(
            "tidb_executor_mpp_coordinator_stats",
            "Mpp Coordinator related stats",
        ),
        &["type"],
    ))
});

/// Go `NetworkTransmissionStats` (`pkg/metrics`).
pub static NETWORK_TRANSMISSION: LazyLock<ShardedCounterVec> = LazyLock::new(|| {
    crate::register(ShardedCounterVec::new(
        Opts::new(
            "tidb_executor_network_transmission",
            "Counter of network transmission bytes.",
        ),
        &["type"],
    ))
});
/// Go `ExecutorNetworkTransmissionSentTiKVTotal`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_NETWORK_TRANSMISSION_SENT_TIKV_TOTAL: LazyLock<ShardedCounter> = LazyLock::new(|| NETWORK_TRANSMISSION.with_label_values(&["sent_tikv_total"]));
/// Go `ExecutorNetworkTransmissionSentTiKVCrossZone`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_NETWORK_TRANSMISSION_SENT_TIKV_CROSS_ZONE: LazyLock<ShardedCounter> = LazyLock::new(|| NETWORK_TRANSMISSION.with_label_values(&["sent_tikv_cross_zone"]));
/// Go `ExecutorNetworkTransmissionSentTiFlashTotal`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_NETWORK_TRANSMISSION_SENT_TIFLASH_TOTAL: LazyLock<ShardedCounter> = LazyLock::new(|| NETWORK_TRANSMISSION.with_label_values(&["sent_tiflash_total"]));
/// Go `ExecutorNetworkTransmissionSentTiFlashCrossZone`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_NETWORK_TRANSMISSION_SENT_TIFLASH_CROSS_ZONE: LazyLock<ShardedCounter> = LazyLock::new(|| NETWORK_TRANSMISSION.with_label_values(&["sent_tiflash_cross_zone"]));
/// Go `ExecutorNetworkTransmissionReceivedTiKVTotal`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_NETWORK_TRANSMISSION_RECEIVED_TIKV_TOTAL: LazyLock<ShardedCounter> = LazyLock::new(|| NETWORK_TRANSMISSION.with_label_values(&["received_tikv_total"]));
/// Go `ExecutorNetworkTransmissionReceivedTiKVCrossZone`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_NETWORK_TRANSMISSION_RECEIVED_TIKV_CROSS_ZONE: LazyLock<ShardedCounter> = LazyLock::new(|| NETWORK_TRANSMISSION.with_label_values(&["received_tikv_cross_zone"]));
/// Go `ExecutorNetworkTransmissionReceivedTiFlashTotal`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_NETWORK_TRANSMISSION_RECEIVED_TIFLASH_TOTAL: LazyLock<ShardedCounter> = LazyLock::new(|| NETWORK_TRANSMISSION.with_label_values(&["received_tiflash_total"]));
/// Go `ExecutorNetworkTransmissionReceivedTiFlashCrossZone`, bound in `InitExecutorMetrics`.
pub static EXECUTOR_NETWORK_TRANSMISSION_RECEIVED_TIFLASH_CROSS_ZONE: LazyLock<ShardedCounter> = LazyLock::new(|| NETWORK_TRANSMISSION.with_label_values(&["received_tiflash_cross_zone"]));

/// Go `StmtNodeCounter` (`pkg/metrics`).
pub static STATEMENT_TOTAL: LazyLock<ShardedCounterVec> = LazyLock::new(|| {
    crate::register(ShardedCounterVec::new(
        Opts::new("tidb_executor_statement_total", "Counter of StmtNode."),
        &["db", "resource_group", "type"],
    ))
});

/// Go `DbStmtNodeCounter`.
pub static DB_STATEMENT_TOTAL: LazyLock<ShardedCounterVec> = LazyLock::new(|| {
    crate::register(ShardedCounterVec::new(
        Opts::new("tidb_executor_statement_db_total", "Counter of StmtNode by Database."),
        &["db", "type"],
    ))
});

/// Materializes the series Go's subsystem startup writes, mirroring the
/// exported label combinations exactly.
pub fn init_dashboard_series() {
    LazyLock::force(&AFFECTED_ROWS_COUNTER_INSERT);
    LazyLock::force(&AFFECTED_ROWS_COUNTER_UPDATE);
    LazyLock::force(&AFFECTED_ROWS_COUNTER_DELETE);
    LazyLock::force(&AFFECTED_ROWS_COUNTER_REPLACE);
    LazyLock::force(&AFFECTED_ROWS_COUNTER_NTDML_UPDATE);
    LazyLock::force(&AFFECTED_ROWS_COUNTER_NTDML_DELETE);
    LazyLock::force(&AFFECTED_ROWS_COUNTER_NTDML_INSERT);
    LazyLock::force(&AFFECTED_ROWS_COUNTER_NTDML_REPLACE);
    LazyLock::force(&AFFECTED_ROWS_COUNTER_PURGE_MLOG);
    LazyLock::force(&AFFECTED_ROWS_COUNTER_REFRESH_MV);
    LazyLock::force(&EXECUTOR_COUNTER_MERGE_JOIN_EXEC);
    LazyLock::force(&EXECUTOR_COUNT_HASH_JOIN_EXEC);
    LazyLock::force(&EXECUTOR_COUNTER_HASH_AGG_EXEC);
    LazyLock::force(&EXECUTOR_STREAM_AGG_EXEC);
    LazyLock::force(&EXECUTOR_COUNTER_SORT_EXEC);
    LazyLock::force(&EXECUTOR_COUNTER_TOPN_EXEC);
    LazyLock::force(&EXECUTOR_COUNTER_NESTED_LOOP_APPLY_EXEC);
    LazyLock::force(&EXECUTOR_COUNTER_INDEX_LOOKUP_JOIN);
    LazyLock::force(&EXECUTOR_COUNTER_INDEX_LOOKUP_EXECUTOR);
    LazyLock::force(&EXECUTOR_COUNTER_INDEX_MERGE_READER_EXECUTOR);
    LazyLock::force(&INDEX_LOOKUP_INDEX_SCAN_COP_TASKS_NORMAL);
    LazyLock::force(&INDEX_LOOKUP_INDEX_SCAN_COP_TASKS_WITH_PUSH_DOWN_ENABLED);
    LazyLock::force(&INDEX_LOOKUP_NORMAL_ROWS_COUNTER);
    LazyLock::force(&INDEX_LOOKUP_PUSH_DOWN_ROWS_COUNTER_HIT);
    LazyLock::force(&INDEX_LOOKUP_PUSH_DOWN_ROWS_COUNTER_MISS);
    LazyLock::force(&EXECUTOR_NETWORK_TRANSMISSION_SENT_TIKV_TOTAL);
    LazyLock::force(&EXECUTOR_NETWORK_TRANSMISSION_SENT_TIKV_CROSS_ZONE);
    LazyLock::force(&EXECUTOR_NETWORK_TRANSMISSION_SENT_TIFLASH_TOTAL);
    LazyLock::force(&EXECUTOR_NETWORK_TRANSMISSION_SENT_TIFLASH_CROSS_ZONE);
    LazyLock::force(&EXECUTOR_NETWORK_TRANSMISSION_RECEIVED_TIKV_TOTAL);
    LazyLock::force(&EXECUTOR_NETWORK_TRANSMISSION_RECEIVED_TIKV_CROSS_ZONE);
    LazyLock::force(&EXECUTOR_NETWORK_TRANSMISSION_RECEIVED_TIFLASH_TOTAL);
    LazyLock::force(&EXECUTOR_NETWORK_TRANSMISSION_RECEIVED_TIFLASH_CROSS_ZONE);
    LazyLock::force(&INDEX_LOOKUP_EXECUTOR_WITH_PUSH_DOWN_ENABLED_DURATION);
    LazyLock::force(&INDEX_LOOKUP_EXECUTOR_WITH_PUSH_DOWN_ENABLED_ROW_NUMBER);
    let _ = MPP_COORDINATOR_STATS.with_label_values(&["active"]);
    let _ = STATEMENT_TOTAL.with_label_values(&["", "default", "AnalyzeTable"]);
    LazyLock::force(&EXEC_PHASE_DURATION);
}

/// Go `IndexLookUpExecutorDuration` (`pkg/metrics`).
pub static INDEX_LOOKUP_EXECUTE_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    crate::register(HistogramVec::new(
        HistogramOpts::new(
            "tidb_executor_index_lookup_execute_duration_seconds",
            "Bucketed histogram of processing time (s) in running index-lookup executor.",
        )
        .buckets(prometheus::exponential_buckets(0.0001, 2.0, 30).expect("valid buckets")),
        &["type"],
    ))
});

/// Go `IndexLookUpExecutorWithPushDownEnabledDuration`, bound in `InitExecutorMetrics`.
pub static INDEX_LOOKUP_EXECUTOR_WITH_PUSH_DOWN_ENABLED_DURATION: LazyLock<Histogram> =
    LazyLock::new(|| INDEX_LOOKUP_EXECUTE_DURATION.with_label_values(&["enable_index_lookup_push_down"]));

/// Go `IndexLookUpExecutorRowNumber` (`pkg/metrics`).
pub static INDEX_LOOKUP_ROW_NUMBER: LazyLock<HistogramVec> = LazyLock::new(|| {
    crate::register(HistogramVec::new(
        HistogramOpts::new(
            "tidb_executor_index_lookup_row_number",
            "Row number for each index lookup executor",
        )
        .buckets(prometheus::exponential_buckets(1.0, 2.0, 10).expect("valid buckets")),
        &["type"],
    ))
});

/// Go `IndexLookUpExecutorWithPushDownEnabledRowNumber`, bound in `InitExecutorMetrics`.
pub static INDEX_LOOKUP_EXECUTOR_WITH_PUSH_DOWN_ENABLED_ROW_NUMBER: LazyLock<Histogram> =
    LazyLock::new(|| INDEX_LOOKUP_ROW_NUMBER.with_label_values(&["enable_index_lookup_push_down"]));

/// Go `MppCoordinatorLatency` (`pkg/metrics`).
pub static MPP_COORDINATOR_LATENCY: LazyLock<HistogramVec> = LazyLock::new(|| {
    crate::register(HistogramVec::new(
        HistogramOpts::new(
            "tidb_executor_mpp_coordinator_latency",
            "Bucketed histogram of processing time (ms) of mpp coordinator operations.",
        )
        .buckets(prometheus::exponential_buckets(0.001, 2.0, 28).expect("valid buckets")),
        &["type"],
    ))
});

/// Go `pkg/executor/metrics`' `Phase*` constants, in the order of
/// [`EXEC_PHASE_DURATION`]'s series.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExecPhase {
    /// `PhaseBuildLocking`.
    BuildLocking,
    /// `PhaseOpenLocking`.
    OpenLocking,
    /// `PhaseNextLocking`.
    NextLocking,
    /// `PhaseLockLocking`.
    LockLocking,
    /// `PhaseBuildFinal`.
    BuildFinal,
    /// `PhaseOpenFinal`.
    OpenFinal,
    /// `PhaseNextFinal`.
    NextFinal,
    /// `PhaseLockFinal`.
    LockFinal,
    /// `PhaseCommitPrewrite`.
    CommitPrewrite,
    /// `PhaseCommitCommit`.
    CommitCommit,
    /// `PhaseCommitWaitCommitTS`.
    CommitWaitCommitTs,
    /// `PhaseCommitWaitLatestTS`.
    CommitWaitLatestTs,
    /// `PhaseCommitWaitLatch`.
    CommitWaitLatch,
    /// `PhaseCommitWaitBinlog`.
    CommitWaitBinlog,
    /// `PhaseWriteResponse`.
    WriteResponse,
}

/// The `phase` label of each [`ExecPhase`], then Go's `ExecUnknown`.
const EXEC_PHASES: [&str; 16] = [
    "build:locking",
    "open:locking",
    "next:locking",
    "lock:locking",
    "build:final",
    "open:final",
    "next:final",
    "lock:final",
    "commit:prewrite",
    "commit:commit",
    "commit:wait:commit-ts",
    "commit:wait:latest-ts",
    "commit:wait:local-latch",
    "commit:wait:prewrite-binlog",
    "write-response",
    "unknown",
];

/// Go `ExecPhaseDuration` (`pkg/metrics`), with every series Go's
/// `InitMetricsVars` binds: the phases of user statements, then those of
/// internal ones.
pub static EXEC_PHASE_DURATION: LazyLock<[SummaryObserver; 2 * EXEC_PHASES.len()]> = LazyLock::new(|| {
    let summaries = crate::register(SummaryVec::new(
        prometheus::Opts::new("tidb_executor_phase_duration_seconds", "Summary of each execution phase duration."),
        &["phase", "internal"],
    ));
    std::array::from_fn(|index| {
        let internal = if index < EXEC_PHASES.len() { "0" } else { "1" };
        summaries.with_label_values(&[EXEC_PHASES[index % EXEC_PHASES.len()], internal]).expect("two labels")
    })
});

/// Go `getPhaseDurationObserver(phase, internal)`.
pub fn get_phase_duration_observer(phase: ExecPhase, internal: bool) -> &'static SummaryObserver {
    &EXEC_PHASE_DURATION[phase as usize + if internal { EXEC_PHASES.len() } else { 0 }]
}

/// Go `OngoingTxnDurationHistogram` (`pkg/metrics`).
pub static ONGOING_TXN_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    crate::register(HistogramVec::new(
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
