// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Source-compatible metric definitions for client-go consumers.
//!
//! The registry is an owned value rather than mutable package globals. Creating
//! [`ClientGoMetrics`] corresponds to client-go's `InitMetrics`; calling
//! [`ClientGoMetrics::register_metrics`] corresponds to `RegisterMetrics`.

use prometheus::core::{Collector, Desc};
use prometheus::proto::{
    Bucket as ProtoBucket, Histogram as ProtoHistogram, LabelPair, Metric, MetricFamily,
    MetricType, Summary,
};
use prometheus::{
    Counter, CounterVec, Gauge, GaugeVec, HistogramOpts, Opts, Registry,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex};

mod shortcuts;
pub use shortcuts::{ShortcutKind, ShortcutSpec, CLIENT_GO_SHORTCUT_SPECS};

/// The default namespace used by client-go.
pub const DEFAULT_NAMESPACE: &str = "tikv";
/// The default subsystem used by client-go.
pub const DEFAULT_SUBSYSTEM: &str = "client_go";

/// Source label constants exported by client-go's `metrics` package.
pub mod labels {
    /// Metric operation or event type.
    pub const TYPE: &str = "type";
    /// Operation result.
    pub const RESULT: &str = "result";
    /// TiKV store ID.
    pub const STORE: &str = "store";
    /// Transport target.
    pub const TARGET: &str = "target";
    /// Connection index.
    pub const CONN: &str = "conn";
    /// Forwarding marker.
    pub const FORWARD: &str = "forward";
    /// Commit command.
    pub const COMMIT: &str = "commit";
    /// Abort command.
    pub const ABORT: &str = "abort";
    /// Rollback command.
    pub const ROLLBACK: &str = "rollback";
    /// Batch-get command.
    pub const BATCH_GET: &str = "batch_get";
    /// Get command.
    pub const GET: &str = "get";
    /// Lock-keys command.
    pub const LOCK_KEYS: &str = "lock_keys";
    /// Shared-lock-keys command.
    pub const SHARED_LOCK_KEYS: &str = "shared_lock_keys";
    /// Batch receive-loop label.
    pub const BATCH_RECV_LOOP: &str = "batch-recv-loop";
    /// Batch send-loop label.
    pub const BATCH_SEND_LOOP: &str = "batch-send-loop";
    /// Network address.
    pub const ADDRESS: &str = "address";
    /// Forwarding source store.
    pub const FROM_STORE: &str = "from_store";
    /// Forwarding destination store.
    pub const TO_STORE: &str = "to_store";
    /// Stale-read marker.
    pub const STALE_READ: &str = "stale_read";
    /// Request source.
    pub const SOURCE: &str = "source";
    /// Internal/general scope.
    pub const SCOPE: &str = "scope";
    /// Internal scope value.
    pub const INTERNAL: &str = "internal";
    /// General scope value.
    pub const GENERAL: &str = "general";
    /// Traffic direction.
    pub const DIRECTION: &str = "direction";
    /// Event reason.
    pub const REASON: &str = "reason";
    /// Request stage.
    pub const STAGE: &str = "stage";
}

/// The source Prometheus collector type.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MetricKind {
    /// A scalar counter.
    Counter,
    /// A counter vector.
    CounterVec,
    /// A scalar gauge.
    Gauge,
    /// A gauge vector.
    GaugeVec,
    /// A scalar histogram.
    Histogram,
    /// A histogram vector.
    HistogramVec,
    /// A summary vector without configured quantiles.
    SummaryVec,
}

/// Histogram bucket construction copied from the pinned source.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum BucketSpec {
    /// This collector has no histogram buckets.
    None,
    /// Prometheus exponential buckets.
    Exponential {
        /// First bucket upper bound.
        start: f64,
        /// Multiplicative bucket factor.
        factor: f64,
        /// Number of finite buckets.
        count: usize,
    },
    /// Explicit finite bucket upper bounds.
    Explicit(&'static [f64]),
}

impl BucketSpec {
    fn values(self) -> prometheus::Result<Option<Vec<f64>>> {
        match self {
            Self::None => Ok(None),
            Self::Exponential {
                start,
                factor,
                count,
            } => prometheus::exponential_buckets(start, factor, count).map(Some),
            Self::Explicit(values) => Ok(Some(values.to_vec())),
        }
    }
}

/// Selects the subsystem used by one source collector.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum MetricSubsystem {
    /// Use the subsystem passed to [`ClientGoMetrics::new`].
    Configured,
    /// Use client-go's fixed `sli` subsystem.
    Sli,
}

/// Exact source metadata for one declared metric global.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MetricSpec {
    /// Go global name.
    pub source_name: &'static str,
    /// Source collector type.
    pub kind: MetricKind,
    /// Prometheus metric name before namespace/subsystem qualification.
    pub metric_name: &'static str,
    /// Prometheus help text.
    pub help: &'static str,
    /// Ordered variable-label names.
    pub labels: &'static [&'static str],
    /// Histogram bucket definition.
    pub buckets: BucketSpec,
    /// Configured or fixed-SLI subsystem selection.
    pub subsystem: MetricSubsystem,
    /// Whether the pinned source actually constructs this declared global.
    pub initialized: bool,
    /// Whether this vector participates in stale-store cleanup.
    pub store_scoped: bool,
}

macro_rules! metric_spec {
    ($source:literal, $kind:expr, $name:literal, $help:literal, $labels:expr, $buckets:expr, $subsystem:expr, $store:expr) => {
        MetricSpec {
            source_name: $source,
            kind: $kind,
            metric_name: $name,
            help: $help,
            labels: $labels,
            buckets: $buckets,
            subsystem: $subsystem,
            initialized: true,
            store_scoped: $store,
        }
    };
}

macro_rules! uninitialized_metric_spec {
    ($source:literal, $kind:expr) => {
        MetricSpec {
            source_name: $source,
            kind: $kind,
            metric_name: "",
            help: "",
            labels: &[],
            buckets: BucketSpec::None,
            subsystem: MetricSubsystem::Configured,
            initialized: false,
            store_scoped: false,
        }
    };
}

/// All 98 globals declared by pinned client-go `metrics/metrics.go`, in source order.
pub const CLIENT_GO_METRIC_SPECS: &[MetricSpec] = &[
    metric_spec!("TiKVTxnCmdHistogram", MetricKind::HistogramVec, "txn_cmd_duration_seconds", "Bucketed histogram of processing time of txn cmds.", &["type", "scope"], BucketSpec::Exponential { start: 0.0005, factor: 2.0, count: 29 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBackoffHistogram", MetricKind::HistogramVec, "backoff_seconds", "total backoff seconds of a single backoffer.", &["type"], BucketSpec::Exponential { start: 0.0005, factor: 2.0, count: 29 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVSendReqHistogram", MetricKind::HistogramVec, "request_seconds", "Bucketed histogram of sending request duration.", &["type", "store", "stale_read", "scope"], BucketSpec::Exponential { start: 0.0005, factor: 2.0, count: 24 }, MetricSubsystem::Configured, true),
    metric_spec!("TiKVSendReqBySourceSummary", MetricKind::SummaryVec, "source_request_seconds", "Summary of sending request with multi dimensions.", &["type", "store", "stale_read", "scope", "source"], BucketSpec::None, MetricSubsystem::Configured, true),
    metric_spec!("TiKVRPCNetLatencyHistogram", MetricKind::HistogramVec, "rpc_net_latency_seconds", "Bucketed histogram of time difference between TiDB and TiKV.", &["store", "scope"], BucketSpec::Exponential { start: 0.0001, factor: 2.0, count: 20 }, MetricSubsystem::Configured, true),
    metric_spec!("TiKVLockResolverCounter", MetricKind::CounterVec, "lock_resolver_actions_total", "Counter of lock resolver actions.", &["type"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVLockResolverAsyncRunningTasks", MetricKind::GaugeVec, "lock_resolver_async_running_tasks", "The number of running async resolve lock tasks in lock resolver.", &["type"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVRegionErrorCounter", MetricKind::CounterVec, "region_err_total", "Counter of region errors.", &["type", "store"], BucketSpec::None, MetricSubsystem::Configured, true),
    metric_spec!("TiKVRPCErrorCounter", MetricKind::CounterVec, "rpc_err_total", "Counter of rpc errors.", &["type", "store"], BucketSpec::None, MetricSubsystem::Configured, true),
    metric_spec!("TiKVTxnWriteKVCountHistogram", MetricKind::HistogramVec, "txn_write_kv_num", "Count of kv pairs to write in a transaction.", &["scope"], BucketSpec::Exponential { start: 1.0, factor: 4.0, count: 17 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVTxnWriteSizeHistogram", MetricKind::HistogramVec, "txn_write_size_bytes", "Size of kv pairs to write in a transaction.", &["scope"], BucketSpec::Exponential { start: 16.0, factor: 4.0, count: 17 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVRawkvCmdHistogram", MetricKind::HistogramVec, "rawkv_cmd_seconds", "Bucketed histogram of processing time of rawkv cmds.", &["type"], BucketSpec::Exponential { start: 0.0005, factor: 2.0, count: 29 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVRawkvSizeHistogram", MetricKind::HistogramVec, "rawkv_kv_size_bytes", "Size of key/value to put, in bytes.", &["type"], BucketSpec::Exponential { start: 1.0, factor: 2.0, count: 30 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVTxnRegionsNumHistogram", MetricKind::HistogramVec, "txn_regions_num", "Number of regions in a transaction.", &["type", "scope"], BucketSpec::Exponential { start: 1.0, factor: 2.0, count: 25 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVLoadTxnSafePointCounter", MetricKind::CounterVec, "load_safepoint_total", "Counter of load safepoint.", &["type"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVSecondaryLockCleanupFailureCounter", MetricKind::CounterVec, "lock_cleanup_task_total", "failure statistic of secondary lock cleanup task.", &["type"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVRegionCacheCounter", MetricKind::CounterVec, "region_cache_operations_total", "Counter of region cache.", &["type", "result"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVLoadRegionCounter", MetricKind::CounterVec, "load_region_total", "Counter of loading region.", &["type", "reason"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVLoadRegionCacheHistogram", MetricKind::HistogramVec, "load_region_cache_seconds", "Load region information duration", &["type"], BucketSpec::Exponential { start: 0.0001, factor: 2.0, count: 20 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVLocalLatchWaitTimeHistogram", MetricKind::Histogram, "local_latch_wait_seconds", "Wait time of a get local latch.", &[], BucketSpec::Exponential { start: 0.0005, factor: 2.0, count: 20 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVStatusDuration", MetricKind::HistogramVec, "kv_status_api_duration", "duration for kv status api.", &["store"], BucketSpec::Exponential { start: 0.0005, factor: 2.0, count: 20 }, MetricSubsystem::Configured, true),
    metric_spec!("TiKVStatusCounter", MetricKind::CounterVec, "kv_status_api_count", "Counter of access kv status api.", &["result"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchSendTailLatency", MetricKind::HistogramVec, "batch_send_tail_latency_seconds", "batch send tail latency", &["target"], BucketSpec::Exponential { start: 0.02, factor: 2.0, count: 8 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchSendLoopDuration", MetricKind::SummaryVec, "batch_send_loop_duration_seconds", "batch send loop duration breakdown by steps", &["target", "step"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchStreamRecvLoopDuration", MetricKind::SummaryVec, "batch_stream_recv_loop_duration_seconds", "batch stream recv loop duration breakdown by steps", &["target", "conn", "forward", "step"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchStreamRecvTailLatency", MetricKind::HistogramVec, "batch_stream_recv_tail_latency_seconds", "batch stream recv tail latency", &["target", "conn", "forward"], BucketSpec::Exponential { start: 0.02, factor: 2.0, count: 8 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchStreamTiKVSendTailLatency", MetricKind::HistogramVec, "batch_stream_tikv_send_tail_latency_seconds", "tail latency from TiKV sending a batch response until the client receives it", &["target", "conn", "forward"], BucketSpec::Exponential { start: 0.01, factor: 2.0, count: 8 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchStreamCanceledEntryTailLatency", MetricKind::HistogramVec, "batch_stream_canceled_entry_tail_latency_seconds", "tail latency of canceled entries that later receive responses on each batch stream", &["target", "conn", "forward"], BucketSpec::Exponential { start: 1.0, factor: 2.0, count: 8 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchStreamTrackedRequestCount", MetricKind::CounterVec, "batch_stream_tracked_request_count", "count of requests tracked by each batch stream", &["target", "conn", "forward"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchStreamRetiredRequestCount", MetricKind::CounterVec, "batch_stream_retired_request_count", "count of requests retired from each batch stream", &["target", "conn", "forward"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchStreamCompletedResponseCount", MetricKind::CounterVec, "batch_stream_completed_response_count", "count of matched responses completed on each batch stream", &["target", "conn", "forward"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchStreamOutdatedResponseCount", MetricKind::CounterVec, "batch_stream_outdated_response_count", "count of outdated responses received on each batch stream", &["target", "conn", "forward"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchHeadArrivalInterval", MetricKind::SummaryVec, "batch_head_arrival_interval_seconds", "arrival interval of the head request in batch", &["target"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchBestSize", MetricKind::SummaryVec, "batch_best_size", "best batch size estimated by the batch client", &["target"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchMoreRequests", MetricKind::SummaryVec, "batch_more_requests_total", "number of requests batched by extra fetch", &["target"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchWaitOverLoad", MetricKind::Counter, "batch_wait_overload", "event of tikv transport layer overload", &[], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchPendingRequests", MetricKind::HistogramVec, "batch_pending_requests", "number of requests pending in the batch channel", &["target"], BucketSpec::Exponential { start: 1.0, factor: 2.0, count: 11 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchRequests", MetricKind::HistogramVec, "batch_requests", "number of requests in one batch", &["target"], BucketSpec::Exponential { start: 1.0, factor: 2.0, count: 11 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchRequestStageDuration", MetricKind::SummaryVec, "batch_request_stage_duration_seconds", "batch request stage duration breakdown by store and outcome", &["store", "stage", "result"], BucketSpec::None, MetricSubsystem::Configured, true),
    metric_spec!("TiKVBatchClientUnavailable", MetricKind::Histogram, "batch_client_unavailable_seconds", "batch client unavailable", &[], BucketSpec::Exponential { start: 0.001, factor: 2.0, count: 28 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchClientWaitEstablish", MetricKind::Histogram, "batch_client_wait_connection_establish", "batch client wait new connection establish", &[], BucketSpec::Exponential { start: 0.001, factor: 2.0, count: 28 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBatchClientRecycle", MetricKind::Histogram, "batch_client_reset", "batch client recycle connection and reconnect duration", &[], BucketSpec::Exponential { start: 0.001, factor: 2.0, count: 28 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVRangeTaskStats", MetricKind::GaugeVec, "range_task_stats", "stat of range tasks", &["type", "result"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVRangeTaskPushDuration", MetricKind::HistogramVec, "range_task_push_duration", "duration to push sub tasks to range task workers", &["type"], BucketSpec::Exponential { start: 0.001, factor: 2.0, count: 20 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVTokenWaitDuration", MetricKind::Histogram, "batch_executor_token_wait_duration", "tidb txn token wait duration to process batches", &[], BucketSpec::Exponential { start: 1.0, factor: 2.0, count: 34 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVTxnHeartBeatHistogram", MetricKind::HistogramVec, "txn_heart_beat", "Bucketed histogram of the txn_heartbeat request duration.", &["type"], BucketSpec::Exponential { start: 0.001, factor: 2.0, count: 20 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVTTLManagerHistogram", MetricKind::Histogram, "txn_ttl_manager", "Bucketed histogram of the txn ttl manager lifetime duration.", &[], BucketSpec::Exponential { start: 1.0, factor: 2.0, count: 20 }, MetricSubsystem::Configured, false),
    uninitialized_metric_spec!("TiKVPessimisticLockKeysDuration", MetricKind::Histogram),
    metric_spec!("TiKVTTLLifeTimeReachCounter", MetricKind::Counter, "ttl_lifetime_reach_total", "Counter of ttlManager live too long.", &[], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVNoAvailableConnectionCounter", MetricKind::Counter, "batch_client_no_available_connection_total", "Counter of no available batch client.", &[], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVTwoPCTxnCounter", MetricKind::CounterVec, "commit_txn_counter", "Counter of 2PC transactions.", &["type"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVAsyncCommitTxnCounter", MetricKind::CounterVec, "async_commit_txn_counter", "Counter of async commit transactions.", &["type"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVOnePCTxnCounter", MetricKind::CounterVec, "one_pc_txn_counter", "Counter of 1PC transactions.", &["type"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVStoreLimitErrorCounter", MetricKind::CounterVec, "get_store_limit_token_error", "store token is up to the limit, probably because one of the stores is the hotspot or unavailable", &["address", "store"], BucketSpec::None, MetricSubsystem::Configured, true),
    metric_spec!("TiKVGRPCConnTransientFailureCounter", MetricKind::CounterVec, "connection_transient_failure_count", "Counter of gRPC connection transient failure", &["address", "store"], BucketSpec::None, MetricSubsystem::Configured, true),
    metric_spec!("TiKVPanicCounter", MetricKind::CounterVec, "panic_total", "Counter of panic.", &["type"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVForwardRequestCounter", MetricKind::CounterVec, "forward_request_counter", "Counter of tikv request being forwarded through another node", &["from_store", "to_store", "type", "result"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVTSFutureWaitDuration", MetricKind::Histogram, "ts_future_wait_seconds", "Bucketed histogram of seconds cost for waiting timestamp future.", &[], BucketSpec::Exponential { start: 0.000005, factor: 2.0, count: 30 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVSafeTSUpdateCounter", MetricKind::CounterVec, "safets_update_counter", "Counter of tikv safe_ts being updated.", &["result", "store"], BucketSpec::None, MetricSubsystem::Configured, true),
    metric_spec!("TiKVMinSafeTSGapSeconds", MetricKind::GaugeVec, "min_safets_gap_seconds", "The minimal (non-zero) SafeTS gap for each store.", &["store"], BucketSpec::None, MetricSubsystem::Configured, true),
    metric_spec!("TiKVReplicaSelectorFailureCounter", MetricKind::CounterVec, "replica_selector_failure_counter", "Counter of the reason why the replica selector cannot yield a potential leader.", &["type"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVRequestRetryTimesHistogram", MetricKind::Histogram, "request_retry_times", "Bucketed histogram of how many times a region request retries.", &[], BucketSpec::Explicit(&[1.0, 2.0, 3.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0]), MetricSubsystem::Configured, false),
    metric_spec!("TiKVTxnCommitBackoffSeconds", MetricKind::Histogram, "txn_commit_backoff_seconds", "Bucketed histogram of the total backoff duration in committing a transaction.", &[], BucketSpec::Exponential { start: 0.001, factor: 2.0, count: 22 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVTxnCommitBackoffCount", MetricKind::Histogram, "txn_commit_backoff_count", "Bucketed histogram of the backoff count in committing a transaction.", &[], BucketSpec::Exponential { start: 1.0, factor: 2.0, count: 12 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVSmallReadDuration", MetricKind::Histogram, "tikv_small_read_duration", "Read time of TiKV small read.", &[], BucketSpec::Exponential { start: 0.0005, factor: 2.0, count: 28 }, MetricSubsystem::Sli, false),
    metric_spec!("TiKVReadThroughput", MetricKind::Histogram, "tikv_read_throughput", "Read throughput of TiKV read in Bytes/s.", &[], BucketSpec::Exponential { start: 1024.0, factor: 2.0, count: 13 }, MetricSubsystem::Sli, false),
    metric_spec!("TiKVUnsafeDestroyRangeFailuresCounterVec", MetricKind::CounterVec, "gc_unsafe_destroy_range_failures", "Counter of unsafe destroyrange failures", &["type"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVPrewriteAssertionUsageCounter", MetricKind::CounterVec, "prewrite_assertion_count", "Counter of assertions used in prewrite requests", &["type"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVGrpcConnectionState", MetricKind::GaugeVec, "grpc_connection_state", "State of gRPC connection", &["connection_id", "store_ip", "grpc_state"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVAggressiveLockedKeysCounter", MetricKind::CounterVec, "aggressive_locking_count", "Counter of keys locked in aggressive locking mode", &["type"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVStoreLivenessGauge", MetricKind::GaugeVec, "store_liveness_state", "Liveness state of each tikv", &["store"], BucketSpec::None, MetricSubsystem::Configured, true),
    metric_spec!("TiKVStoreSlowScoreGauge", MetricKind::GaugeVec, "store_slow_score", "Slow scores of each tikv node based on RPC timecosts", &["store"], BucketSpec::None, MetricSubsystem::Configured, true),
    metric_spec!("TiKVFeedbackSlowScoreGauge", MetricKind::GaugeVec, "feedback_slow_score", "Slow scores of each tikv node that is calculated by TiKV and sent to the client by health feedback", &["store"], BucketSpec::None, MetricSubsystem::Configured, true),
    metric_spec!("TiKVHealthFeedbackOpsCounter", MetricKind::CounterVec, "health_feedback_ops_counter", "Counter of operations about TiKV health feedback", &["scope", "type"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVPreferLeaderFlowsGauge", MetricKind::GaugeVec, "prefer_leader_flows_gauge", "Counter of flows under PreferLeader mode.", &["type", "store"], BucketSpec::None, MetricSubsystem::Configured, true),
    metric_spec!("TiKVStaleReadCounter", MetricKind::CounterVec, "stale_read_counter", "Counter of stale read hit/miss", &["result"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVStaleReadReqCounter", MetricKind::CounterVec, "stale_read_req_counter", "Counter of stale read requests", &["type"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVStaleReadBytes", MetricKind::CounterVec, "stale_read_bytes", "Counter of stale read requests bytes", &["result", "direction"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVPipelinedFlushLenHistogram", MetricKind::Histogram, "pipelined_flush_len", "Bucketed histogram of length of pipelined flushed memdb", &[], BucketSpec::Exponential { start: 1000.0, factor: 2.0, count: 16 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVPipelinedFlushSizeHistogram", MetricKind::Histogram, "pipelined_flush_size", "Bucketed histogram of size of pipelined flushed memdb", &[], BucketSpec::Exponential { start: 16777216.0, factor: 1.2, count: 13 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVPipelinedFlushDuration", MetricKind::Histogram, "pipelined_flush_duration", "Flush time of pipelined memdb.", &[], BucketSpec::Exponential { start: 0.0005, factor: 2.0, count: 28 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVValidateReadTSFromPDCount", MetricKind::Counter, "validate_read_ts_from_pd_count", "Counter of validating read ts by getting a timestamp from PD", &[], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVLowResolutionTSOUpdateIntervalSecondsGauge", MetricKind::Gauge, "low_resolution_tso_update_interval_seconds", "The actual working update interval for the low resolution TSO. As there are adaptive mechanism internally, this value may differ from the config.", &[], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVStaleRegionFromPDCounter", MetricKind::Counter, "stale_region_from_pd", "Counter of stale region from PD", &[], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVBucketClampedCounter", MetricKind::Counter, "bucket_clamped", "Counter of bucket boundaries clamped to region boundaries", &[], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVStaleBucketFromPDCounter", MetricKind::Counter, "stale_bucket_from_pd", "Counter of stale bucket from PD", &[], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVPipelinedFlushThrottleSecondsHistogram", MetricKind::Histogram, "pipelined_flush_throttle_seconds", "Throttle durations of pipelined flushes.", &[], BucketSpec::Exponential { start: 0.0005, factor: 2.0, count: 28 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVTxnWriteConflictCounter", MetricKind::Counter, "txn_write_conflict_counter", "Counter of txn write conflict", &[], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVAsyncSendReqCounter", MetricKind::CounterVec, "async_send_req_total", "Counter of async send req by region request sender.", &["result"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVAsyncBatchGetCounter", MetricKind::CounterVec, "async_batch_get_total", "Counter of async batch get by txn snapshot.", &["result"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVReadRequestBytes", MetricKind::SummaryVec, "read_request_bytes", "Summary of read requests bytes", &["type", "result"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVTxnLagCommitTSWaitHistogram", MetricKind::HistogramVec, "txn_lag_commit_ts_wait_seconds", "Bucketed histogram of seconds waiting commit TSO lag.", &["result"], BucketSpec::Exponential { start: 0.0005, factor: 2.0, count: 16 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVTxnLagCommitTSAttemptHistogram", MetricKind::HistogramVec, "txn_lag_commit_ts_attempt_count", "Bucketed histogram of attempts to get the lagging TSO in one commit", &["result"], BucketSpec::Exponential { start: 1.0, factor: 2.0, count: 6 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVTxnFileRequestCounter", MetricKind::CounterVec, "txn_file_requests", "Counter of file-based transactions requests.", &["type"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVTxnFileErrorCounter", MetricKind::CounterVec, "txn_file_errors", "Counter of file-based transaction errors.", &["type"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVTxnFileWriteBytes", MetricKind::CounterVec, "txn_file_write_bytes", "Counter of file-based transactions write bytes.", &["scope"], BucketSpec::None, MetricSubsystem::Configured, false),
    metric_spec!("TiKVTxnFileMutationSizeHistogram", MetricKind::HistogramVec, "txn_file_mutation_size", "Histogram of file-based transactions mutation bytes.", &["scope"], BucketSpec::Exponential { start: 1048576.0, factor: 2.0, count: 17 }, MetricSubsystem::Configured, false),
    metric_spec!("TiKVTxnFileDuration", MetricKind::HistogramVec, "txn_file_duration", "Duration of executing file-based transactions.", &["scope"], BucketSpec::Exponential { start: 0.001, factor: 2.0, count: 20 }, MetricSubsystem::Configured, false),
];

/// One shard per observing thread, each written by that thread alone.
///
/// A metric written on every statement by every worker cannot afford a
/// locked read-modify-write: even on a line the CPU owns, `lock xadd` and a
/// `lock cmpxchg` loop cost tens of nanoseconds, and a statement makes
/// hundreds of observations. A shard only its own thread writes takes a
/// plain load and store instead; a collection sums the registered shards
/// (relaxed loads of whole counters). A thread whose locals are already
/// gone (in its exit) writes the shared `fallback` with atomic
/// read-modify-writes.
mod thread_shards {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, PoisonError};

    static NEXT_ID: AtomicUsize = AtomicUsize::new(0);

    /// A thread's shards by [`ThreadShards`] id: the pointer for the fast
    /// path and the owning `Arc` that keeps it alive.
    type Local = (Vec<*const ()>, Vec<Arc<dyn std::any::Any + Send + Sync>>);

    thread_local! {
        static LOCAL: std::cell::RefCell<Local> = const { std::cell::RefCell::new((Vec::new(), Vec::new())) };
    }

    #[derive(Debug)]
    pub(super) struct ThreadShards<S> {
        id: usize,
        shards: Mutex<Vec<Arc<S>>>,
        fallback: S,
    }

    impl<S: Send + Sync + 'static> ThreadShards<S> {
        pub(super) fn new(fallback: S) -> Self {
            Self { id: NEXT_ID.fetch_add(1, Ordering::Relaxed), shards: Mutex::default(), fallback }
        }

        /// Runs `f` on the calling thread's own shard (`true`: no other
        /// thread writes it), made by `make` at the thread's first use, or
        /// on the shared fallback (`false`) once the thread's locals are gone.
        #[inline]
        pub(super) fn with<R>(&self, make: impl FnOnce() -> S, f: impl FnOnce(&S, bool) -> R) -> R {
            let local = LOCAL.try_with(|cell| {
                let mut local = cell.borrow_mut();
                if let Some(&shard) = local.0.get(self.id).filter(|shard| !shard.is_null()) {
                    return shard;
                }
                let shard = Arc::new(make());
                self.shards.lock().unwrap_or_else(PoisonError::into_inner).push(Arc::clone(&shard));
                let pointer = Arc::as_ptr(&shard).cast::<()>();
                if local.0.len() <= self.id {
                    local.0.resize(self.id + 1, std::ptr::null());
                }
                local.0[self.id] = pointer;
                local.1.push(shard);
                pointer
            });
            match local {
                // SAFETY: the pointer was stored under this instance's id,
                // which no other instance has, from an `Arc<S>` this thread's
                // locals keep alive for the thread's life.
                Ok(shard) => f(unsafe { &*shard.cast::<S>() }, true),
                Err(_) => f(&self.fallback, false),
            }
        }

        /// Visits the fallback and every thread's shard.
        pub(super) fn for_each(&self, mut f: impl FnMut(&S)) {
            f(&self.fallback);
            for shard in self.shards.lock().unwrap_or_else(PoisonError::into_inner).iter() {
                f(shard);
            }
        }
    }

    /// Adds `value` to `counter`: a plain load and store when only this
    /// thread writes it (`exclusive`), an atomic add otherwise.
    #[inline]
    pub(super) fn add(counter: &std::sync::atomic::AtomicU64, value: u64, exclusive: bool) {
        if exclusive {
            counter.store(counter.load(Ordering::Relaxed).wrapping_add(value), Ordering::Relaxed);
        } else {
            counter.fetch_add(value, Ordering::Relaxed);
        }
    }

    /// Adds `value` to the `f64` whose bits `sum` holds (see [`add`]).
    #[inline]
    pub(super) fn add_f64(sum: &std::sync::atomic::AtomicU64, value: f64, exclusive: bool) {
        if exclusive {
            sum.store((f64::from_bits(sum.load(Ordering::Relaxed)) + value).to_bits(), Ordering::Relaxed);
            return;
        }
        let mut current = sum.load(Ordering::Relaxed);
        loop {
            let next = (f64::from_bits(current) + value).to_bits();
            match sum.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }
    }
}

#[repr(align(64))]
#[derive(Debug, Default)]
struct SummaryShard {
    count: std::sync::atomic::AtomicU64,
    sum_bits: std::sync::atomic::AtomicU64,
}

#[derive(Debug)]
struct SummaryValue {
    shards: thread_shards::ThreadShards<SummaryShard>,
}

impl Default for SummaryValue {
    fn default() -> Self {
        Self { shards: thread_shards::ThreadShards::new(SummaryShard::default()) }
    }
}

impl SummaryValue {
    fn observe(&self, value: f64) {
        self.shards.with(SummaryShard::default, |shard, exclusive| {
            thread_shards::add(&shard.count, 1, exclusive);
            thread_shards::add_f64(&shard.sum_bits, value, exclusive);
        });
    }

    fn snapshot(&self) -> (u64, f64) {
        let mut count = 0u64;
        let mut sum = 0.0f64;
        self.shards.for_each(|shard| {
            count = count.wrapping_add(shard.count.load(std::sync::atomic::Ordering::Relaxed));
            sum += f64::from_bits(shard.sum_bits.load(std::sync::atomic::Ordering::Relaxed));
        });
        (count, sum)
    }
}

#[derive(Debug)]
struct SummaryVecInner {
    desc: Desc,
    children: Mutex<BTreeMap<Vec<String>, Arc<SummaryValue>>>,
}

/// A no-quantile Prometheus summary vector matching client-go's summary use.
///
/// `rust-prometheus` does not provide a summary collector. The client-go
/// package does not configure quantiles, so this implementation retains the
/// exact summary count/sum exposition without inventing histogram buckets.
#[derive(Clone)]
pub struct SummaryVec {
    inner: Arc<SummaryVecInner>,
}

impl fmt::Debug for SummaryVec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SummaryVec")
            .field("name", &self.inner.desc.fq_name)
            .field("labels", &self.inner.desc.variable_labels)
            .finish_non_exhaustive()
    }
}

impl SummaryVec {
    fn new(opts: Opts, variable_labels: &[&str]) -> prometheus::Result<Self> {
        let desc = Desc::new(
            opts.fq_name(),
            opts.help,
            variable_labels
                .iter()
                .map(|label| (*label).to_owned())
                .collect(),
            opts.const_labels,
        )?;
        Ok(Self {
            inner: Arc::new(SummaryVecInner {
                desc,
                children: Mutex::new(BTreeMap::new()),
            }),
        })
    }

    /// Returns the child for the ordered variable-label values.
    pub fn with_label_values(&self, values: &[&str]) -> prometheus::Result<SummaryObserver> {
        if values.len() != self.inner.desc.variable_labels.len() {
            return Err(prometheus::Error::InconsistentCardinality {
                expect: self.inner.desc.variable_labels.len(),
                got: values.len(),
            });
        }
        let key: Vec<String> = values.iter().map(|value| (*value).to_owned()).collect();
        let state = self
            .inner
            .children
            .lock()
            .expect("summary vector lock poisoned")
            .entry(key)
            .or_default()
            .clone();
        Ok(SummaryObserver { state })
    }

    fn remove_label_values(&self, values: &[&str]) -> prometheus::Result<()> {
        if values.len() != self.inner.desc.variable_labels.len() {
            return Err(prometheus::Error::InconsistentCardinality {
                expect: self.inner.desc.variable_labels.len(),
                got: values.len(),
            });
        }
        let key: Vec<String> = values.iter().map(|value| (*value).to_owned()).collect();
        self.inner
            .children
            .lock()
            .expect("summary vector lock poisoned")
            .remove(&key)
            .ok_or_else(|| prometheus::Error::Msg("summary label values not found".to_owned()))?;
        Ok(())
    }
}

impl Collector for SummaryVec {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.inner.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let children = self
            .inner
            .children
            .lock()
            .expect("summary vector lock poisoned");
        if children.is_empty() {
            return Vec::new();
        }

        let mut family = MetricFamily::default();
        family.set_name(self.inner.desc.fq_name.clone());
        family.set_help(self.inner.desc.help.clone());
        family.set_field_type(MetricType::SUMMARY);
        for (values, state) in children.iter() {
            let mut pairs = self.inner.desc.const_label_pairs.clone();
            pairs.extend(
                self.inner
                    .desc
                    .variable_labels
                    .iter()
                    .zip(values)
                    .map(|(name, value)| label_pair(name, value)),
            );
            pairs.sort();

            let (count, sum) = state.snapshot();
            let mut summary = Summary::default();
            summary.set_sample_count(count);
            summary.set_sample_sum(sum);
            let mut metric = Metric::default();
            set_metric_labels(&mut metric, pairs);
            metric.set_summary(summary);
            family.mut_metric().push(metric);
        }
        vec![family]
    }
}

fn label_pair(name: &str, value: &str) -> LabelPair {
    let mut pair = LabelPair::default();
    pair.set_name(name.to_owned());
    pair.set_value(value.to_owned());
    pair
}

fn set_metric_labels(metric: &mut Metric, labels: Vec<LabelPair>) {
    metric.set_label(labels.into());
}

/// One bound child of a [`SummaryVec`].
#[derive(Clone, Debug)]
pub struct SummaryObserver {
    state: Arc<SummaryValue>,
}

impl SummaryObserver {
    /// Adds one observation to the summary count and sum.
    #[inline]
    pub fn observe(&self, value: f64) {
        self.state.observe(value);
    }

    /// Returns the current sample count.
    pub fn sample_count(&self) -> u64 {
        self.state.snapshot().0
    }

    /// Prometheus-style alias for [`Self::sample_count`].
    pub fn get_sample_count(&self) -> u64 {
        self.sample_count()
    }

    /// Returns the current sample sum.
    pub fn sample_sum(&self) -> f64 {
        self.state.snapshot().1
    }

    /// Prometheus-style alias for [`Self::sample_sum`].
    pub fn get_sample_sum(&self) -> f64 {
        self.sample_sum()
    }
}

#[repr(align(64))]
#[derive(Debug)]
/// One shard's counters, all in whole cache lines of its own: slot 0 holds
/// the sum's bits, slots `1..=n` the `n` buckets and slot `n + 1` the
/// observations above every bound (and NaN). The count is the bucket slots'
/// total, so an observation writes two counters, both the shard's own (the
/// count and sum beside the bucket pointer put two shards' headers on one
/// line, which two CPUs wrote).
struct HistogramShard {
    slots: ShardBuckets,
}

/// Eight bucket counters on a cache line of their own.
#[repr(align(64))]
#[derive(Debug, Default)]
struct BucketLine([std::sync::atomic::AtomicU64; 8]);

/// One shard's bucket counters, in whole cache lines: a shard's counters
/// never share a line with another shard's (or with another allocation),
/// so threads that observe into their own shards do not contend. A plain
/// `Box<[AtomicU64]>` of, say, 20 counters (160 bytes) sits in a 160-byte
/// allocator class whose slots straddle cache lines.
#[derive(Debug)]
struct ShardBuckets {
    lines: Box<[BucketLine]>,
    len: usize,
}

impl ShardBuckets {
    fn new(len: usize) -> Self {
        Self { lines: (0..len.div_ceil(8)).map(|_| BucketLine::default()).collect(), len }
    }

    fn len(&self) -> usize {
        self.len
    }

    fn get(&self, index: usize) -> &std::sync::atomic::AtomicU64 {
        &self.lines[index / 8].0[index % 8]
    }
}

impl HistogramShard {
    fn new(bucket_count: usize) -> Self {
        Self { slots: ShardBuckets::new(bucket_count + 2) }
    }

    fn sum_bits(&self) -> &std::sync::atomic::AtomicU64 {
        self.slots.get(0)
    }

    /// Bucket `index`; `index == n` is the slot above every bound.
    fn bucket(&self, index: usize) -> &std::sync::atomic::AtomicU64 {
        self.slots.get(1 + index)
    }

    fn count(&self) -> u64 {
        (1..self.slots.len())
            .map(|slot| self.slots.get(slot).load(std::sync::atomic::Ordering::Relaxed))
            .fold(0u64, u64::wrapping_add)
    }
}

#[derive(Debug)]
struct ShardedHistogramValue {
    upper_bounds: Box<[f64]>,
    /// The first bound, when each bound is exactly twice the one before
    /// (Go `prometheus.ExponentialBuckets(start, 2, n)`): a value's bucket is
    /// then its exponent, with no bound read.
    doubling_from: Option<f64>,
    shards: thread_shards::ThreadShards<HistogramShard>,
}

impl ShardedHistogramValue {
    fn new(upper_bounds: &[f64]) -> Self {
        let count = upper_bounds.len();
        Self {
            upper_bounds: upper_bounds.to_vec().into_boxed_slice(),
            doubling_from: upper_bounds.first().copied().filter(|first| {
                first.is_normal()
                    && *first > 0.0
                    && upper_bounds.windows(2).all(|pair| pair[1] == pair[0] * 2.0)
            }),
            shards: thread_shards::ThreadShards::new(HistogramShard::new(count)),
        }
    }

    /// The first bucket whose bound is not below `value`; past the last one
    /// for a value above every bound, and for a NaN.
    fn bucket_of(&self, value: f64) -> usize {
        let count = self.upper_bounds.len();
        if value.is_nan() {
            return count;
        }
        let Some(first) = self.doubling_from else {
            return self.upper_bounds.partition_point(|&bound| value > bound);
        };
        if value <= first {
            return 0;
        }
        // `value` is at least `first * 2^exponent` but for the division's
        // rounding, which can only reach a power of two, so one comparison
        // with that (exact) bound settles it.
        let exponent = ((value / first).to_bits() >> 52) as usize - 1023;
        if exponent >= count {
            return count;
        }
        let bound = first * f64::from_bits((exponent as u64 + 1023) << 52);
        exponent + usize::from(value > bound)
    }

    fn observe(&self, value: f64) {
        let idx = self.bucket_of(value);
        let count = self.upper_bounds.len();
        self.shards.with(
            || HistogramShard::new(count),
            |shard, exclusive| {
                thread_shards::add(shard.bucket(idx), 1, exclusive);
                thread_shards::add_f64(shard.sum_bits(), value, exclusive);
            },
        );
    }

    fn sample_count(&self) -> u64 {
        let mut count = 0u64;
        self.shards.for_each(|shard| count = count.wrapping_add(shard.count()));
        count
    }

    fn sample_sum(&self) -> f64 {
        let mut sum = 0.0f64;
        self.shards.for_each(|shard| {
            sum += f64::from_bits(shard.sum_bits().load(std::sync::atomic::Ordering::Relaxed));
        });
        sum
    }

    fn to_proto(&self) -> ProtoHistogram {
        let mut count = 0u64;
        let mut sum = 0.0f64;
        let mut bucket_counts = vec![0u64; self.upper_bounds.len()];
        self.shards.for_each(|shard| {
            count = count.wrapping_add(shard.count());
            sum += f64::from_bits(shard.sum_bits().load(std::sync::atomic::Ordering::Relaxed));
            for (index, slot) in bucket_counts.iter_mut().enumerate() {
                *slot = slot.wrapping_add(shard.bucket(index).load(std::sync::atomic::Ordering::Relaxed));
            }
        });
        let mut cumulative = 0u64;
        let mut proto_buckets = Vec::with_capacity(self.upper_bounds.len());
        for (&bound, bucket_count) in self.upper_bounds.iter().zip(bucket_counts) {
            cumulative = cumulative.wrapping_add(bucket_count);
            let mut pb = ProtoBucket::default();
            pb.set_upper_bound(bound);
            pb.set_cumulative_count(cumulative);
            proto_buckets.push(pb);
        }
        let mut proto = ProtoHistogram::default();
        proto.set_sample_count(count);
        proto.set_sample_sum(sum);
        proto.set_bucket(proto_buckets.into());
        proto
    }
}

fn validate_and_extract_buckets(mut buckets: Vec<f64>) -> prometheus::Result<Vec<f64>> {
    if buckets.is_empty() {
        buckets = prometheus::DEFAULT_BUCKETS.to_vec();
    }
    let mut prev = f64::NEG_INFINITY;
    let mut cleaned = Vec::with_capacity(buckets.len());
    for bound in buckets {
        if bound.is_infinite() && bound.is_sign_positive() {
            continue;
        }
        if bound.is_nan() || bound <= prev {
            return Err(prometheus::Error::Msg(
                "histogram buckets must be strictly increasing finite numbers".to_owned(),
            ));
        }
        prev = bound;
        cleaned.push(bound);
    }
    Ok(cleaned)
}

/// Cache-line-sharded Prometheus histogram avoiding cross-thread atomic contention.
#[derive(Clone, Debug)]
pub struct ShardedHistogram {
    desc: Option<Arc<Desc>>,
    state: Arc<ShardedHistogramValue>,
}

impl ShardedHistogram {
    /// Creates a scalar sharded histogram from [`HistogramOpts`].
    pub fn with_opts(opts: HistogramOpts) -> prometheus::Result<Self> {
        let buckets = validate_and_extract_buckets(opts.buckets)?;
        let desc = Desc::new(
            opts.common_opts.fq_name(),
            opts.common_opts.help,
            Vec::new(),
            opts.common_opts.const_labels,
        )?;
        Ok(Self {
            desc: Some(Arc::new(desc)),
            state: Arc::new(ShardedHistogramValue::new(&buckets)),
        })
    }

    /// Records one observation.
    #[inline]
    pub fn observe(&self, value: f64) {
        self.state.observe(value);
    }

    /// Returns the total sample count across all shards.
    pub fn get_sample_count(&self) -> u64 {
        self.state.sample_count()
    }

    /// Returns the total sample sum across all shards.
    pub fn get_sample_sum(&self) -> f64 {
        self.state.sample_sum()
    }
}

impl Collector for ShardedHistogram {
    fn desc(&self) -> Vec<&Desc> {
        self.desc.as_deref().into_iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let Some(desc) = &self.desc else {
            return Vec::new();
        };
        let mut family = MetricFamily::default();
        family.set_name(desc.fq_name.clone());
        family.set_help(desc.help.clone());
        family.set_field_type(MetricType::HISTOGRAM);
        let mut metric = Metric::default();
        set_metric_labels(&mut metric, desc.const_label_pairs.clone());
        metric.set_histogram(self.state.to_proto());
        family.mut_metric().push(metric);
        vec![family]
    }
}

#[derive(Debug)]
struct ShardedHistogramVecInner {
    desc: Desc,
    upper_bounds: Box<[f64]>,
    children: Mutex<BTreeMap<Vec<String>, Arc<ShardedHistogramValue>>>,
}

/// Cache-line-sharded Prometheus histogram vector.
#[derive(Clone)]
pub struct ShardedHistogramVec {
    inner: Arc<ShardedHistogramVecInner>,
}

impl fmt::Debug for ShardedHistogramVec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardedHistogramVec")
            .field("name", &self.inner.desc.fq_name)
            .field("labels", &self.inner.desc.variable_labels)
            .finish_non_exhaustive()
    }
}

impl ShardedHistogramVec {
    /// Creates a new sharded histogram vector.
    pub fn new(opts: HistogramOpts, variable_labels: &[&str]) -> prometheus::Result<Self> {
        let buckets = validate_and_extract_buckets(opts.buckets)?;
        let desc = Desc::new(
            opts.common_opts.fq_name(),
            opts.common_opts.help,
            variable_labels.iter().map(|label| (*label).to_owned()).collect(),
            opts.common_opts.const_labels,
        )?;
        Ok(Self {
            inner: Arc::new(ShardedHistogramVecInner {
                desc,
                upper_bounds: buckets.into_boxed_slice(),
                children: Mutex::new(BTreeMap::new()),
            }),
        })
    }

    /// Returns the child histogram for the given label values.
    pub fn get_metric_with_label_values(
        &self,
        values: &[&str],
    ) -> prometheus::Result<ShardedHistogram> {
        if values.len() != self.inner.desc.variable_labels.len() {
            return Err(prometheus::Error::InconsistentCardinality {
                expect: self.inner.desc.variable_labels.len(),
                got: values.len(),
            });
        }
        let key: Vec<String> = values.iter().map(|value| (*value).to_owned()).collect();
        let state = self
            .inner
            .children
            .lock()
            .expect("histogram vector lock poisoned")
            .entry(key)
            .or_insert_with(|| Arc::new(ShardedHistogramValue::new(&self.inner.upper_bounds)))
            .clone();
        Ok(ShardedHistogram { desc: None, state })
    }

    /// Panicking convenience wrapper matching `prometheus::HistogramVec::with_label_values`.
    pub fn with_label_values(&self, values: &[&str]) -> ShardedHistogram {
        self.get_metric_with_label_values(values)
            .expect("histogram label cardinality mismatch")
    }

    /// Removes one child series by label values.
    pub fn remove_label_values(&self, values: &[&str]) -> prometheus::Result<()> {
        if values.len() != self.inner.desc.variable_labels.len() {
            return Err(prometheus::Error::InconsistentCardinality {
                expect: self.inner.desc.variable_labels.len(),
                got: values.len(),
            });
        }
        let key: Vec<String> = values.iter().map(|value| (*value).to_owned()).collect();
        self.inner
            .children
            .lock()
            .expect("histogram vector lock poisoned")
            .remove(&key)
            .ok_or_else(|| prometheus::Error::Msg("histogram label values not found".to_owned()))?;
        Ok(())
    }
}

impl Collector for ShardedHistogramVec {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.inner.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let children = self
            .inner
            .children
            .lock()
            .expect("histogram vector lock poisoned");
        if children.is_empty() {
            return Vec::new();
        }
        let mut family = MetricFamily::default();
        family.set_name(self.inner.desc.fq_name.clone());
        family.set_help(self.inner.desc.help.clone());
        family.set_field_type(MetricType::HISTOGRAM);
        for (values, state) in children.iter() {
            let mut pairs = self.inner.desc.const_label_pairs.clone();
            pairs.extend(
                self.inner
                    .desc
                    .variable_labels
                    .iter()
                    .zip(values)
                    .map(|(name, value)| label_pair(name, value)),
            );
            pairs.sort();
            let mut metric = Metric::default();
            set_metric_labels(&mut metric, pairs);
            metric.set_histogram(state.to_proto());
            family.mut_metric().push(metric);
        }
        vec![family]
    }
}

/// One shard's count on a cache line of its own.
#[repr(align(64))]
#[derive(Debug, Default)]
struct CounterShard(std::sync::atomic::AtomicU64);

/// A counter's value as per-thread shards (see `thread_shards`): an
/// increment writes its own thread's line with no locked instruction, and a
/// collection sums the shards.
#[derive(Debug)]
struct ShardedCounterValue {
    shards: thread_shards::ThreadShards<CounterShard>,
}

impl Default for ShardedCounterValue {
    fn default() -> Self {
        Self { shards: thread_shards::ThreadShards::new(CounterShard::default()) }
    }
}

impl ShardedCounterValue {
    #[inline]
    fn inc_by(&self, value: u64) {
        self.shards.with(CounterShard::default, |shard, exclusive| thread_shards::add(&shard.0, value, exclusive));
    }

    fn get(&self) -> u64 {
        let mut total = 0u64;
        self.shards.for_each(|shard| total = total.wrapping_add(shard.0.load(std::sync::atomic::Ordering::Relaxed)));
        total
    }

    fn to_proto(&self) -> prometheus::proto::Counter {
        let mut counter = prometheus::proto::Counter::default();
        counter.set_value(self.get() as f64);
        counter
    }
}

/// Cache-line-sharded Prometheus counter of whole increments (Go's
/// `Counter.Inc`, whose integer path is one atomic add): it exports as a
/// plain counter. For counters every statement increments.
#[derive(Clone, Debug)]
pub struct ShardedCounter {
    desc: Option<Arc<Desc>>,
    state: Arc<ShardedCounterValue>,
}

impl ShardedCounter {
    /// Creates a scalar sharded counter from [`Opts`].
    pub fn with_opts(opts: Opts) -> prometheus::Result<Self> {
        let desc = Desc::new(opts.fq_name(), opts.help, Vec::new(), opts.const_labels)?;
        Ok(Self { desc: Some(Arc::new(desc)), state: Arc::default() })
    }

    /// Adds one.
    #[inline]
    pub fn inc(&self) {
        self.state.inc_by(1);
    }

    /// Adds `value`.
    #[inline]
    pub fn inc_by(&self, value: u64) {
        self.state.inc_by(value);
    }

    /// The total across all shards, as Prometheus reports it.
    pub fn get(&self) -> f64 {
        self.state.get() as f64
    }
}

impl Collector for ShardedCounter {
    fn desc(&self) -> Vec<&Desc> {
        self.desc.as_deref().into_iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let Some(desc) = &self.desc else {
            return Vec::new();
        };
        let mut family = MetricFamily::default();
        family.set_name(desc.fq_name.clone());
        family.set_help(desc.help.clone());
        family.set_field_type(MetricType::COUNTER);
        let mut metric = Metric::default();
        set_metric_labels(&mut metric, desc.const_label_pairs.clone());
        metric.set_counter(self.state.to_proto());
        family.mut_metric().push(metric);
        vec![family]
    }
}

#[derive(Debug)]
struct ShardedCounterVecInner {
    desc: Desc,
    children: Mutex<BTreeMap<Vec<String>, Arc<ShardedCounterValue>>>,
}

/// Cache-line-sharded Prometheus counter vector (see [`ShardedCounter`]).
#[derive(Clone)]
pub struct ShardedCounterVec {
    inner: Arc<ShardedCounterVecInner>,
}

impl fmt::Debug for ShardedCounterVec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardedCounterVec")
            .field("name", &self.inner.desc.fq_name)
            .field("labels", &self.inner.desc.variable_labels)
            .finish_non_exhaustive()
    }
}

impl ShardedCounterVec {
    /// Creates a new sharded counter vector.
    pub fn new(opts: Opts, variable_labels: &[&str]) -> prometheus::Result<Self> {
        let desc = Desc::new(
            opts.fq_name(),
            opts.help,
            variable_labels.iter().map(|label| (*label).to_owned()).collect(),
            opts.const_labels,
        )?;
        Ok(Self { inner: Arc::new(ShardedCounterVecInner { desc, children: Mutex::new(BTreeMap::new()) }) })
    }

    /// Returns the child counter for the given label values.
    pub fn get_metric_with_label_values(&self, values: &[&str]) -> prometheus::Result<ShardedCounter> {
        if values.len() != self.inner.desc.variable_labels.len() {
            return Err(prometheus::Error::InconsistentCardinality {
                expect: self.inner.desc.variable_labels.len(),
                got: values.len(),
            });
        }
        let key: Vec<String> = values.iter().map(|value| (*value).to_owned()).collect();
        let state = self
            .inner
            .children
            .lock()
            .expect("counter vector lock poisoned")
            .entry(key)
            .or_default()
            .clone();
        Ok(ShardedCounter { desc: None, state })
    }

    /// Panicking convenience wrapper matching `prometheus::CounterVec::with_label_values`.
    pub fn with_label_values(&self, values: &[&str]) -> ShardedCounter {
        self.get_metric_with_label_values(values)
            .expect("counter label cardinality mismatch")
    }

    /// `prometheus::CounterVec::reset`: drops every child, so the vector
    /// exports none until a label set is asked for again (a child kept
    /// from before counts on but is no longer exported).
    pub fn reset(&self) {
        self.inner.children.lock().expect("counter vector lock poisoned").clear();
    }
}

impl Collector for ShardedCounterVec {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.inner.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let children = self.inner.children.lock().expect("counter vector lock poisoned");
        if children.is_empty() {
            return Vec::new();
        }
        let mut family = MetricFamily::default();
        family.set_name(self.inner.desc.fq_name.clone());
        family.set_help(self.inner.desc.help.clone());
        family.set_field_type(MetricType::COUNTER);
        for (values, state) in children.iter() {
            let mut pairs = self.inner.desc.const_label_pairs.clone();
            pairs.extend(
                self.inner
                    .desc
                    .variable_labels
                    .iter()
                    .zip(values)
                    .map(|(name, value)| label_pair(name, value)),
            );
            pairs.sort();
            let mut metric = Metric::default();
            set_metric_labels(&mut metric, pairs);
            metric.set_counter(state.to_proto());
            family.mut_metric().push(metric);
        }
        vec![family]
    }
}

/// One initialized collector in a [`ClientGoMetrics`] registry.
#[derive(Clone)]
pub enum ClientGoCollector {
    /// Scalar counter.
    Counter(Counter),
    /// Counter vector.
    CounterVec(CounterVec),
    /// Scalar gauge.
    Gauge(Gauge),
    /// Gauge vector.
    GaugeVec(GaugeVec),
    /// Scalar histogram.
    Histogram(ShardedHistogram),
    /// Histogram vector.
    HistogramVec(ShardedHistogramVec),
    /// No-quantile summary vector.
    SummaryVec(SummaryVec),
}

impl fmt::Debug for ClientGoCollector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Counter(_) => "Counter",
            Self::CounterVec(_) => "CounterVec",
            Self::Gauge(_) => "Gauge",
            Self::GaugeVec(_) => "GaugeVec",
            Self::Histogram(_) => "Histogram",
            Self::HistogramVec(_) => "HistogramVec",
            Self::SummaryVec(_) => "SummaryVec",
        })
    }
}

impl ClientGoCollector {
    fn boxed_collector(&self) -> Box<dyn Collector> {
        match self {
            Self::Counter(metric) => Box::new(metric.clone()),
            Self::CounterVec(metric) => Box::new(metric.clone()),
            Self::Gauge(metric) => Box::new(metric.clone()),
            Self::GaugeVec(metric) => Box::new(metric.clone()),
            Self::Histogram(metric) => Box::new(metric.clone()),
            Self::HistogramVec(metric) => Box::new(metric.clone()),
            Self::SummaryVec(metric) => Box::new(metric.clone()),
        }
    }

    fn collect(&self) -> Vec<MetricFamily> {
        match self {
            Self::Counter(metric) => metric.collect(),
            Self::CounterVec(metric) => metric.collect(),
            Self::Gauge(metric) => metric.collect(),
            Self::GaugeVec(metric) => metric.collect(),
            Self::Histogram(metric) => metric.collect(),
            Self::HistogramVec(metric) => metric.collect(),
            Self::SummaryVec(metric) => metric.collect(),
        }
    }
}

fn configured_subsystem<'a>(spec: &MetricSpec, subsystem: &'a str) -> &'a str {
    match spec.subsystem {
        MetricSubsystem::Configured => subsystem,
        MetricSubsystem::Sli => "sli",
    }
}

fn collector_opts(
    spec: &MetricSpec,
    namespace: &str,
    subsystem: &str,
    const_labels: &HashMap<String, String>,
) -> Opts {
    Opts::new(spec.metric_name, spec.help)
        .namespace(namespace)
        .subsystem(configured_subsystem(spec, subsystem))
        .const_labels(const_labels.clone())
}

fn histogram_opts(
    spec: &MetricSpec,
    namespace: &str,
    subsystem: &str,
    const_labels: &HashMap<String, String>,
) -> prometheus::Result<HistogramOpts> {
    let mut opts = HistogramOpts::new(spec.metric_name, spec.help)
        .namespace(namespace)
        .subsystem(configured_subsystem(spec, subsystem))
        .const_labels(const_labels.clone());
    if let Some(buckets) = spec.buckets.values()? {
        opts = opts.buckets(buckets);
    }
    Ok(opts)
}

fn create_collector(
    spec: &MetricSpec,
    namespace: &str,
    subsystem: &str,
    const_labels: &HashMap<String, String>,
) -> prometheus::Result<ClientGoCollector> {
    let collector = match spec.kind {
        MetricKind::Counter => ClientGoCollector::Counter(Counter::with_opts(collector_opts(
            spec,
            namespace,
            subsystem,
            const_labels,
        ))?),
        MetricKind::CounterVec => ClientGoCollector::CounterVec(CounterVec::new(
            collector_opts(spec, namespace, subsystem, const_labels),
            spec.labels,
        )?),
        MetricKind::Gauge => ClientGoCollector::Gauge(Gauge::with_opts(collector_opts(
            spec,
            namespace,
            subsystem,
            const_labels,
        ))?),
        MetricKind::GaugeVec => ClientGoCollector::GaugeVec(GaugeVec::new(
            collector_opts(spec, namespace, subsystem, const_labels),
            spec.labels,
        )?),
        MetricKind::Histogram => ClientGoCollector::Histogram(ShardedHistogram::with_opts(
            histogram_opts(spec, namespace, subsystem, const_labels)?,
        )?),
        MetricKind::HistogramVec => ClientGoCollector::HistogramVec(ShardedHistogramVec::new(
            histogram_opts(spec, namespace, subsystem, const_labels)?,
            spec.labels,
        )?),
        MetricKind::SummaryVec => ClientGoCollector::SummaryVec(SummaryVec::new(
            collector_opts(spec, namespace, subsystem, const_labels),
            spec.labels,
        )?),
    };
    Ok(collector)
}

/// A shortcut observer backed by either a histogram or source-exact summary.
#[derive(Clone, Debug)]
pub enum ClientGoObserver {
    /// Histogram child.
    Histogram(ShardedHistogram),
    /// Summary child.
    Summary(SummaryObserver),
}

impl ClientGoObserver {
    /// Records one observation.
    #[inline]
    pub fn observe(&self, value: f64) {
        match self {
            Self::Histogram(observer) => observer.observe(value),
            Self::Summary(observer) => observer.observe(value),
        }
    }

    /// Returns the current sample count.
    pub fn sample_count(&self) -> u64 {
        match self {
            Self::Histogram(observer) => observer.get_sample_count(),
            Self::Summary(observer) => observer.sample_count(),
        }
    }

    /// Prometheus-style alias for [`Self::sample_count`].
    pub fn get_sample_count(&self) -> u64 {
        self.sample_count()
    }

    /// Returns the current sample sum.
    pub fn sample_sum(&self) -> f64 {
        match self {
            Self::Histogram(observer) => observer.get_sample_sum(),
            Self::Summary(observer) => observer.sample_sum(),
        }
    }

    /// Prometheus-style alias for [`Self::sample_sum`].
    pub fn get_sample_sum(&self) -> f64 {
        self.sample_sum()
    }
}

/// One initialized pre-bound shortcut from `metrics/shortcuts.go`.
#[derive(Clone, Debug)]
pub enum ClientGoShortcut {
    /// Histogram or summary observer.
    Observer(ClientGoObserver),
    /// Counter child.
    Counter(Counter),
    /// Gauge child.
    Gauge(Gauge),
}

fn shortcut_type_error(spec: &ShortcutSpec) -> prometheus::Error {
    prometheus::Error::Msg(format!(
        "source shortcut {} does not match parent {}",
        spec.source_name,
        spec.metric_source_name.unwrap_or("<nil>")
    ))
}

/// The registry's maps by Go global name: the transaction paths look their
/// shortcuts up by name on every lock and commit, and FxHash folds a name 8
/// bytes per step where std's SipHash ran its full rounds.
type ByName<V> = crate::util::fx_hash::FxHashMap<&'static str, V>;

fn bind_shortcut(
    spec: &ShortcutSpec,
    collectors: &ByName<ClientGoCollector>,
) -> prometheus::Result<Option<ClientGoShortcut>> {
    let Some(metric_source_name) = spec.metric_source_name else {
        return Ok(None);
    };
    let collector = collectors
        .get(metric_source_name)
        .ok_or_else(|| shortcut_type_error(spec))?;
    let shortcut = match (spec.kind, collector) {
        (ShortcutKind::Observer, ClientGoCollector::HistogramVec(metric)) => {
            ClientGoShortcut::Observer(ClientGoObserver::Histogram(
                metric.get_metric_with_label_values(spec.label_values)?,
            ))
        }
        (ShortcutKind::Observer, ClientGoCollector::SummaryVec(metric)) => {
            ClientGoShortcut::Observer(ClientGoObserver::Summary(
                metric.with_label_values(spec.label_values)?,
            ))
        }
        (ShortcutKind::Counter, ClientGoCollector::CounterVec(metric)) => {
            ClientGoShortcut::Counter(metric.get_metric_with_label_values(spec.label_values)?)
        }
        (ShortcutKind::Gauge, ClientGoCollector::GaugeVec(metric)) => {
            ClientGoShortcut::Gauge(metric.get_metric_with_label_values(spec.label_values)?)
        }
        _ => return Err(shortcut_type_error(spec)),
    };
    Ok(Some(shortcut))
}

/// An owned initialization of every metric global and shortcut in the package.
#[derive(Debug)]
pub struct ClientGoMetrics {
    namespace: String,
    subsystem: String,
    const_labels: HashMap<String, String>,
    collectors: ByName<ClientGoCollector>,
    shortcuts: ByName<ClientGoShortcut>,
}

impl ClientGoMetrics {
    /// Constructs all source-initialized collectors and shortcuts.
    ///
    /// The two SLI metrics retain client-go's fixed `sli` subsystem. The
    /// declared-but-uninitialized source globals remain absent from their
    /// corresponding lookup methods.
    pub fn new(
        namespace: impl Into<String>,
        subsystem: impl Into<String>,
        const_labels: HashMap<String, String>,
    ) -> prometheus::Result<Self> {
        let namespace = namespace.into();
        let subsystem = subsystem.into();
        let mut collectors = ByName::with_capacity_and_hasher(97, Default::default());
        for spec in CLIENT_GO_METRIC_SPECS {
            if spec.initialized {
                collectors.insert(
                    spec.source_name,
                    create_collector(spec, &namespace, &subsystem, &const_labels)?,
                );
            }
        }

        let mut shortcuts = ByName::with_capacity_and_hasher(149, Default::default());
        for spec in CLIENT_GO_SHORTCUT_SPECS {
            if let Some(shortcut) = bind_shortcut(spec, &collectors)? {
                shortcuts.insert(spec.source_name, shortcut);
            }
        }

        Ok(Self {
            namespace,
            subsystem,
            const_labels,
            collectors,
            shortcuts,
        })
    }

    /// Constructs the package's `tikv`/`client_go` default initialization.
    pub fn new_default() -> prometheus::Result<Self> {
        Self::new(DEFAULT_NAMESPACE, DEFAULT_SUBSYSTEM, HashMap::new())
    }

    /// Returns the configured namespace.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// Returns the configured non-SLI subsystem.
    pub fn subsystem(&self) -> &str {
        &self.subsystem
    }

    /// Returns the constant labels copied into every initialized collector.
    pub fn const_labels(&self) -> &HashMap<String, String> {
        &self.const_labels
    }

    /// Returns an initialized collector by its Go global name.
    pub fn collector(&self, source_name: &str) -> Option<&ClientGoCollector> {
        self.collectors.get(source_name)
    }

    /// Returns a scalar counter by its Go global name.
    pub fn counter(&self, source_name: &str) -> Option<&Counter> {
        match self.collector(source_name) {
            Some(ClientGoCollector::Counter(metric)) => Some(metric),
            _ => None,
        }
    }

    /// Returns a counter vector by its Go global name.
    pub fn counter_vec(&self, source_name: &str) -> Option<&CounterVec> {
        match self.collector(source_name) {
            Some(ClientGoCollector::CounterVec(metric)) => Some(metric),
            _ => None,
        }
    }

    /// Returns a scalar gauge by its Go global name.
    pub fn gauge(&self, source_name: &str) -> Option<&Gauge> {
        match self.collector(source_name) {
            Some(ClientGoCollector::Gauge(metric)) => Some(metric),
            _ => None,
        }
    }

    /// Returns a gauge vector by its Go global name.
    pub fn gauge_vec(&self, source_name: &str) -> Option<&GaugeVec> {
        match self.collector(source_name) {
            Some(ClientGoCollector::GaugeVec(metric)) => Some(metric),
            _ => None,
        }
    }

    /// Returns a scalar histogram by its Go global name.
    pub fn histogram(&self, source_name: &str) -> Option<&ShardedHistogram> {
        match self.collector(source_name) {
            Some(ClientGoCollector::Histogram(metric)) => Some(metric),
            _ => None,
        }
    }

    /// Returns a histogram vector by its Go global name.
    pub fn histogram_vec(&self, source_name: &str) -> Option<&ShardedHistogramVec> {
        match self.collector(source_name) {
            Some(ClientGoCollector::HistogramVec(metric)) => Some(metric),
            _ => None,
        }
    }

    /// Returns a summary vector by its Go global name.
    pub fn summary_vec(&self, source_name: &str) -> Option<&SummaryVec> {
        match self.collector(source_name) {
            Some(ClientGoCollector::SummaryVec(metric)) => Some(metric),
            _ => None,
        }
    }

    /// Returns an initialized shortcut by its Go global name.
    pub fn shortcut(&self, source_name: &str) -> Option<&ClientGoShortcut> {
        self.shortcuts.get(source_name)
    }

    /// Registers all 97 source-registered collectors in source order.
    pub fn register_metrics(&self, registry: &Registry) -> prometheus::Result<()> {
        for spec in CLIENT_GO_METRIC_SPECS {
            if let Some(collector) = self.collectors.get(spec.source_name) {
                registry.register(collector.boxed_collector())?;
            }
        }
        Ok(())
    }

    /// Registers all metrics and panics on an invalid or duplicate descriptor.
    pub fn must_register_metrics(&self, registry: &Registry) {
        self.register_metrics(registry)
            .expect("client-go metric registration failed");
    }

    /// Returns one vector handle by its Go global name.
    pub fn metric_vec(&self, source_name: &str) -> Option<MetricVecHandle> {
        let spec = metric_spec_by_source_name(source_name)?;
        let collector = self.collector(source_name)?;
        match collector {
            ClientGoCollector::CounterVec(_)
            | ClientGoCollector::GaugeVec(_)
            | ClientGoCollector::HistogramVec(_)
            | ClientGoCollector::SummaryVec(_) => Some(MetricVecHandle {
                spec,
                collector: collector.clone(),
            }),
            _ => None,
        }
    }

    /// Returns the 15 vectors client-go tracks for stale-store cleanup.
    pub fn store_metric_vec_list(&self) -> Vec<MetricVecHandle> {
        CLIENT_GO_METRIC_SPECS
            .iter()
            .filter(|spec| spec.store_scoped)
            .map(|spec| {
                self.metric_vec(spec.source_name)
                    .expect("store metric spec must describe an initialized vector")
            })
            .collect()
    }

    /// Returns transaction commit counts for 2PC, async commit, and 1PC.
    pub fn get_txn_commit_counter(&self) -> TxnCommitCounter {
        TxnCommitCounter {
            two_pc: self.shortcut_counter_value("TwoPCTxnCounterOk"),
            async_commit: self.shortcut_counter_value("AsyncCommitTxnCounterOk"),
            one_pc: self.shortcut_counter_value("OnePCTxnCounterOk"),
        }
    }

    fn shortcut_counter_value(&self, source_name: &str) -> i64 {
        match self.shortcut(source_name) {
            Some(ClientGoShortcut::Counter(counter)) => counter.get() as i64,
            _ => -1,
        }
    }

    /// Applies client-go's small-read versus throughput SLI classification.
    pub fn observe_read_sli(&self, read_keys: u64, read_time: f64, read_size: f64) {
        if read_keys == 0 || read_time == 0.0 {
            return;
        }
        if read_keys <= 20 && read_size < 1024.0 * 1024.0 {
            self.histogram("TiKVSmallReadDuration")
                .expect("small-read histogram must be initialized")
                .observe(read_time);
        } else {
            self.histogram("TiKVReadThroughput")
                .expect("read-throughput histogram must be initialized")
                .observe(read_size / read_time);
        }
    }
}

impl Default for ClientGoMetrics {
    fn default() -> Self {
        Self::new_default().expect("the pinned default metric definitions are valid")
    }
}

static GLOBAL_CLIENT_GO_METRICS_GENERATION: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(1);

lazy_static::lazy_static! {
    /// Loaded by every request's metric updates: a load writes only the
    /// loading thread's slot, not a lock or count every core shares.
    static ref GLOBAL_CLIENT_GO_METRICS: arc_swap::ArcSwap<ClientGoMetrics> =
        arc_swap::ArcSwap::from_pointee(ClientGoMetrics::default());
}

pub(crate) fn global_metrics_generation() -> u64 {
    GLOBAL_CLIENT_GO_METRICS_GENERATION.load(std::sync::atomic::Ordering::Acquire)
}

/// Returns the process-wide metrics initialization used by client operations.
pub fn global_metrics() -> arc_swap::Guard<Arc<ClientGoMetrics>> {
    GLOBAL_CLIENT_GO_METRICS.load()
}

/// Reinitializes process-wide metrics with a namespace and subsystem.
pub fn init_metrics(
    namespace: impl Into<String>,
    subsystem: impl Into<String>,
) -> prometheus::Result<()> {
    init_metrics_with_const_labels(namespace, subsystem, HashMap::new())
}

/// Reinitializes process-wide metrics with namespace, subsystem, and constant labels.
pub fn init_metrics_with_const_labels(
    namespace: impl Into<String>,
    subsystem: impl Into<String>,
    const_labels: HashMap<String, String>,
) -> prometheus::Result<()> {
    let metrics = Arc::new(ClientGoMetrics::new(namespace, subsystem, const_labels)?);
    GLOBAL_CLIENT_GO_METRICS.store(metrics);
    GLOBAL_CLIENT_GO_METRICS_GENERATION.fetch_add(1, std::sync::atomic::Ordering::Release);
    Ok(())
}

/// Tries to register the current process-wide metrics in Prometheus's default registry.
pub fn try_register_metrics() -> prometheus::Result<()> {
    global_metrics().register_metrics(prometheus::default_registry())
}

/// Registers the current process-wide metrics and panics on failure.
///
/// This preserves client-go's `RegisterMetrics`/`MustRegister` contract. Use
/// [`try_register_metrics`] when a native Rust caller needs a recoverable error.
pub fn register_metrics() {
    try_register_metrics().expect("client-go metric registration failed");
}

/// Returns the process-wide list of vectors subject to stale-store cleanup.
pub fn get_store_metric_vec_list() -> Vec<MetricVecHandle> {
    global_metrics().store_metric_vec_list()
}

/// Returns the process-wide transaction commit counter snapshot.
pub fn get_txn_commit_counter() -> TxnCommitCounter {
    global_metrics().get_txn_commit_counter()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TxnCommitProtocol {
    TwoPc,
    AsyncCommit,
    OnePc,
}

/// Adds `value` to the client-go counter shortcut `source_name`.
pub(crate) fn add_shortcut_counter(source_name: &str, value: f64) {
    match global_metrics().shortcut(source_name) {
        Some(ClientGoShortcut::Counter(counter)) => counter.inc_by(value),
        shortcut => panic!("shortcut {source_name} is not a counter: {shortcut:?}"),
    }
}

pub(crate) fn record_txn_commit(protocol: TxnCommitProtocol, succeeded: bool) {
    let source_name = match (protocol, succeeded) {
        (TxnCommitProtocol::TwoPc, true) => "TwoPCTxnCounterOk",
        (TxnCommitProtocol::TwoPc, false) => "TwoPCTxnCounterError",
        (TxnCommitProtocol::AsyncCommit, true) => "AsyncCommitTxnCounterOk",
        (TxnCommitProtocol::AsyncCommit, false) => "AsyncCommitTxnCounterError",
        (TxnCommitProtocol::OnePc, true) => "OnePCTxnCounterOk",
        (TxnCommitProtocol::OnePc, false) => "OnePCTxnCounterError",
    };
    match global_metrics().shortcut(source_name) {
        Some(ClientGoShortcut::Counter(counter)) => counter.inc(),
        shortcut => panic!("transaction shortcut {source_name} is not a counter: {shortcut:?}"),
    }
}

/// Applies client-go's read-SLI classification to the process-wide metrics.
pub fn observe_read_sli(read_keys: u64, read_time: f64, read_size: f64) {
    global_metrics().observe_read_sli(read_keys, read_time, read_size);
}

/// Finds exact metric metadata by Go global name.
pub fn metric_spec_by_source_name(source_name: &str) -> Option<&'static MetricSpec> {
    CLIENT_GO_METRIC_SPECS
        .iter()
        .find(|spec| spec.source_name == source_name)
}

/// Finds exact shortcut metadata by Go global name.
pub fn shortcut_spec_by_source_name(source_name: &str) -> Option<&'static ShortcutSpec> {
    CLIENT_GO_SHORTCUT_SPECS
        .iter()
        .find(|spec| spec.source_name == source_name)
}

/// Source-shaped transaction commit protocol counters.
#[derive(
    Clone, Copy, Debug, Default, Eq, PartialEq, serde_derive::Deserialize, serde_derive::Serialize,
)]
pub struct TxnCommitCounter {
    /// Successful 2PC transactions.
    #[serde(rename = "twoPC")]
    pub two_pc: i64,
    /// Successful async-commit transactions.
    #[serde(rename = "asyncCommit")]
    pub async_commit: i64,
    /// Successful 1PC transactions.
    #[serde(rename = "onePC")]
    pub one_pc: i64,
}

impl TxnCommitCounter {
    /// Returns the component-wise difference from an earlier counter snapshot.
    pub fn subtract(self, rhs: Self) -> Self {
        Self {
            two_pc: self.two_pc - rhs.two_pc,
            async_commit: self.async_commit - rhs.async_commit,
            one_pc: self.one_pc - rhs.one_pc,
        }
    }
}

/// A cloneable handle for one metric vector.
#[derive(Clone, Debug)]
pub struct MetricVecHandle {
    spec: &'static MetricSpec,
    collector: ClientGoCollector,
}

impl MetricVecHandle {
    /// Returns the source metric global name.
    pub fn source_name(&self) -> &'static str {
        self.spec.source_name
    }

    /// Returns the ordered variable-label names.
    pub fn labels(&self) -> &'static [&'static str] {
        self.spec.labels
    }

    /// Collects this vector's current Prometheus metric families.
    pub fn collect(&self) -> Vec<MetricFamily> {
        self.collector.collect()
    }

    /// Deletes every child whose variable labels contain all given pairs.
    pub fn delete_partial_match(&self, labels: &[(&str, &str)]) -> usize {
        if labels
            .iter()
            .any(|(name, _)| !self.spec.labels.contains(name))
        {
            return 0;
        }

        let mut matches = BTreeSet::new();
        for family in self.collect() {
            for metric in family.get_metric() {
                if labels.iter().all(|(name, value)| {
                    metric
                        .get_label()
                        .iter()
                        .any(|pair| pair.name() == *name && pair.value() == *value)
                }) {
                    let values = self
                        .spec
                        .labels
                        .iter()
                        .map(|name| {
                            metric
                                .get_label()
                                .iter()
                                .find(|pair| pair.name() == *name)
                                .map(|pair| pair.value().to_owned())
                        })
                        .collect::<Option<Vec<_>>>();
                    if let Some(values) = values {
                        matches.insert(values);
                    }
                }
            }
        }

        matches
            .into_iter()
            .filter(|values| {
                let borrowed: Vec<&str> = values.iter().map(String::as_str).collect();
                self.remove_label_values(&borrowed).is_ok()
            })
            .count()
    }

    fn remove_label_values(&self, values: &[&str]) -> prometheus::Result<()> {
        match &self.collector {
            ClientGoCollector::CounterVec(metric) => metric.remove_label_values(values),
            ClientGoCollector::GaugeVec(metric) => metric.remove_label_values(values),
            ClientGoCollector::HistogramVec(metric) => metric.remove_label_values(values),
            ClientGoCollector::SummaryVec(metric) => metric.remove_label_values(values),
            _ => Err(prometheus::Error::Msg(
                "scalar collector cannot be used as a metric vector".to_owned(),
            )),
        }
    }
}

/// Finds one nonzero store ID still tracked by a vector but absent from `valid_store_ids`.
pub fn find_next_stale_store_id(
    collector: &MetricVecHandle,
    valid_store_ids: &HashSet<u64>,
) -> u64 {
    for family in collector.collect() {
        for metric in family.get_metric() {
            let Some(store_id) = metric
                .get_label()
                .iter()
                .find(|pair| pair.name() == labels::STORE)
                .and_then(|pair| pair.value().parse::<u64>().ok())
            else {
                continue;
            };
            if store_id != 0 && !valid_store_ids.contains(&store_id) {
                return store_id;
            }
        }
    }
    0
}

#[cfg(test)]
mod thread_shard_tests {
    use super::*;

    /// Observations from many threads, each into its own shard, add up
    /// exactly: no lost update, every shard registered.
    #[test]
    fn every_threads_observations_are_counted() {
        let counter = ShardedCounter::with_opts(Opts::new("thread_shard_counter", "help")).unwrap();
        let histogram = ShardedHistogram::with_opts(
            HistogramOpts::new("thread_shard_histogram", "help").buckets(vec![1.0, 10.0]),
        )
        .unwrap();
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..10_000 {
                        counter.inc();
                        histogram.observe(2.0);
                    }
                });
            }
        });
        assert_eq!(counter.get(), 80_000.0);
        assert_eq!(histogram.get_sample_count(), 80_000);
        assert_eq!(histogram.get_sample_sum(), 160_000.0);
    }
}

#[cfg(test)]
mod tests {
    /// A shard's bucket counters start a cache line and fill whole lines, so
    /// no two shards (threads) write the same line, whatever the bucket count.
    #[test]
    fn histogram_shards_never_share_a_cache_line() {
        for buckets in [1, 7, 8, 9, 20, 29] {
            let value = ShardedHistogramValue::new(&(0..buckets).map(|bound| bound as f64).collect::<Vec<_>>());
            // Shards are made by each thread's first observation.
            std::thread::scope(|scope| {
                for _ in 0..4 {
                    scope.spawn(|| value.observe(0.5));
                }
            });
            let mut lines = std::collections::HashSet::new();
            let mut shards = Vec::new();
            value.shards.for_each(|shard| shards.push(shard as *const HistogramShard));
            for shard in shards.into_iter().map(|shard| unsafe { &*shard }) {
                let first = shard.slots.get(0) as *const _ as usize;
                assert_eq!(first % 64, 0, "{buckets} buckets: a shard's counters start a line");
                for index in 0..shard.slots.len() {
                    let line = shard.slots.get(index) as *const _ as usize / 64;
                    lines.insert((line, std::ptr::addr_of!(*shard) as usize));
                }
            }
            let mut owners = std::collections::HashMap::new();
            for (line, shard) in lines {
                assert_eq!(*owners.entry(line).or_insert(shard), shard, "{buckets} buckets: a line holds two shards' counters");
            }
            value.observe(0.5);
            assert_eq!(value.sample_count(), 5);
        }
    }

    /// The count is every observation's, the buckets cumulative over the
    /// bounds, and the sum every value's: one below the first bound, one on
    /// a bound, one above every bound and a NaN (counted, in no bucket, and
    /// making the sum NaN, as prometheus' histogram does).
    #[test]
    fn histogram_counts_every_observation_and_buckets_by_bound() {
        let value = ShardedHistogramValue::new(&[1.0, 2.0]);
        for observed in [0.5, 2.0, 7.0] {
            value.observe(observed);
        }
        let proto = value.to_proto();
        assert_eq!(proto.get_sample_count(), 3);
        assert_eq!(proto.get_sample_sum(), 9.5);
        let cumulative: Vec<u64> = proto.get_bucket().iter().map(|bucket| bucket.cumulative_count()).collect();
        assert_eq!(cumulative, vec![1, 2]);
        value.observe(f64::NAN);
        assert_eq!(value.sample_count(), 4);
        assert!(value.sample_sum().is_nan());
        let plain = prometheus::Histogram::with_opts(prometheus::HistogramOpts::new("h", "h").buckets(vec![1.0, 2.0])).unwrap();
        for observed in [0.5, 2.0, 7.0, f64::NAN] {
            plain.observe(observed);
        }
        assert_eq!(plain.get_sample_count(), value.sample_count());
    }

    /// A sharded counter vector exports what a plain counter vector does
    /// after the same increments from many threads: the same family, type,
    /// labels and totals.
    #[test]
    fn a_sharded_counter_vec_exports_as_a_counter_vec() {
        let sharded = ShardedCounterVec::new(Opts::new("sharded_total", "help"), &["db", "type"]).unwrap();
        let plain = CounterVec::new(Opts::new("sharded_total", "help"), &["db", "type"]).unwrap();
        std::thread::scope(|scope| {
            for thread in 0..8 {
                let (sharded, plain) = (&sharded, &plain);
                scope.spawn(move || {
                    for i in 0..1000 {
                        let labels = ["", if (i + thread) % 3 == 0 { "Select" } else { "Update" }];
                        sharded.with_label_values(&labels).inc();
                        plain.with_label_values(&labels).inc();
                    }
                });
            }
        });
        sharded.with_label_values(&["test", "Insert"]).inc_by(5);
        plain.with_label_values(&["test", "Insert"]).inc_by(5.0);
        // The registry sorts a family's series on gather; a plain vector
        // collects them in hash order.
        let sorted = |mut families: Vec<MetricFamily>| {
            for family in &mut families {
                family.mut_metric().sort_by_key(|metric| {
                    metric.get_label().iter().map(|pair| pair.value().to_owned()).collect::<Vec<_>>()
                });
            }
            families
        };
        assert_eq!(sorted(sharded.collect()), sorted(plain.collect()));
        assert_eq!(sharded.with_label_values(&["test", "Insert"]).get(), 5.0);
        // A reset drops the series, as the plain vector's does (which still
        // collects an empty family; a registry's gather skips empty ones).
        sharded.reset();
        plain.reset();
        let exported = |families: Vec<MetricFamily>| {
            families.into_iter().filter(|family| !family.get_metric().is_empty()).collect::<Vec<_>>()
        };
        assert_eq!(exported(sharded.collect()), exported(plain.collect()));
        assert_eq!(sharded.with_label_values(&["test", "Insert"]).get(), 0.0);
    }

    use super::*;

    fn child_values(labels: &[&str], store_id: &str) -> Vec<String> {
        labels
            .iter()
            .enumerate()
            .map(|(index, label)| {
                if *label == labels::STORE {
                    store_id.to_owned()
                } else {
                    format!("value-{index}")
                }
            })
            .collect()
    }

    fn exercise_collector(spec: &MetricSpec, collector: &ClientGoCollector) {
        let values = child_values(spec.labels, "7");
        let values: Vec<&str> = values.iter().map(String::as_str).collect();
        match collector {
            ClientGoCollector::Counter(metric) => metric.inc(),
            ClientGoCollector::CounterVec(metric) => {
                metric.get_metric_with_label_values(&values).unwrap().inc()
            }
            ClientGoCollector::Gauge(metric) => metric.set(3.0),
            ClientGoCollector::GaugeVec(metric) => metric
                .get_metric_with_label_values(&values)
                .unwrap()
                .set(3.0),
            ClientGoCollector::Histogram(metric) => metric.observe(3.0),
            ClientGoCollector::HistogramVec(metric) => metric
                .get_metric_with_label_values(&values)
                .unwrap()
                .observe(3.0),
            ClientGoCollector::SummaryVec(metric) => {
                metric.with_label_values(&values).unwrap().observe(3.0)
            }
        }
    }

    fn expected_metric_type(kind: MetricKind) -> MetricType {
        match kind {
            MetricKind::Counter | MetricKind::CounterVec => MetricType::COUNTER,
            MetricKind::Gauge | MetricKind::GaugeVec => MetricType::GAUGE,
            MetricKind::Histogram | MetricKind::HistogramVec => MetricType::HISTOGRAM,
            MetricKind::SummaryVec => MetricType::SUMMARY,
        }
    }

    fn expected_name(spec: &MetricSpec, namespace: &str, subsystem: &str) -> String {
        let subsystem = match spec.subsystem {
            MetricSubsystem::Configured => subsystem,
            MetricSubsystem::Sli => "sli",
        };
        [namespace, subsystem, spec.metric_name]
            .into_iter()
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join("_")
    }

    #[test]
    fn source_inventory_is_atomic_unique_and_preserves_nil_globals() {
        assert_eq!(CLIENT_GO_METRIC_SPECS.len(), 98);
        assert_eq!(
            CLIENT_GO_METRIC_SPECS
                .iter()
                .filter(|spec| spec.initialized)
                .count(),
            97
        );
        assert_eq!(
            CLIENT_GO_METRIC_SPECS
                .iter()
                .filter(|spec| !spec.initialized)
                .map(|spec| spec.source_name)
                .collect::<Vec<_>>(),
            ["TiKVPessimisticLockKeysDuration"]
        );
        assert_eq!(
            CLIENT_GO_METRIC_SPECS
                .iter()
                .filter(|spec| spec.store_scoped)
                .map(|spec| spec.source_name)
                .collect::<Vec<_>>(),
            [
                "TiKVSendReqHistogram",
                "TiKVSendReqBySourceSummary",
                "TiKVRPCNetLatencyHistogram",
                "TiKVRegionErrorCounter",
                "TiKVRPCErrorCounter",
                "TiKVStatusDuration",
                "TiKVBatchRequestStageDuration",
                "TiKVStoreLimitErrorCounter",
                "TiKVGRPCConnTransientFailureCounter",
                "TiKVSafeTSUpdateCounter",
                "TiKVMinSafeTSGapSeconds",
                "TiKVStoreLivenessGauge",
                "TiKVStoreSlowScoreGauge",
                "TiKVFeedbackSlowScoreGauge",
                "TiKVPreferLeaderFlowsGauge",
            ]
        );

        let metric_names: HashSet<_> = CLIENT_GO_METRIC_SPECS
            .iter()
            .map(|spec| spec.source_name)
            .collect();
        assert_eq!(metric_names.len(), CLIENT_GO_METRIC_SPECS.len());
        let registered_names: HashSet<_> = CLIENT_GO_METRIC_SPECS
            .iter()
            .filter(|spec| spec.initialized)
            .map(|spec| (spec.subsystem, spec.metric_name))
            .collect();
        assert_eq!(registered_names.len(), 97);

        assert_eq!(CLIENT_GO_SHORTCUT_SPECS.len(), 151);
        assert_eq!(
            CLIENT_GO_SHORTCUT_SPECS
                .iter()
                .filter(|spec| spec.initialized())
                .count(),
            149
        );
        assert_eq!(
            CLIENT_GO_SHORTCUT_SPECS
                .iter()
                .filter(|spec| !spec.initialized())
                .map(|spec| spec.source_name)
                .collect::<Vec<_>>(),
            ["BatchRecvHistogramOK", "BatchRecvHistogramError"]
        );
        let shortcut_names: HashSet<_> = CLIENT_GO_SHORTCUT_SPECS
            .iter()
            .map(|spec| spec.source_name)
            .collect();
        assert_eq!(shortcut_names.len(), CLIENT_GO_SHORTCUT_SPECS.len());
    }

    #[test]
    fn every_initialized_collector_registers_with_exact_metadata() {
        let mut const_labels = HashMap::new();
        const_labels.insert("cluster".to_owned(), "source-test".to_owned());
        let metrics = ClientGoMetrics::new("custom", "client", const_labels).unwrap();
        assert_eq!(metrics.collectors.len(), 97);
        assert_eq!(metrics.shortcuts.len(), 149);
        assert!(metrics
            .collector("TiKVPessimisticLockKeysDuration")
            .is_none());
        assert!(metrics.shortcut("BatchRecvHistogramOK").is_none());
        assert!(metrics.shortcut("BatchRecvHistogramError").is_none());

        for spec in CLIENT_GO_METRIC_SPECS
            .iter()
            .filter(|spec| spec.initialized)
        {
            let collector = metrics.collector(spec.source_name).unwrap();
            exercise_collector(spec, collector);
        }

        let registry = Registry::new();
        metrics.register_metrics(&registry).unwrap();
        let families = registry.gather();
        assert_eq!(families.len(), 97);

        for spec in CLIENT_GO_METRIC_SPECS
            .iter()
            .filter(|spec| spec.initialized)
        {
            let name = expected_name(spec, "custom", "client");
            let family = families
                .iter()
                .find(|family| family.name() == name)
                .unwrap_or_else(|| panic!("missing family {name} for {}", spec.source_name));
            assert_eq!(family.get_help(), spec.help, "{}", spec.source_name);
            assert_eq!(
                family.get_field_type(),
                expected_metric_type(spec.kind),
                "{}",
                spec.source_name
            );
            assert!(!family.get_metric().is_empty(), "{}", spec.source_name);
            for metric in family.get_metric() {
                let label_names: HashSet<_> = metric
                    .get_label()
                    .iter()
                    .map(|pair| pair.name())
                    .collect();
                assert!(label_names.contains("cluster"), "{}", spec.source_name);
                for label in spec.labels {
                    assert!(label_names.contains(label), "{}: {label}", spec.source_name);
                }
                match spec.buckets {
                    BucketSpec::None => {}
                    BucketSpec::Exponential { count, .. } => assert_eq!(
                        metric.get_histogram().get_bucket().len(),
                        count,
                        "{}",
                        spec.source_name
                    ),
                    BucketSpec::Explicit(values) => assert_eq!(
                        metric.get_histogram().get_bucket().len(),
                        values.len(),
                        "{}",
                        spec.source_name
                    ),
                }
                if spec.kind == MetricKind::SummaryVec {
                    assert!(metric.get_summary().get_quantile().is_empty());
                }
            }
            if spec.kind == MetricKind::SummaryVec {
                assert!(family
                    .get_metric()
                    .iter()
                    .any(|metric| metric.get_summary().get_sample_count() >= 1));
            }
        }
        assert!(matches!(
            metrics.register_metrics(&registry),
            Err(prometheus::Error::AlreadyReg)
        ));
    }

    #[test]
    fn shortcuts_share_parent_children_and_commit_snapshots() {
        let metrics = ClientGoMetrics::new_default().unwrap();
        let before = metrics.get_txn_commit_counter();
        for name in [
            "TwoPCTxnCounterOk",
            "AsyncCommitTxnCounterOk",
            "OnePCTxnCounterOk",
        ] {
            match metrics.shortcut(name).unwrap() {
                ClientGoShortcut::Counter(counter) => counter.inc(),
                shortcut => panic!("unexpected shortcut {shortcut:?}"),
            }
        }
        let after = metrics.get_txn_commit_counter();
        assert_eq!(
            after.subtract(before),
            TxnCommitCounter {
                two_pc: 1,
                async_commit: 1,
                one_pc: 1,
            }
        );
        assert_eq!(
            serde_json::to_string(&after.subtract(before)).unwrap(),
            r#"{"twoPC":1,"asyncCommit":1,"onePC":1}"#
        );

        let observer = match metrics.shortcut("BackoffHistogramRPC").unwrap() {
            ClientGoShortcut::Observer(observer) => observer,
            shortcut => panic!("unexpected shortcut {shortcut:?}"),
        };
        observer.observe(0.5);
        assert_eq!(observer.sample_count(), 1);
        assert_eq!(observer.sample_sum(), 0.5);

        let summary = match metrics.shortcut("ReadRequestLeaderLocalBytes").unwrap() {
            ClientGoShortcut::Observer(observer) => observer,
            shortcut => panic!("unexpected shortcut {shortcut:?}"),
        };
        summary.observe(1024.0);
        assert_eq!(summary.sample_count(), 1);
        assert_eq!(summary.sample_sum(), 1024.0);

        match metrics
            .shortcut("LockResolverAsyncRunningTasksForReadResolve")
            .unwrap()
        {
            ClientGoShortcut::Gauge(gauge) => {
                gauge.inc();
                assert_eq!(gauge.get(), 1.0);
            }
            shortcut => panic!("unexpected shortcut {shortcut:?}"),
        }
    }

    #[test]
    fn observe_read_sli_matches_source_boundaries() {
        let metrics = ClientGoMetrics::new_default().unwrap();
        let small = metrics.histogram("TiKVSmallReadDuration").unwrap();
        let throughput = metrics.histogram("TiKVReadThroughput").unwrap();
        metrics.observe_read_sli(0, 1.0, 1.0);
        metrics.observe_read_sli(1, 0.0, 1.0);
        assert_eq!(small.get_sample_count(), 0);
        assert_eq!(throughput.get_sample_count(), 0);

        metrics.observe_read_sli(20, 2.0, 1024.0 * 1024.0 - 1.0);
        assert_eq!(small.get_sample_count(), 1);
        assert_eq!(small.get_sample_sum(), 2.0);
        metrics.observe_read_sli(21, 2.0, 10.0);
        metrics.observe_read_sli(1, 4.0, 1024.0 * 1024.0);
        assert_eq!(throughput.get_sample_count(), 2);
        assert_eq!(throughput.get_sample_sum(), 5.0 + (1024.0 * 1024.0) / 4.0);
    }

    #[test]
    fn stale_store_search_and_partial_delete_cover_native_and_summary_vectors() {
        let metrics = ClientGoMetrics::new_default().unwrap();
        assert_eq!(metrics.store_metric_vec_list().len(), 15);
        let regions = metrics.metric_vec("TiKVRegionErrorCounter").unwrap();
        let region_counter = metrics.counter_vec("TiKVRegionErrorCounter").unwrap();
        region_counter.with_label_values(&["not_leader", "0"]).inc();
        region_counter.with_label_values(&["not_leader", "1"]).inc();
        region_counter
            .with_label_values(&["server_busy", "2"])
            .inc();
        let valid = HashSet::from([1]);
        assert_eq!(find_next_stale_store_id(&regions, &valid), 2);
        assert_eq!(regions.delete_partial_match(&[(labels::STORE, "2")]), 1);
        assert_eq!(regions.delete_partial_match(&[(labels::STORE, "2")]), 0);
        assert_eq!(find_next_stale_store_id(&regions, &valid), 0);

        let source_requests = metrics.metric_vec("TiKVSendReqBySourceSummary").unwrap();
        metrics
            .summary_vec("TiKVSendReqBySourceSummary")
            .unwrap()
            .with_label_values(&["get", "3", "false", "general", "external"])
            .unwrap()
            .observe(0.1);
        assert_eq!(find_next_stale_store_id(&source_requests, &valid), 3);
        assert_eq!(
            source_requests.delete_partial_match(&[(labels::STORE, "3")]),
            1
        );
        assert_eq!(find_next_stale_store_id(&source_requests, &valid), 0);
    }

    #[test]
    fn independent_initializations_do_not_share_values() {
        let first = ClientGoMetrics::new("one", "client", HashMap::new()).unwrap();
        let second = ClientGoMetrics::new("two", "client", HashMap::new()).unwrap();
        first.counter("TiKVTxnWriteConflictCounter").unwrap().inc();
        assert_eq!(
            first.counter("TiKVTxnWriteConflictCounter").unwrap().get(),
            1.0
        );
        assert_eq!(
            second.counter("TiKVTxnWriteConflictCounter").unwrap().get(),
            0.0
        );
    }

    #[test]
    fn process_global_initialization_drives_existing_consumers() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "metrics::tests::process_global_initialization_probe",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "global metrics probe failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    #[ignore = "runs in an isolated subprocess through the parent integration test"]
    fn process_global_initialization_probe() {
        let mut const_labels = HashMap::new();
        const_labels.insert("cluster".to_owned(), "first".to_owned());
        init_metrics_with_const_labels("probe", "client", const_labels).unwrap();
        let first = global_metrics();
        assert_eq!(get_store_metric_vec_list().len(), 15);
        assert_eq!(get_txn_commit_counter(), TxnCommitCounter::default());
        observe_read_sli(1, 0.5, 128.0);
        assert_eq!(
            first
                .histogram("TiKVSmallReadDuration")
                .unwrap()
                .get_sample_count(),
            1
        );
        crate::stats::increment_write_conflict();
        assert_eq!(
            first.counter("TiKVTxnWriteConflictCounter").unwrap().get(),
            1.0
        );
        let registry = Registry::new();
        first.register_metrics(&registry).unwrap();
        let family = registry
            .gather()
            .into_iter()
            .find(|family| family.name() == "probe_client_txn_write_conflict_counter")
            .unwrap();
        assert!(family.get_metric()[0]
            .get_label()
            .iter()
            .any(|pair| pair.name() == "cluster" && pair.value() == "first"));
        register_metrics();
        assert!(matches!(
            try_register_metrics(),
            Err(prometheus::Error::AlreadyReg)
        ));

        first
            .counter_vec("TiKVRegionErrorCounter")
            .unwrap()
            .with_label_values(&["server_busy", "8"])
            .inc();
        first
            .counter_vec("TiKVRegionErrorCounter")
            .unwrap()
            .with_label_values(&["not_leader", "9"])
            .inc();
        first
            .gauge_vec("TiKVStoreLivenessGauge")
            .unwrap()
            .with_label_values(&["9"])
            .set(1.0);
        assert_eq!(
            crate::stats::find_next_stale_store_id(&HashSet::new()),
            Some(9)
        );
        crate::stats::remove_store_metrics(9);
        assert_eq!(
            crate::stats::find_next_stale_store_id(&HashSet::new()),
            None
        );
        assert!(!first
            .metric_vec("TiKVRegionErrorCounter")
            .unwrap()
            .collect()
            .iter()
            .flat_map(|family| family.get_metric())
            .flat_map(|metric| metric.get_label())
            .any(|pair| pair.name() == labels::STORE && pair.value() == "9"));
        assert_eq!(
            first
                .counter_vec("TiKVRegionErrorCounter")
                .unwrap()
                .with_label_values(&["server_busy", "8"])
                .get(),
            1.0
        );

        init_metrics("replacement", "client").unwrap();
        crate::stats::increment_write_conflict();
        assert_eq!(
            global_metrics()
                .counter("TiKVTxnWriteConflictCounter")
                .unwrap()
                .get(),
            1.0
        );
        assert_eq!(
            first.counter("TiKVTxnWriteConflictCounter").unwrap().get(),
            1.0
        );
    }

    /// Doubling bounds find a value's bucket from its exponent; the answer is
    /// the search's, at every bound, on either side of it and past both ends.
    #[test]
    fn a_doubling_histogram_puts_each_value_in_the_bucket_a_search_finds() {
        for (start, count) in [(0.0005, 29), (0.0001, 25), (1.0, 30), (0.3, 1), (1e-300, 20)] {
            let bounds: Vec<f64> = (0..count).map(|i| start * 2f64.powi(i)).collect();
            let histogram = super::ShardedHistogramValue::new(&bounds);
            assert!(histogram.doubling_from.is_some(), "{start} x {count}");
            let mut values = vec![-1.0, 0.0, f64::MIN_POSITIVE, f64::INFINITY, f64::NEG_INFINITY, f64::MAX];
            for &bound in &bounds {
                values.extend([bound.next_down(), bound, bound.next_up(), bound * 1.5, bound / 3.0]);
            }
            for value in values {
                let searched = bounds.partition_point(|&bound| value > bound);
                assert_eq!(histogram.bucket_of(value), searched, "{value:e} from {start}");
            }
            assert_eq!(histogram.bucket_of(f64::NAN), bounds.len());
        }
        let linear = super::ShardedHistogramValue::new(&[1.0, 2.0, 3.0]);
        assert!(linear.doubling_from.is_none());
        assert_eq!([0.5, 2.0, 2.5, 9.0].map(|value| linear.bucket_of(value)), [0, 1, 2, 3]);
    }
}
