// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use crate::util::monotonic::Instant;

use prometheus::register_int_counter_vec;
use prometheus::Gauge;
use prometheus::GaugeVec;
use prometheus::Histogram;
use prometheus::IntCounterVec;
use prometheus::{Counter, CounterVec};

use crate::Result;

/// The hasher of a map whose keys are already hashes (the FNV-1a of a
/// series' name and label values): the key is its own hash, where the
/// default SipHash would hash it again on every observation.
#[derive(Default)]
struct KeyIsHash(u64);

impl std::hash::Hasher for KeyIsHash {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _: &[u8]) {
        unreachable!("the map's keys are u64 hashes");
    }

    fn write_u64(&mut self, key: u64) {
        self.0 = key;
    }
}

struct ResolvedSeries<T> {
    generation: u64,
    by_hash: std::collections::HashMap<
        u64,
        Vec<(&'static str, Box<[String]>, T)>,
        std::hash::BuildHasherDefault<KeyIsHash>,
    >,
}

impl<T> Default for ResolvedSeries<T> {
    fn default() -> Self {
        Self {
            generation: 0,
            by_hash: std::collections::HashMap::default(),
        }
    }
}

impl<T> ResolvedSeries<T> {
    fn hash_key(vector: &'static str, values: &[&str]) -> u64 {
        // The metric name is a static: its address names it, so it is mixed
        // in (and compared) as one word. The label values are mixed a word at
        // a time (FxHash's mix); the key only picks a bucket, which the
        // lookup then compares exactly.
        const K: u64 = 0x517c_c1b7_2722_0a95;
        let mix = |hash: u64, word: u64| (hash.rotate_left(5) ^ word).wrapping_mul(K);
        let mut h = mix(0xcbf29ce484222325, vector.as_ptr() as u64 ^ ((vector.len() as u64) << 48));
        for value in values {
            let bytes = value.as_bytes();
            let mut chunks = bytes.chunks_exact(8);
            for chunk in &mut chunks {
                h = mix(h, u64::from_le_bytes(chunk.try_into().expect("8 bytes")));
            }
            let mut tail = [0u8; 8];
            tail[..chunks.remainder().len()].copy_from_slice(chunks.remainder());
            h = mix(h, u64::from_le_bytes(tail) ^ ((bytes.len() as u64) << 56));
        }
        h
    }

    fn with_or_resolve<R>(
        &mut self,
        vector: &'static str,
        values: &[&str],
        resolve: impl FnOnce() -> T,
        use_series: impl FnOnce(&T) -> R,
    ) -> R {
        let generation = crate::metrics::global_metrics_generation();
        if self.generation != generation {
            self.by_hash.clear();
            self.generation = generation;
        }
        let hash = Self::hash_key(vector, values);
        let bucket = self.by_hash.entry(hash).or_default();
        if let Some((_, _, series)) = bucket.iter().find(|(name, labels, _)| {
            std::ptr::eq(*name, vector) && labels.iter().map(String::as_str).eq(values.iter().copied())
        }) {
            return use_series(series);
        }
        let series = resolve();
        let out = use_series(&series);
        bucket.push((
            vector,
            values.iter().map(|value| (*value).to_owned()).collect(),
            series,
        ));
        out
    }
}

thread_local! {
    static RESOLVED_COUNTERS: std::cell::RefCell<ResolvedSeries<Counter>> =
        std::cell::RefCell::default();
    static RESOLVED_GAUGES: std::cell::RefCell<ResolvedSeries<Gauge>> =
        std::cell::RefCell::default();
    static RESOLVED_HISTOGRAMS: std::cell::RefCell<ResolvedSeries<crate::metrics::ShardedHistogram>> =
        std::cell::RefCell::default();
    static RESOLVED_OBSERVERS: std::cell::RefCell<ResolvedSeries<crate::metrics::ClientGoObserver>> =
        std::cell::RefCell::default();
    static RESOLVED_STATIC_INT_COUNTERS: std::cell::RefCell<
        crate::util::fx_hash::FxHashMap<(usize, &'static str), prometheus::IntCounter>,
    > = std::cell::RefCell::default();
    static RESOLVED_STATIC_HISTOGRAMS: std::cell::RefCell<
        crate::util::fx_hash::FxHashMap<(usize, &'static str), crate::metrics::ShardedHistogram>,
    > = std::cell::RefCell::default();
}

struct ClientCounter(&'static str);

impl ClientCounter {
    #[cfg(test)]
    fn metric(&self) -> Counter {
        RESOLVED_COUNTERS.with(|series| {
            series.borrow_mut().with_or_resolve(
                self.0,
                &[],
                || {
                    crate::metrics::global_metrics()
                        .counter(self.0)
                        .unwrap_or_else(|| panic!("missing client-go counter {}", self.0))
                        .clone()
                },
                Counter::clone,
            )
        })
    }

    fn inc(&self) {
        RESOLVED_COUNTERS.with(|series| {
            series.borrow_mut().with_or_resolve(
                self.0,
                &[],
                || {
                    crate::metrics::global_metrics()
                        .counter(self.0)
                        .unwrap_or_else(|| panic!("missing client-go counter {}", self.0))
                        .clone()
                },
                Counter::inc,
            )
        });
    }

    #[cfg(test)]
    fn get(&self) -> f64 {
        self.metric().get()
    }
}

struct ClientCounterVec(&'static str);

impl ClientCounterVec {
    fn metric(&self) -> CounterVec {
        crate::metrics::global_metrics()
            .counter_vec(self.0)
            .unwrap_or_else(|| panic!("missing client-go counter vector {}", self.0))
            .clone()
    }

    fn with_label_values(&self, values: &[&str]) -> Counter {
        RESOLVED_COUNTERS.with(|series| {
            series.borrow_mut().with_or_resolve(
                self.0,
                values,
                || self.metric().with_label_values(values),
                Counter::clone,
            )
        })
    }
}

struct ClientGauge(&'static str);

impl ClientGauge {
    fn set(&self, value: f64) {
        RESOLVED_GAUGES.with(|series| {
            series.borrow_mut().with_or_resolve(
                self.0,
                &[],
                || {
                    crate::metrics::global_metrics()
                        .gauge(self.0)
                        .unwrap_or_else(|| panic!("missing client-go gauge {}", self.0))
                        .clone()
                },
                |gauge| gauge.set(value),
            )
        });
    }
}

struct ClientGaugeVec(&'static str);

impl ClientGaugeVec {
    fn metric(&self) -> GaugeVec {
        crate::metrics::global_metrics()
            .gauge_vec(self.0)
            .unwrap_or_else(|| panic!("missing client-go gauge vector {}", self.0))
            .clone()
    }

    fn with_label_values(&self, values: &[&str]) -> Gauge {
        RESOLVED_GAUGES.with(|series| {
            series.borrow_mut().with_or_resolve(
                self.0,
                values,
                || self.metric().with_label_values(values),
                Gauge::clone,
            )
        })
    }
}

struct ClientHistogram(&'static str);

impl ClientHistogram {
    #[cfg(test)]
    fn metric(&self) -> crate::metrics::ShardedHistogram {
        RESOLVED_HISTOGRAMS.with(|series| {
            series.borrow_mut().with_or_resolve(
                self.0,
                &[],
                || {
                    crate::metrics::global_metrics()
                        .histogram(self.0)
                        .unwrap_or_else(|| panic!("missing client-go histogram {}", self.0))
                        .clone()
                },
                crate::metrics::ShardedHistogram::clone,
            )
        })
    }

    fn observe(&self, value: f64) {
        RESOLVED_HISTOGRAMS.with(|series| {
            series.borrow_mut().with_or_resolve(
                self.0,
                &[],
                || {
                    crate::metrics::global_metrics()
                        .histogram(self.0)
                        .unwrap_or_else(|| panic!("missing client-go histogram {}", self.0))
                        .clone()
                },
                |h| h.observe(value),
            )
        });
    }

    #[cfg(test)]
    fn get_sample_count(&self) -> u64 {
        self.metric().get_sample_count()
    }
}

struct ClientObserverVec(&'static str);

impl ClientObserverVec {
    fn with_label_values(&self, values: &[&str]) -> crate::metrics::ClientGoObserver {
        RESOLVED_OBSERVERS.with(|series| {
            series.borrow_mut().with_or_resolve(
                self.0,
                values,
                || {
                    let metrics = crate::metrics::global_metrics();
                    if let Some(metric) = metrics.histogram_vec(self.0) {
                        return crate::metrics::ClientGoObserver::Histogram(
                            metric.with_label_values(values),
                        );
                    }
                    if let Some(metric) = metrics.summary_vec(self.0) {
                        return crate::metrics::ClientGoObserver::Summary(
                            metric.with_label_values(values).unwrap_or_else(|error| {
                                panic!("invalid labels for {}: {error}", self.0)
                            }),
                        );
                    }
                    panic!("missing client-go observer vector {}", self.0);
                },
                Clone::clone,
            )
        })
    }

    fn observe_with_label_values(&self, values: &[&str], value: f64) {
        RESOLVED_OBSERVERS.with(|series| {
            series.borrow_mut().with_or_resolve(
                self.0,
                values,
                || {
                    let metrics = crate::metrics::global_metrics();
                    if let Some(metric) = metrics.histogram_vec(self.0) {
                        return crate::metrics::ClientGoObserver::Histogram(
                            metric.with_label_values(values),
                        );
                    }
                    if let Some(metric) = metrics.summary_vec(self.0) {
                        return crate::metrics::ClientGoObserver::Summary(
                            metric.with_label_values(values).unwrap_or_else(|error| {
                                panic!("invalid labels for {}: {error}", self.0)
                            }),
                        );
                    }
                    panic!("missing client-go observer vector {}", self.0);
                },
                |observer| observer.observe(value),
            )
        });
    }
}

static TIKV_TXN_WRITE_CONFLICT_COUNTER: ClientCounter =
    ClientCounter("TiKVTxnWriteConflictCounter");
static TIKV_PANIC_COUNTER: ClientCounterVec = ClientCounterVec("TiKVPanicCounter");
static TIKV_TS_FUTURE_WAIT_DURATION: ClientHistogram = ClientHistogram("TiKVTSFutureWaitDuration");
static TIKV_VALIDATE_READ_TS_FROM_PD_COUNT: ClientCounter =
    ClientCounter("TiKVValidateReadTSFromPDCount");
static TIKV_LOW_RESOLUTION_TSO_UPDATE_INTERVAL_SECONDS: ClientGauge =
    ClientGauge("TiKVLowResolutionTSOUpdateIntervalSecondsGauge");
static TIKV_PIPELINED_FLUSH_LEN_HISTOGRAM: ClientHistogram =
    ClientHistogram("TiKVPipelinedFlushLenHistogram");
static TIKV_PIPELINED_FLUSH_SIZE_HISTOGRAM: ClientHistogram =
    ClientHistogram("TiKVPipelinedFlushSizeHistogram");
static TIKV_PIPELINED_FLUSH_DURATION_HISTOGRAM: ClientHistogram =
    ClientHistogram("TiKVPipelinedFlushDuration");
static TIKV_PIPELINED_FLUSH_THROTTLE_SECONDS_HISTOGRAM: ClientHistogram =
    ClientHistogram("TiKVPipelinedFlushThrottleSecondsHistogram");
static TIKV_TTL_MANAGER_HISTOGRAM: ClientHistogram = ClientHistogram("TiKVTTLManagerHistogram");
static TIKV_TTL_LIFE_TIME_REACH_COUNTER: ClientCounter = ClientCounter("TiKVTTLLifeTimeReachCounter");
static TIKV_TXN_HEART_BEAT_HISTOGRAM: ClientObserverVec = ClientObserverVec("TiKVTxnHeartBeatHistogram");
static TIKV_RPC_ERROR_COUNTER: ClientCounterVec = ClientCounterVec("TiKVRPCErrorCounter");
static TIKV_FORWARD_REQUEST_COUNTER: ClientCounterVec = ClientCounterVec("TiKVForwardRequestCounter");
static TIKV_REPLICA_SELECTOR_FAILURE_COUNTER: ClientCounterVec =
    ClientCounterVec("TiKVReplicaSelectorFailureCounter");
static TIKV_REQUEST_RETRY_TIMES_HISTOGRAM: ClientHistogram =
    ClientHistogram("TiKVRequestRetryTimesHistogram");
static TIKV_STALE_READ_COUNTER: ClientCounterVec = ClientCounterVec("TiKVStaleReadCounter");
static TIKV_ASYNC_SEND_REQ_COUNTER: ClientCounterVec = ClientCounterVec("TiKVAsyncSendReqCounter");
static TIKV_LOAD_REGION_COUNTER: ClientCounterVec = ClientCounterVec("TiKVLoadRegionCounter");
static TIKV_STALE_BUCKET_FROM_PD: ClientCounter = ClientCounter("TiKVStaleBucketFromPDCounter");
static TIKV_STATUS_COUNTER: ClientCounterVec = ClientCounterVec("TiKVStatusCounter");
static TIKV_STATUS_DURATION: ClientObserverVec = ClientObserverVec("TiKVStatusDuration");
static TIKV_TOKEN_WAIT_DURATION: ClientHistogram = ClientHistogram("TiKVTokenWaitDuration");
static TIKV_LOCAL_LATCH_WAIT_TIME_HISTOGRAM: ClientHistogram =
    ClientHistogram("TiKVLocalLatchWaitTimeHistogram");
static TIKV_TXN_COMMIT_BACKOFF_SECONDS: ClientHistogram = ClientHistogram("TiKVTxnCommitBackoffSeconds");
static TIKV_TXN_COMMIT_BACKOFF_COUNT: ClientHistogram = ClientHistogram("TiKVTxnCommitBackoffCount");
static TIKV_TXN_WRITE_KV_COUNT_HISTOGRAM: ClientObserverVec =
    ClientObserverVec("TiKVTxnWriteKVCountHistogram");
static TIKV_TXN_WRITE_SIZE_HISTOGRAM: ClientObserverVec = ClientObserverVec("TiKVTxnWriteSizeHistogram");
static TIKV_PREWRITE_ASSERTION_USAGE_COUNTER: ClientCounterVec =
    ClientCounterVec("TiKVPrewriteAssertionUsageCounter");
static TIKV_SECONDARY_LOCK_CLEANUP_FAILURE_COUNTER: ClientCounterVec =
    ClientCounterVec("TiKVSecondaryLockCleanupFailureCounter");
static TIKV_ONE_PC_TXN_COUNTER: ClientCounterVec = ClientCounterVec("TiKVOnePCTxnCounter");
static TIKV_TXN_FILE_REQUEST_COUNTER: ClientCounterVec = ClientCounterVec("TiKVTxnFileRequestCounter");
static TIKV_TXN_FILE_WRITE_BYTES: ClientCounterVec = ClientCounterVec("TiKVTxnFileWriteBytes");
static TIKV_TXN_FILE_MUTATION_SIZE_HISTOGRAM: ClientObserverVec =
    ClientObserverVec("TiKVTxnFileMutationSizeHistogram");
static TIKV_TXN_FILE_DURATION: ClientObserverVec = ClientObserverVec("TiKVTxnFileDuration");
static TIKV_TXN_CMD_DURATION: ClientObserverVec = ClientObserverVec("TiKVTxnCmdHistogram");
static TIKV_TXN_REGIONS_NUM: ClientObserverVec = ClientObserverVec("TiKVTxnRegionsNumHistogram");
static TIKV_TXN_LAG_COMMIT_TS_WAIT: ClientObserverVec =
    ClientObserverVec("TiKVTxnLagCommitTSWaitHistogram");
static TIKV_TXN_LAG_COMMIT_TS_ATTEMPT: ClientObserverVec =
    ClientObserverVec("TiKVTxnLagCommitTSAttemptHistogram");
static TIKV_RAWKV_CMD_DURATION: ClientObserverVec = ClientObserverVec("TiKVRawkvCmdHistogram");
static TIKV_RAWKV_SIZE: ClientObserverVec = ClientObserverVec("TiKVRawkvSizeHistogram");
static TIKV_ASYNC_BATCH_GET_COUNTER: ClientCounterVec =
    ClientCounterVec("TiKVAsyncBatchGetCounter");
static TIKV_SMALL_READ_DURATION: ClientHistogram = ClientHistogram("TiKVSmallReadDuration");
static TIKV_READ_THROUGHPUT: ClientHistogram = ClientHistogram("TiKVReadThroughput");
static TIKV_BACKOFF_HISTOGRAM: ClientObserverVec = ClientObserverVec("TiKVBackoffHistogram");
static TIKV_RANGE_TASK_STATS: ClientGaugeVec = ClientGaugeVec("TiKVRangeTaskStats");
static TIKV_RANGE_TASK_PUSH_DURATION: ClientObserverVec =
    ClientObserverVec("TiKVRangeTaskPushDuration");
static TIKV_REGION_CACHE_OPERATIONS: ClientCounterVec = ClientCounterVec("TiKVRegionCacheCounter");
static TIKV_LOAD_REGION_CACHE_DURATION: ClientObserverVec =
    ClientObserverVec("TiKVLoadRegionCacheHistogram");
static TIKV_BUCKET_CLAMPED: ClientCounter = ClientCounter("TiKVBucketClampedCounter");
static TIKV_STALE_REGION_FROM_PD: ClientCounter = ClientCounter("TiKVStaleRegionFromPDCounter");
static TIKV_STORE_LIMIT_ERROR_COUNTER: ClientCounterVec =
    ClientCounterVec("TiKVStoreLimitErrorCounter");
static TIKV_REGION_ERROR_COUNTER: ClientCounterVec = ClientCounterVec("TiKVRegionErrorCounter");
static TIKV_PREFER_LEADER_FLOWS: ClientGaugeVec = ClientGaugeVec("TiKVPreferLeaderFlowsGauge");
static TIKV_STORE_LIVENESS: ClientGaugeVec = ClientGaugeVec("TiKVStoreLivenessGauge");
static TIKV_STORE_SLOW_SCORE: ClientGaugeVec = ClientGaugeVec("TiKVStoreSlowScoreGauge");
static TIKV_FEEDBACK_SLOW_SCORE: ClientGaugeVec = ClientGaugeVec("TiKVFeedbackSlowScoreGauge");
static TIKV_HEALTH_FEEDBACK_OPERATIONS: ClientCounterVec =
    ClientCounterVec("TiKVHealthFeedbackOpsCounter");
static TIKV_STALE_READ_REQUESTS: ClientCounterVec = ClientCounterVec("TiKVStaleReadReqCounter");
static TIKV_STALE_READ_BYTES: ClientCounterVec = ClientCounterVec("TiKVStaleReadBytes");
static TIKV_READ_REQUEST_BYTES: ClientObserverVec = ClientObserverVec("TiKVReadRequestBytes");
static TIKV_GRPC_CONNECTION_STATE: ClientGaugeVec = ClientGaugeVec("TiKVGrpcConnectionState");
static TIKV_GRPC_CONNECTION_TRANSIENT_FAILURE_COUNTER: ClientCounterVec =
    ClientCounterVec("TiKVGRPCConnTransientFailureCounter");
static TIKV_SEND_REQUEST_DURATION: ClientObserverVec = ClientObserverVec("TiKVSendReqHistogram");
static TIKV_SEND_REQUEST_BY_SOURCE: ClientObserverVec =
    ClientObserverVec("TiKVSendReqBySourceSummary");
static TIKV_RPC_NET_LATENCY: ClientObserverVec = ClientObserverVec("TiKVRPCNetLatencyHistogram");
static TIKV_LOCK_RESOLVER_ACTIONS: ClientCounterVec = ClientCounterVec("TiKVLockResolverCounter");
static TIKV_LOCK_RESOLVER_ASYNC_RUNNING_TASKS: ClientGaugeVec =
    ClientGaugeVec("TiKVLockResolverAsyncRunningTasks");
static TIKV_TXN_FILE_ERROR_COUNTER: ClientCounterVec = ClientCounterVec("TiKVTxnFileErrorCounter");
static TIKV_BATCH_REQUEST_STAGE_DURATION: ClientObserverVec =
    ClientObserverVec("TiKVBatchRequestStageDuration");
static TIKV_BATCH_STREAM_RECV_LOOP_DURATION: ClientObserverVec =
    ClientObserverVec("TiKVBatchStreamRecvLoopDuration");
static TIKV_BATCH_STREAM_RECV_TAIL_LATENCY: ClientObserverVec =
    ClientObserverVec("TiKVBatchStreamRecvTailLatency");
static TIKV_BATCH_STREAM_TIKV_SEND_TAIL_LATENCY: ClientObserverVec =
    ClientObserverVec("TiKVBatchStreamTiKVSendTailLatency");
static TIKV_BATCH_STREAM_CANCELED_ENTRY_TAIL_LATENCY: ClientObserverVec =
    ClientObserverVec("TiKVBatchStreamCanceledEntryTailLatency");
static TIKV_BATCH_CLIENT_UNAVAILABLE: ClientHistogram =
    ClientHistogram("TiKVBatchClientUnavailable");
static TIKV_BATCH_STREAM_TRACKED_REQUEST_COUNT: ClientCounterVec =
    ClientCounterVec("TiKVBatchStreamTrackedRequestCount");
static TIKV_BATCH_STREAM_RETIRED_REQUEST_COUNT: ClientCounterVec =
    ClientCounterVec("TiKVBatchStreamRetiredRequestCount");
static TIKV_BATCH_STREAM_COMPLETED_RESPONSE_COUNT: ClientCounterVec =
    ClientCounterVec("TiKVBatchStreamCompletedResponseCount");
static TIKV_BATCH_STREAM_OUTDATED_RESPONSE_COUNT: ClientCounterVec =
    ClientCounterVec("TiKVBatchStreamOutdatedResponseCount");
static TIKV_BATCH_CLIENT_WAIT_ESTABLISH: ClientHistogram =
    ClientHistogram("TiKVBatchClientWaitEstablish");
static TIKV_BATCH_CLIENT_RECYCLE: ClientHistogram = ClientHistogram("TiKVBatchClientRecycle");
static TIKV_BATCH_SEND_LOOP_DURATION: ClientObserverVec =
    ClientObserverVec("TiKVBatchSendLoopDuration");
static TIKV_BATCH_SEND_TAIL_LATENCY: ClientObserverVec =
    ClientObserverVec("TiKVBatchSendTailLatency");
static TIKV_BATCH_PENDING_REQUESTS: ClientObserverVec =
    ClientObserverVec("TiKVBatchPendingRequests");
static TIKV_BATCH_REQUESTS: ClientObserverVec = ClientObserverVec("TiKVBatchRequests");
static TIKV_BATCH_HEAD_ARRIVAL_INTERVAL: ClientObserverVec =
    ClientObserverVec("TiKVBatchHeadArrivalInterval");
static TIKV_BATCH_BEST_SIZE: ClientObserverVec = ClientObserverVec("TiKVBatchBestSize");
static TIKV_BATCH_MORE_REQUESTS: ClientObserverVec = ClientObserverVec("TiKVBatchMoreRequests");
static TIKV_BATCH_WAIT_OVERLOAD: ClientCounter = ClientCounter("TiKVBatchWaitOverLoad");
static TIKV_NO_AVAILABLE_BATCH_CONNECTION_COUNTER: ClientCounter =
    ClientCounter("TiKVNoAvailableConnectionCounter");
static TIKV_LOAD_TXN_SAFE_POINT: ClientCounterVec = ClientCounterVec("TiKVLoadTxnSafePointCounter");
static TIKV_SAFE_TS_UPDATE: ClientCounterVec = ClientCounterVec("TiKVSafeTSUpdateCounter");
static TIKV_MIN_SAFE_TS_GAP_SECONDS: ClientGaugeVec = ClientGaugeVec("TiKVMinSafeTSGapSeconds");
static TIKV_UNSAFE_DESTROY_RANGE_FAILURES: ClientCounterVec =
    ClientCounterVec("TiKVUnsafeDestroyRangeFailuresCounterVec");

struct ResolvedTikvCmdMetrics {
    counter: crate::metrics::ShardedCounter,
    duration: crate::metrics::ShardedHistogram,
    failed_duration: crate::metrics::ShardedHistogram,
    failed_counter: prometheus::IntCounter,
}

impl ResolvedTikvCmdMetrics {
    fn new(cmd: &'static str) -> Self {
        Self {
            counter: TIKV_REQUEST_COUNTER_VEC.with_label_values(&[cmd]),
            duration: TIKV_REQUEST_DURATION_HISTOGRAM_VEC.with_label_values(&[cmd]),
            failed_duration: TIKV_FAILED_REQUEST_DURATION_HISTOGRAM_VEC.with_label_values(&[cmd]),
            failed_counter: TIKV_FAILED_REQUEST_COUNTER_VEC.with_label_values(&[cmd]),
        }
    }
}

/// The metrics of the commands statements send, resolved once.
fn hot_tikv_cmd_metrics(command: crate::store::CommandType) -> Option<&'static ResolvedTikvCmdMetrics> {
    use crate::store::CommandType;
    macro_rules! resolved {
        ($($command:ident => $label:literal),+ $(,)?) => {
            match command {
                $(CommandType::$command => {
                    static METRICS: std::sync::LazyLock<ResolvedTikvCmdMetrics> =
                        std::sync::LazyLock::new(|| ResolvedTikvCmdMetrics::new($label));
                    Some(&*METRICS)
                })+
                _ => None,
            }
        };
    }
    resolved! {
        Get => "kv_get",
        BatchGet => "kv_batch_get",
        Scan => "kv_scan",
        Prewrite => "kv_prewrite",
        Commit => "kv_commit",
        PessimisticLock => "kv_pessimistic_lock",
        PessimisticRollback => "kv_pessimistic_rollback",
        BatchRollback => "kv_batch_rollback",
        Cleanup => "kv_cleanup",
        CheckTxnStatus => "kv_check_txn_status",
        ResolveLock => "kv_resolve_lock",
        Coprocessor => "coprocessor",
        CoprocessorStream => "coprocessor_stream",
        TxnHeartBeat => "kv_txn_heart_beat",
        Flush => "kv_flush",
    }
}

pub struct RequestStats {
    #[cfg(test)]
    start: Instant,
    cmd: &'static str,
    resolved: Option<&'static ResolvedTikvCmdMetrics>,
    duration: &'static crate::metrics::ShardedHistogramVec,
    failed_duration: &'static crate::metrics::ShardedHistogramVec,
    failed_counter: &'static IntCounterVec,
}

impl RequestStats {
    #[cfg(test)]
    pub fn new(
        cmd: &'static str,
        duration: &'static crate::metrics::ShardedHistogramVec,
        counter: &'static crate::metrics::ShardedCounterVec,
        failed_duration: &'static crate::metrics::ShardedHistogramVec,
        failed_counter: &'static IntCounterVec,
    ) -> Self {
        Self::new_with_start(
            cmd,
            Instant::now(),
            duration,
            counter,
            failed_duration,
            failed_counter,
        )
    }

    pub fn new_with_start(
        cmd: &'static str,
        // Kept for [`Self::done`], which only tests call.
        #[cfg_attr(not(test), allow(unused_variables))] start: Instant,
        duration: &'static crate::metrics::ShardedHistogramVec,
        counter: &'static crate::metrics::ShardedCounterVec,
        failed_duration: &'static crate::metrics::ShardedHistogramVec,
        failed_counter: &'static IntCounterVec,
    ) -> Self {
        // A command without resolved metrics: few of those are sent.
        counter.with_label_values(&[cmd]).inc();
        RequestStats {
            #[cfg(test)]
            start,
            cmd,
            resolved: None,
            duration,
            failed_duration,
            failed_counter,
        }
    }

    #[cfg(test)]
    pub fn done<R>(&self, r: Result<R>) -> Result<R> {
        self.done_with_elapsed(r, self.start.elapsed())
    }

    pub fn done_with_elapsed<R>(&self, r: Result<R>, elapsed: Duration) -> Result<R> {
        let elapsed = duration_to_sec(elapsed);
        if let Some(resolved) = self.resolved {
            if r.is_ok() {
                resolved.duration.observe(elapsed);
            } else {
                resolved.failed_duration.observe(elapsed);
                resolved.failed_counter.inc();
            }
            return r;
        }
        if r.is_ok() {
            let key = (self.duration as *const crate::metrics::ShardedHistogramVec as usize, self.cmd);
            RESOLVED_STATIC_HISTOGRAMS.with(|cache| {
                cache
                    .borrow_mut()
                    .entry(key)
                    .or_insert_with(|| self.duration.with_label_values(&[self.cmd]))
                    .observe(elapsed);
            });
        } else {
            let dkey = (
                self.failed_duration as *const crate::metrics::ShardedHistogramVec as usize,
                self.cmd,
            );
            RESOLVED_STATIC_HISTOGRAMS.with(|cache| {
                cache
                    .borrow_mut()
                    .entry(dkey)
                    .or_insert_with(|| self.failed_duration.with_label_values(&[self.cmd]))
                    .observe(elapsed);
            });
            let ckey = (
                self.failed_counter as *const IntCounterVec as usize,
                self.cmd,
            );
            RESOLVED_STATIC_INT_COUNTERS.with(|cache| {
                cache
                    .borrow_mut()
                    .entry(ckey)
                    .or_insert_with(|| self.failed_counter.with_label_values(&[self.cmd]))
                    .inc();
            });
        }
        r
    }
}


pub fn tikv_stats_with_start(
    command: Option<crate::store::CommandType>,
    cmd: &'static str,
    start: Instant,
) -> RequestStats {
    if let Some(resolved) = command.and_then(hot_tikv_cmd_metrics) {
        resolved.counter.inc();
        return RequestStats {
            #[cfg(test)]
            start,
            cmd,
            resolved: Some(resolved),
            duration: &TIKV_REQUEST_DURATION_HISTOGRAM_VEC,
            failed_duration: &TIKV_FAILED_REQUEST_DURATION_HISTOGRAM_VEC,
            failed_counter: &TIKV_FAILED_REQUEST_COUNTER_VEC,
        };
    }
    RequestStats::new_with_start(
        cmd,
        start,
        &TIKV_REQUEST_DURATION_HISTOGRAM_VEC,
        &TIKV_REQUEST_COUNTER_VEC,
        &TIKV_FAILED_REQUEST_DURATION_HISTOGRAM_VEC,
        &TIKV_FAILED_REQUEST_COUNTER_VEC,
    )
}

/// Timing of one logical PD metadata command, whose total duration is observed
/// on every exit. A TSO request records its own (`TsFuture::wait`).
pub struct PdRequestStats {
    start: Instant,
    duration: Option<Histogram>,
    failed_duration: Option<Histogram>,
}

impl PdRequestStats {
    pub fn done<R>(&self, result: Result<R>) -> Result<R> {
        if result.is_err() {
            if let Some(observer) = &self.failed_duration {
                observer.observe(self.start.elapsed().as_secs_f64());
            }
        }
        result
    }
}

impl Drop for PdRequestStats {
    fn drop(&mut self) {
        if let Some(observer) = &self.duration {
            observer.observe(self.start.elapsed().as_secs_f64());
        }
    }
}

pub fn pd_stats(cmd: &'static str) -> PdRequestStats {
    let metrics = crate::pd::metrics::global_metrics();
    let (duration, failed_duration) = match cmd {
        "get_region" | "get_region_with_buckets" => (
            Some(metrics.cmd_duration_get_region.clone()),
            Some(metrics.cmd_failed_duration_get_region.clone()),
        ),
        "get_prev_region" | "get_prev_region_with_buckets" => (
            Some(metrics.cmd_duration_get_prev_region.clone()),
            Some(metrics.cmd_failed_duration_get_prev_region.clone()),
        ),
        "get_region_by_id" | "get_region_by_id_with_buckets" => (
            Some(metrics.cmd_duration_get_region_by_id.clone()),
            Some(metrics.cmd_failed_duration_get_region_by_id.clone()),
        ),
        "scan_regions" => (
            Some(metrics.cmd_duration_scan_regions.clone()),
            Some(metrics.cmd_failed_duration_scan_regions.clone()),
        ),
        "batch_scan_regions" => (
            Some(metrics.cmd_duration_batch_scan_regions.clone()),
            Some(metrics.cmd_failed_duration_batch_scan_regions.clone()),
        ),
        "get_store" => (
            Some(metrics.cmd_duration_get_store.clone()),
            Some(metrics.cmd_failed_duration_get_store.clone()),
        ),
        "get_all_stores" => (
            Some(metrics.cmd_duration_get_all_stores.clone()),
            Some(metrics.cmd_failed_duration_get_all_stores.clone()),
        ),
        "split_regions" => (Some(metrics.cmd_duration_split_regions.clone()), None),
        "scatter_regions" => (Some(metrics.cmd_duration_scatter_regions.clone()), None),
        "get_operator" => (Some(metrics.cmd_duration_get_operator.clone()), None),
        "load_keyspace" => (
            Some(metrics.cmd_duration_load_keyspace.clone()),
            Some(metrics.cmd_failed_duration_load_keyspace.clone()),
        ),
        "update_gc_safepoint" => (
            Some(metrics.cmd_duration_update_gc_safe_point.clone()),
            Some(metrics.cmd_failed_duration_update_gc_safe_point.clone()),
        ),
        "get_gc_state" => (
            Some(metrics.cmd_duration_get_gc_state.clone()),
            Some(metrics.cmd_failed_duration_get_gc_state.clone()),
        ),
        "advance_txn_safe_point" => (
            Some(metrics.cmd_duration_advance_txn_safe_point.clone()),
            Some(metrics.cmd_failed_duration_advance_txn_safe_point.clone()),
        ),
        "advance_gc_safe_point" => (
            Some(metrics.cmd_duration_advance_gc_safe_point.clone()),
            Some(metrics.cmd_failed_duration_advance_gc_safe_point.clone()),
        ),
        // Go defines no command-duration collectors for direct GetMinTS or
        // external timestamp operations. Do not create extra label values.
        _ => (None, None),
    };
    PdRequestStats {
        start: Instant::now(),
        duration,
        failed_duration,
    }
}

pub(crate) fn increment_write_conflict() {
    TIKV_TXN_WRITE_CONFLICT_COUNTER.inc();
}

/// Observe one high-level RawKV operation. These labels are owned by
/// client-go's `rawkv` package rather than by the physical RPC dispatcher.
pub(crate) fn observe_rawkv_command(command: &str, duration: Duration) {
    TIKV_RAWKV_CMD_DURATION.observe_with_label_values(&[command], duration_to_sec(duration));
}

/// Observe the key/value sizes recorded by client-go's `PutWithTTL` path.
pub(crate) fn observe_rawkv_size(kind: &str, size: usize) {
    TIKV_RAWKV_SIZE.observe_with_label_values(&[kind], size as f64);
}

/// Preserve the pinned source's unusual checksum shortcut: it is registered
/// against `TiKVRawkvSizeHistogram`, not `TiKVRawkvCmdHistogram`.
pub(crate) fn observe_rawkv_checksum(duration: Duration) {
    TIKV_RAWKV_SIZE.observe_with_label_values(&["raw_checksum"], duration_to_sec(duration));
}

pub(crate) fn increment_batch_receive_loop_panic() {
    TIKV_PANIC_COUNTER
        .with_label_values(&["batch-recv-loop"])
        .inc();
}

pub(crate) fn increment_batch_send_loop_panic() {
    TIKV_PANIC_COUNTER
        .with_label_values(&["batch-send-loop"])
        .inc();
}

pub(crate) fn observe_tso_future_wait(duration: Duration) {
    TIKV_TS_FUTURE_WAIT_DURATION.observe(duration_to_sec(duration));
}

pub(crate) fn increment_validate_read_ts_from_pd() {
    TIKV_VALIDATE_READ_TS_FROM_PD_COUNT.inc();
}

pub(crate) fn set_low_resolution_tso_update_interval(interval: Duration) {
    TIKV_LOW_RESOLUTION_TSO_UPDATE_INTERVAL_SECONDS.set(duration_to_sec(interval));
}

pub(crate) fn increment_load_txn_safe_point(result: &'static str) {
    TIKV_LOAD_TXN_SAFE_POINT.with_label_values(&[result]).inc();
}

pub(crate) fn record_safe_ts_update(result: &'static str, store: &str, safe_ts: u64) {
    TIKV_SAFE_TS_UPDATE
        .with_label_values(&[result, store])
        .inc();
    let safe_time = crate::oracle::get_time_from_ts(safe_ts);
    let gap = match std::time::SystemTime::now().duration_since(safe_time) {
        Ok(duration) => duration_to_sec(duration),
        Err(error) => -duration_to_sec(error.duration()),
    };
    TIKV_MIN_SAFE_TS_GAP_SECONDS
        .with_label_values(&[store])
        .set(gap);
}

pub(crate) fn increment_safe_ts_update_failure(store: &str) {
    TIKV_SAFE_TS_UPDATE
        .with_label_values(&["fail", store])
        .inc();
}

pub(crate) fn increment_unsafe_destroy_range_failure(kind: &'static str) {
    TIKV_UNSAFE_DESTROY_RANGE_FAILURES
        .with_label_values(&[kind])
        .inc();
}

/// client-go `PipelinedMemDB.Flush`'s worker: the generation's entries and
/// size, then how long its flush took, failed or not.
pub(crate) struct PipelinedFlushTimer(Instant);

impl PipelinedFlushTimer {
    pub(crate) fn start(len: usize, size: usize) -> Self {
        TIKV_PIPELINED_FLUSH_LEN_HISTOGRAM.observe(len as f64);
        TIKV_PIPELINED_FLUSH_SIZE_HISTOGRAM.observe(size as f64);
        Self(Instant::now())
    }
}

impl Drop for PipelinedFlushTimer {
    fn drop(&mut self) {
        TIKV_PIPELINED_FLUSH_DURATION_HISTOGRAM.observe(duration_to_sec(self.0.elapsed()));
    }
}

pub(crate) fn observe_pipelined_flush_throttle(sleep: Duration) {
    TIKV_PIPELINED_FLUSH_THROTTLE_SECONDS_HISTOGRAM.observe(duration_to_sec(sleep));
}

/// client-go `keepAlive`'s deferred `TiKVTTLManagerHistogram` observation.
pub(crate) struct TtlManagerTimer(Instant);

impl TtlManagerTimer {
    pub(crate) fn start() -> Self {
        Self(Instant::now())
    }
}

impl Drop for TtlManagerTimer {
    fn drop(&mut self) {
        TIKV_TTL_MANAGER_HISTOGRAM.observe(duration_to_sec(self.0.elapsed()));
    }
}

/// client-go `TiKVRPCErrorCounter`: why a send to a store failed.
pub(crate) fn increment_rpc_error(kind: &str, store_id: Option<u64>) {
    let store_id = store_id.map_or_else(|| "nil".to_owned(), |store_id| store_id.to_string());
    TIKV_RPC_ERROR_COUNTER.with_label_values(&[kind, &store_id]).inc();
}

/// client-go `TiKVForwardRequestCounter`: a request sent through a proxy store.
pub(crate) fn increment_forward_request(proxy_store_id: u64, store_id: u64, command: &str, succeeded: bool) {
    TIKV_FORWARD_REQUEST_COUNTER
        .with_label_values(&[
            &proxy_store_id.to_string(),
            &store_id.to_string(),
            command,
            if succeeded { "ok" } else { "fail" },
        ])
        .inc();
}

static TIKV_NOISY_TENANT_SERVER_BUSY_COUNTER: ClientCounter =
    ClientCounter("TiKVNoisyTenantServerBusyCounter");
static TIKV_NOISY_TENANT_READ_TIMEOUT_COUNTER: ClientCounter =
    ClientCounter("TiKVNoisyTenantReadTimeoutCounter");
static TIKV_NOISY_TENANT_STALE_RETRY_BACKOFF_COUNTER: ClientCounter =
    ClientCounter("TiKVNoisyTenantStaleRetryBackoffCounter");
static TIKV_NOISY_TENANT_LEADER_PINNED_COUNTER: ClientCounter =
    ClientCounter("TiKVNoisyTenantLeaderPinnedCounter");

pub(crate) fn increment_noisy_tenant_server_busy() {
    TIKV_NOISY_TENANT_SERVER_BUSY_COUNTER.inc();
}

pub(crate) fn increment_noisy_tenant_read_timeout() {
    TIKV_NOISY_TENANT_READ_TIMEOUT_COUNTER.inc();
}

pub(crate) fn increment_noisy_tenant_stale_retry_backoff() {
    TIKV_NOISY_TENANT_STALE_RETRY_BACKOFF_COUNTER.inc();
}

pub(crate) fn increment_noisy_tenant_leader_pinned() {
    TIKV_NOISY_TENANT_LEADER_PINNED_COUNTER.inc();
}

pub(crate) fn increment_replica_selector_failure(reason: &'static str) {
    TIKV_REPLICA_SELECTOR_FAILURE_COUNTER.with_label_values(&[reason]).inc();
}

/// client-go `SendReqCtx`'s deferred metrics: how often one region request
/// was sent again, and whether its first send answered a stale read.
#[inline]
pub(crate) fn observe_send_req_ctx(sends: u32, stale_read: bool) {
    if sends > 1 {
        TIKV_REQUEST_RETRY_TIMES_HISTOGRAM.observe(f64::from(sends - 1));
    }
    if stale_read {
        TIKV_STALE_READ_COUNTER
            .with_label_values(&[if sends == 1 { "hit" } else { "miss" }])
            .inc();
    }
}

/// client-go `AsyncSendReqCounterWith*`: the outcome of a `SendReqAsync`'s
/// one asynchronous send.
pub(crate) fn increment_async_send_req(result: &'static str) {
    TIKV_ASYNC_SEND_REQ_COUNTER.with_label_values(&[result]).inc();
}

/// client-go `observeLoadRegion`.
pub(crate) fn increment_load_region(kind: &'static str, reason: &'static str) {
    TIKV_LOAD_REGION_COUNTER.with_label_values(&[kind, reason]).inc();
}

pub(crate) fn increment_stale_bucket_from_pd() {
    TIKV_STALE_BUCKET_FROM_PD.inc();
}

/// client-go `invokeKVStatusAPI`'s deferred metrics.
pub(crate) fn observe_kv_status(store: &str, reachable: bool, duration: Duration) {
    TIKV_STATUS_COUNTER.with_label_values(&[if reachable { "ok" } else { "err" }]).inc();
    TIKV_STATUS_DURATION.observe_with_label_values(&[store], duration_to_sec(duration));
}

/// client-go `batchExecutor.tokenWaitDuration`, in nanoseconds.
pub(crate) fn observe_token_wait(nanoseconds: u64) {
    TIKV_TOKEN_WAIT_DURATION.observe(nanoseconds as f64);
}

pub(crate) fn observe_local_latch_wait(duration: Duration) {
    if !duration.is_zero() {
        TIKV_LOCAL_LATCH_WAIT_TIME_HISTOGRAM.observe(duration_to_sec(duration));
    }
}

/// client-go `KVTxn.Commit`'s deferred backoff metrics.
pub(crate) fn observe_txn_commit_backoff(detail: &crate::util::CommitDetails) {
    TIKV_TXN_COMMIT_BACKOFF_SECONDS.observe(detail.detail.commit_backoff_time_ns as f64 / 1e9);
    TIKV_TXN_COMMIT_BACKOFF_COUNT
        .observe((detail.detail.prewrite_backoff_types.len() + detail.detail.commit_backoff_types.len()) as f64);
}

fn request_scope(internal: bool) -> &'static str {
    if internal {
        "internal"
    } else {
        "general"
    }
}

/// client-go `initKeysAndMutations`' size of the transaction.
pub(crate) fn observe_txn_write(internal: bool, keys: usize, size: u64) {
    let scope = [request_scope(internal)];
    TIKV_TXN_WRITE_KV_COUNT_HISTOGRAM.observe_with_label_values(&scope, keys as f64);
    TIKV_TXN_WRITE_SIZE_HISTOGRAM.observe_with_label_values(&scope, size as f64);
}

/// client-go `PrewriteAssertionUsageCounter*`, one transaction's mutations
/// at a time: those without an assertion, asserted to exist, asserted not to
/// exist, and marked unknown.
pub(crate) fn add_prewrite_assertion_usage(counts: [u64; 4]) {
    for (kind, count) in ["none", "exist", "not-exist", "unknown"].into_iter().zip(counts) {
        if count > 0 {
            TIKV_PREWRITE_ASSERTION_USAGE_COUNTER.with_label_values(&[kind]).inc_by(count as f64);
        }
    }
}

pub(crate) fn increment_secondary_lock_cleanup_failure(action: &'static str) {
    TIKV_SECONDARY_LOCK_CLEANUP_FAILURE_COUNTER.with_label_values(&[action]).inc();
}

pub(crate) fn increment_one_pc_fallback() {
    TIKV_ONE_PC_TXN_COUNTER.with_label_values(&["fallback"]).inc();
}

/// client-go `reportSuccessMetrics` and `reportFailureMetrics` of a
/// file-based transaction: the size it wrote and how long its steps took.
pub(crate) fn record_txn_file(internal: bool, written: Option<(u64, Duration)>) {
    let Some((mutation_bytes, duration)) = written else {
        TIKV_TXN_FILE_REQUEST_COUNTER.with_label_values(&["err"]).inc();
        return;
    };
    let scope = [request_scope(internal)];
    TIKV_TXN_FILE_REQUEST_COUNTER.with_label_values(&["ok"]).inc();
    TIKV_TXN_FILE_WRITE_BYTES.with_label_values(&scope).inc_by(mutation_bytes as f64);
    TIKV_TXN_FILE_MUTATION_SIZE_HISTOGRAM.observe_with_label_values(&scope, mutation_bytes as f64);
    TIKV_TXN_FILE_DURATION.observe_with_label_values(&scope, duration_to_sec(duration));
}

/// The value of a client-go metric now: a counter's count, or a histogram's
/// number of observations and their sum.
#[cfg(test)]
pub(crate) fn metric_now(name: &'static str, labels: &[&str]) -> (f64, f64) {
    let metrics = crate::metrics::global_metrics();
    if metrics.counter(name).is_some() {
        return (ClientCounter(name).metric().get(), 0.0);
    }
    if metrics.counter_vec(name).is_some() {
        return (ClientCounterVec(name).with_label_values(labels).get(), 0.0);
    }
    if metrics.histogram(name).is_some() {
        let metric = ClientHistogram(name).metric();
        return (metric.get_sample_count() as f64, metric.get_sample_sum());
    }
    let metric = ClientObserverVec(name).with_label_values(labels);
    (metric.get_sample_count() as f64, metric.get_sample_sum())
}

pub(crate) fn increment_ttl_lifetime_reach() {
    TIKV_TTL_LIFE_TIME_REACH_COUNTER.inc();
}

pub(crate) fn observe_txn_heart_beat(succeeded: bool, duration: Duration) {
    TIKV_TXN_HEART_BEAT_HISTOGRAM
        .observe_with_label_values(&[if succeeded { "ok" } else { "err" }], duration_to_sec(duration));
}

pub(crate) struct TxnCommandTimer {
    started: Instant,
    command: &'static str,
    scope: &'static str,
}

impl Drop for TxnCommandTimer {
    fn drop(&mut self) {
        TIKV_TXN_CMD_DURATION.observe_with_label_values(
            &[self.command, self.scope],
            duration_to_sec(self.started.elapsed()),
        );
    }
}

pub(crate) fn txn_command_timer(
    command: &'static str,
    internal: bool,
) -> TxnCommandTimer {
    TxnCommandTimer {
        started: Instant::now(),
        command,
        scope: if internal { "internal" } else { "general" },
    }
}


pub(crate) fn observe_snapshot_regions(internal: bool, regions: usize) {
    observe_txn_regions("snapshot", internal, regions);
}

/// client-go `doActionOnGroupMutations`' `action.tiKVTxnRegionsNumHistogram()`
/// for the request's source.
pub(crate) fn observe_two_pc_regions(
    action: &'static str,
    context: Option<&crate::proto::kvrpcpb::Context>,
    regions: usize,
) {
    let internal = context.is_some_and(|context| crate::util::is_internal_request(&context.request_source));
    observe_txn_regions(action, internal, regions);
}

/// [`observe_two_pc_regions`] of a commit or cleanup, which its committer
/// groups.
pub(crate) fn observe_committer_regions(action: &'static str, internal: bool, regions: usize) {
    observe_txn_regions(action, internal, regions);
}

/// The groupings recorded for `action` and the regions they counted.
#[cfg(test)]
pub(crate) fn observed_txn_regions(action: &str) -> (u64, f64) {
    let observer = TIKV_TXN_REGIONS_NUM.with_label_values(&[action, "general"]);
    (observer.get_sample_count(), observer.get_sample_sum())
}

/// The commands recorded for `command`.
#[cfg(test)]
pub(crate) fn observed_txn_commands(command: &str) -> u64 {
    TIKV_TXN_CMD_DURATION.with_label_values(&[command, "general"]).get_sample_count()
}

fn observe_txn_regions(action: &'static str, internal: bool, regions: usize) {
    TIKV_TXN_REGIONS_NUM.observe_with_label_values(
        &[action, if internal { "internal" } else { "general" }],
        regions as f64,
    );
}

/// client-go `metrics.TxnRegionsNumHistogramWithCoprocessor`, whose type label
/// is the batch coprocessor's in client-go too.
pub fn observe_coprocessor_regions(regions: usize) {
    TIKV_TXN_REGIONS_NUM.observe_with_label_values(&["batch_coprocessor", "general"], regions as f64);
}

pub(crate) fn increment_async_batch_get(result: &'static str) {
    TIKV_ASYNC_BATCH_GET_COUNTER
        .with_label_values(&[result])
        .inc();
}

pub(crate) fn increment_txn_file_error(kind: &'static str) {
    TIKV_TXN_FILE_ERROR_COUNTER.with_label_values(&[kind]).inc();
}

#[cfg(test)]
pub(crate) fn async_batch_get_count(result: &'static str) -> u64 {
    TIKV_ASYNC_BATCH_GET_COUNTER
        .with_label_values(&[result])
        .get() as u64
}

pub(crate) fn observe_snapshot_read_sli(read_keys: u64, read_time: f64, read_size: f64) {
    if read_keys == 0 || read_time == 0.0 {
        return;
    }
    if read_keys <= 20 && read_size < 1024.0 * 1024.0 {
        TIKV_SMALL_READ_DURATION.observe(read_time);
    } else {
        TIKV_READ_THROUGHPUT.observe(read_size / read_time);
    }
}

#[cfg(test)]
pub(crate) fn snapshot_read_sli_sample_counts() -> (u64, u64) {
    (
        TIKV_SMALL_READ_DURATION.get_sample_count(),
        TIKV_READ_THROUGHPUT.get_sample_count(),
    )
}

pub(crate) fn observe_retry_backoff(kind: &'static str, duration: Duration) {
    TIKV_BACKOFF_HISTOGRAM.observe_with_label_values(&[kind], duration_to_sec(duration));
}

pub(crate) fn observe_commit_ts_lag(duration: Duration, attempts: u64, succeeded: bool) {
    let result = if succeeded { "ok" } else { "err" };
    TIKV_TXN_LAG_COMMIT_TS_WAIT.observe_with_label_values(&[result], duration_to_sec(duration));
    TIKV_TXN_LAG_COMMIT_TS_ATTEMPT.observe_with_label_values(&[result], attempts as f64);
}

#[cfg(test)]
pub(crate) fn commit_ts_lag_sample_counts() -> [u64; 4] {
    let sample_count = |metric: &ClientObserverVec, result: &str| {
        metric.with_label_values(&[result]).get_sample_count()
    };
    [
        sample_count(&TIKV_TXN_LAG_COMMIT_TS_WAIT, "ok"),
        sample_count(&TIKV_TXN_LAG_COMMIT_TS_ATTEMPT, "ok"),
        sample_count(&TIKV_TXN_LAG_COMMIT_TS_WAIT, "err"),
        sample_count(&TIKV_TXN_LAG_COMMIT_TS_ATTEMPT, "err"),
    ]
}

/// Mirrors client-go's range-task completed/failed region gauges. Completed
/// work is reset when a runner exits; failed work remains cumulative.
pub(crate) fn reset_range_task_completed(task_type: &str) {
    TIKV_RANGE_TASK_STATS
        .with_label_values(&[task_type, "completed-regions"])
        .set(0.0);
}

pub(crate) fn add_range_task_stats(
    task_type: &str,
    completed_regions: usize,
    failed_regions: usize,
) {
    TIKV_RANGE_TASK_STATS
        .with_label_values(&[task_type, "completed-regions"])
        .add(completed_regions as f64);
    TIKV_RANGE_TASK_STATS
        .with_label_values(&[task_type, "failed-regions"])
        .add(failed_regions as f64);
}

/// Records client-go's time spent waiting to enqueue a range subtask for a
/// worker. This is deliberately the channel-send duration, not handler time.
pub(crate) fn observe_range_task_push_duration(task_type: &str, duration: Duration) {
    TIKV_RANGE_TASK_PUSH_DURATION.observe_with_label_values(
        &[task_type],
        duration_to_sec(duration),
    );
}

/// Source `LoadRegionCacheHistogramWhenCacheMiss`, `...WithRegionByID`,
/// `...WithRegions`, `...WithBatchScanRegions` and `...WithGetStore`, each
/// with its paired result counter: one lookup at PD, retried ones included.
pub(crate) fn observe_region_cache_load(load: &str, duration: Duration, succeeded: bool) {
    TIKV_LOAD_REGION_CACHE_DURATION.observe_with_label_values(&[load], duration_to_sec(duration));
    count_region_cache_operation(load, succeeded);
}

/// Source `TiKVRegionCacheCounter`.
pub(crate) fn count_region_cache_operation(operation: &str, succeeded: bool) {
    TIKV_REGION_CACHE_OPERATIONS
        .with_label_values(&[operation, if succeeded { "ok" } else { "err" }])
        .inc();
}

/// The lookups observed as `load`: how many were timed, answered and failed.
#[cfg(test)]
pub(crate) fn region_cache_loads(load: &str) -> (u64, u64, u64) {
    let count = |result| TIKV_REGION_CACHE_OPERATIONS.with_label_values(&[load, result]).get() as u64;
    let timed = TIKV_LOAD_REGION_CACHE_DURATION.with_label_values(&[load]).get_sample_count();
    (timed, count("ok"), count("err"))
}

/// client-go `TiKVBucketClampedCounter`.
pub(crate) fn increment_bucket_clamped() {
    TIKV_BUCKET_CLAMPED.inc();
}

/// Source `TiKVStaleRegionFromPDCounter` for malformed, incomplete, or
/// leaderless PD range-scan results that must be retried.
pub(crate) fn increment_stale_region_from_pd() {
    TIKV_STALE_REGION_FROM_PD.inc();
}

/// Source `TiKVStoreLimitErrorCounter`. The address identifies the logical
/// TiKV store selected for the region request, even when transport forwards
/// through another store.
pub(crate) fn increment_store_limit_error(address: &str, store_id: u64) {
    let store_id = store_id.to_string();
    TIKV_STORE_LIMIT_ERROR_COUNTER
        .with_label_values(&[address, &store_id])
        .inc();
}

/// Source `TiKVRegionErrorCounter`, emitted before request-sender retry
/// classification for every region-error response.
pub(crate) fn increment_region_error(error_type: &str, store_id: Option<u64>) {
    let store_id = store_id.map_or_else(|| "nil".to_owned(), |store_id| store_id.to_string());
    TIKV_REGION_ERROR_COUNTER
        .with_label_values(&[error_type, &store_id])
        .inc();
}

#[cfg(test)]
pub(crate) fn region_error_count(error_type: &str, store_id: Option<u64>) -> u64 {
    let store_id = store_id.map_or_else(|| "nil".to_owned(), |store_id| store_id.to_string());
    TIKV_REGION_ERROR_COUNTER
        .with_label_values(&[error_type, &store_id])
        .get() as u64
}

pub(crate) fn set_prefer_leader_flows(destination: &str, store_id: u64, flows: u64) {
    let store_id = store_id.to_string();
    TIKV_PREFER_LEADER_FLOWS
        .with_label_values(&[destination, &store_id])
        .set(flows as f64);
}

pub(crate) fn set_store_liveness(store_id: u64, liveness: u8) {
    let store_id = store_id.to_string();
    TIKV_STORE_LIVENESS
        .with_label_values(&[&store_id])
        .set(f64::from(liveness));
}

pub(crate) fn set_store_slow_scores(store_id: u64, client_side: i64, tikv_side: i64) {
    let store_id = store_id.to_string();
    TIKV_STORE_SLOW_SCORE
        .with_label_values(&[&store_id])
        .set(client_side as f64);
    TIKV_FEEDBACK_SLOW_SCORE
        .with_label_values(&[&store_id])
        .set(tikv_side as f64);
}

pub(crate) fn increment_health_feedback_operation(store_id: u64, operation: &str) {
    let store_id = store_id.to_string();
    TIKV_HEALTH_FEEDBACK_OPERATIONS
        .with_label_values(&[&store_id, operation])
        .inc();
}

pub(crate) fn remove_store_metrics(store_id: u64) {
    let store_id = store_id.to_string();
    for collector in crate::metrics::global_metrics().store_metric_vec_list() {
        collector.delete_partial_match(&[(crate::metrics::labels::STORE, &store_id)]);
    }
}

/// Finds one store represented by the source liveness collector but absent
/// from PD's current non-tombstone store set. Looking at metric labels rather
/// than cache entries also catches labels retained by a replaced cache.
pub(crate) fn find_next_stale_store_id(valid_store_ids: &HashSet<u64>) -> Option<u64> {
    let collector = crate::metrics::global_metrics()
        .metric_vec("TiKVStoreLivenessGauge")
        .expect("store liveness must be an initialized metric vector");
    let store_id = crate::metrics::find_next_stale_store_id(&collector, valid_store_ids);
    (store_id != 0).then_some(store_id)
}

#[cfg(test)]
pub(crate) fn prefer_leader_flows(destination: &str, store_id: u64) -> f64 {
    let store_id = store_id.to_string();
    TIKV_PREFER_LEADER_FLOWS
        .with_label_values(&[destination, &store_id])
        .get()
}

pub(crate) fn observe_stale_read_request(size: u64, cross_zone: bool) {
    let zone = if cross_zone { "cross-zone" } else { "local" };
    TIKV_STALE_READ_BYTES
        .with_label_values(&[zone, "out"])
        .inc_by(size as f64);
    TIKV_STALE_READ_REQUESTS.with_label_values(&[zone]).inc();
}

pub(crate) fn observe_stale_read_response(size: u64, cross_zone: bool) {
    let zone = if cross_zone { "cross-zone" } else { "local" };
    TIKV_STALE_READ_BYTES
        .with_label_values(&[zone, "in"])
        .inc_by(size as f64);
}

pub(crate) fn observe_read_request_bytes(
    size: u64,
    follower: bool,
    access_location: crate::kv::AccessLocationType,
) {
    let location = match access_location {
        crate::kv::AccessLocationType::LocalZone => "local",
        crate::kv::AccessLocationType::CrossZone => "cross-zone",
        crate::kv::AccessLocationType::Unknown | crate::kv::AccessLocationType::Other(_) => return,
    };
    TIKV_READ_REQUEST_BYTES.observe_with_label_values(
        &[if follower { "follower" } else { "leader" }, location],
        size as f64,
    );
}

#[cfg(test)]
pub(crate) fn stale_read_request_count(zone: &str) -> u64 {
    TIKV_STALE_READ_REQUESTS.with_label_values(&[zone]).get() as u64
}

#[cfg(test)]
pub(crate) fn stale_read_bytes(zone: &str, direction: &str) -> u64 {
    TIKV_STALE_READ_BYTES
        .with_label_values(&[zone, direction])
        .get() as u64
}

#[cfg(test)]
pub(crate) fn read_request_bytes_samples(replica: &str, location: &str) -> (u64, f64) {
    let metric = TIKV_READ_REQUEST_BYTES.with_label_values(&[replica, location]);
    (metric.get_sample_count(), metric.get_sample_sum())
}

/// Source `TiKVGRPCConnTransientFailureCounter`, observed immediately before
/// sending on a selected non-batch connection already known to be transient.
pub(crate) fn increment_grpc_connection_transient_failure(address: &str, store_id: u64) {
    let store_id = store_id.to_string();
    TIKV_GRPC_CONNECTION_TRANSIENT_FAILURE_COUNTER
        .with_label_values(&[address, &store_id])
        .inc();
}

#[cfg(test)]
pub(crate) fn grpc_connection_transient_failures(address: &str, store_id: u64) -> u64 {
    let store_id = store_id.to_string();
    TIKV_GRPC_CONNECTION_TRANSIENT_FAILURE_COUNTER
        .with_label_values(&[address, &store_id])
        .get() as u64
}

/// Event-driven native mapping of client-go's one-second grpc-go connection
/// state sampler. Tonic does not expose `ClientConn.GetState`, while all
/// externally observable transitions pass through the Rust pool owner.
pub(crate) fn set_grpc_connection_state(connection_id: &str, store_ip: &str, state: &str) {
    for candidate in [
        "IDLE",
        "CONNECTING",
        "READY",
        "TRANSIENT_FAILURE",
        "SHUTDOWN",
    ] {
        TIKV_GRPC_CONNECTION_STATE
            .with_label_values(&[connection_id, store_ip, candidate])
            .set(if candidate == state { 1.0 } else { 0.0 });
    }
}

/// Removes a connection from client-go's monitor by clearing every retained
/// state label. Prometheus vectors retain the series, matching the source's
/// explicit zeroing in `connMonitor.RemoveConn`.
pub(crate) fn clear_grpc_connection_state(connection_id: &str, store_ip: &str) {
    for state in [
        "IDLE",
        "CONNECTING",
        "READY",
        "TRANSIENT_FAILURE",
        "SHUTDOWN",
    ] {
        TIKV_GRPC_CONNECTION_STATE
            .with_label_values(&[connection_id, store_ip, state])
            .set(0.0);
    }
}

#[cfg(test)]
pub(crate) fn grpc_connection_state(connection_id: &str, store_ip: &str, state: &str) -> f64 {
    TIKV_GRPC_CONNECTION_STATE
        .with_label_values(&[connection_id, store_ip, state])
        .get()
}

/// client-go `rpcMetrics`: one store's send-request observers of a curried
/// vector (by store, and for the summary also by source). The common
/// non-stale, external Get, Cop and BatchGet observers are resolved up front
/// (`deriveRPCMetrics`); every other request shape is resolved once, on first
/// use, into a copy-on-write map (client-go `latOther`).
struct RpcMetrics {
    vec: &'static ClientObserverVec,
    store: String,
    /// The summary's `source` label, absent for the histogram.
    source: Option<String>,
    get: crate::metrics::ClientGoObserver,
    cop: crate::metrics::ClientGoObserver,
    batch_get: crate::metrics::ClientGoObserver,
    prewrite: crate::metrics::ClientGoObserver,
    commit: crate::metrics::ClientGoObserver,
    pessimistic_lock: crate::metrics::ClientGoObserver,
    other: arc_swap::ArcSwap<
        crate::util::fx_hash::FxHashMap<(&'static str, bool, bool), crate::metrics::ClientGoObserver>,
    >,
}

impl RpcMetrics {
    fn new(vec: &'static ClientObserverVec, store: String, source: Option<String>) -> Self {
        let common = |command: crate::store::CommandType| {
            Self::resolve(vec, &store, source.as_deref(), command.name(), false, false)
        };
        Self {
            get: common(crate::store::CommandType::Get),
            cop: common(crate::store::CommandType::Coprocessor),
            batch_get: common(crate::store::CommandType::BatchGet),
            prewrite: common(crate::store::CommandType::Prewrite),
            commit: common(crate::store::CommandType::Commit),
            pessimistic_lock: common(crate::store::CommandType::PessimisticLock),
            other: arc_swap::ArcSwap::from_pointee(crate::util::fx_hash::FxHashMap::default()),
            vec,
            store,
            source,
        }
    }

    fn resolve(
        vec: &ClientObserverVec,
        store: &str,
        source: Option<&str>,
        command: &str,
        stale: bool,
        internal: bool,
    ) -> crate::metrics::ClientGoObserver {
        let stale = if stale { "true" } else { "false" };
        let scope = if internal { "true" } else { "false" };
        match source {
            Some(source) => vec.with_label_values(&[command, store, stale, scope, source]),
            None => vec.with_label_values(&[command, store, stale, scope]),
        }
    }

    /// client-go `rpcMetrics.get(cmd, stale, internal).Observe(seconds)`.
    fn observe(
        &self,
        command: Option<crate::store::CommandType>,
        stale: bool,
        internal: bool,
        seconds: f64,
    ) {
        if !stale && !internal {
            let common = match command {
                Some(crate::store::CommandType::Get) => Some(&self.get),
                Some(crate::store::CommandType::Coprocessor) => Some(&self.cop),
                Some(crate::store::CommandType::BatchGet) => Some(&self.batch_get),
                Some(crate::store::CommandType::Prewrite) => Some(&self.prewrite),
                Some(crate::store::CommandType::Commit) => Some(&self.commit),
                Some(crate::store::CommandType::PessimisticLock) => Some(&self.pessimistic_lock),
                _ => None,
            };
            if let Some(observer) = common {
                observer.observe(seconds);
                return;
            }
        }
        let key = (
            command.map_or("Unknown", crate::store::CommandType::name),
            stale,
            internal,
        );
        if let Some(observer) = self.other.load().get(&key) {
            observer.observe(seconds);
            return;
        }
        let observer = Self::resolve(
            self.vec,
            &self.store,
            self.source.as_deref(),
            key.0,
            stale,
            internal,
        );
        observer.observe(seconds);
        self.other.rcu(|other| {
            let mut other = std::collections::HashMap::clone(other);
            other.insert(key, observer.clone());
            other
        });
    }
}

/// client-go `storeMetrics`' send-request observers: one store's request
/// histogram, source-dimensional summary and client-minus-server network
/// latency, resolved once for the store instead of on every request. The
/// source summary has no configured quantiles; the shared registry preserves
/// its summary count/sum exposition without adding histogram buckets.
pub(crate) struct StoreRpcMetrics {
    store_id: u64,
    /// client-go `rpcLatHist`.
    send_request: RpcMetrics,
    /// client-go `rpcSrcLatSum`, by request source.
    by_source: arc_swap::ArcSwap<crate::util::fx_hash::FxHashMap<String, Arc<RpcMetrics>>>,
    /// Fast caches for the two hottest request sources to avoid ArcSwap+HashMap lookup.
    source_empty: std::sync::OnceLock<Arc<RpcMetrics>>,
    source_external_oltp: std::sync::OnceLock<Arc<RpcMetrics>>,
    /// client-go `rpcNetLatExternal` and `rpcNetLatInternal`.
    net_latency_external: crate::metrics::ClientGoObserver,
    net_latency_internal: crate::metrics::ClientGoObserver,
}

impl StoreRpcMetrics {
    pub(crate) fn new(store_id: u64) -> Self {
        let store = store_id.to_string();
        Self {
            store_id,
            send_request: RpcMetrics::new(&TIKV_SEND_REQUEST_DURATION, store.clone(), None),
            by_source: arc_swap::ArcSwap::from_pointee(crate::util::fx_hash::FxHashMap::default()),
            source_empty: std::sync::OnceLock::new(),
            source_external_oltp: std::sync::OnceLock::new(),
            net_latency_external: TIKV_RPC_NET_LATENCY.with_label_values(&[&store, "false"]),
            net_latency_internal: TIKV_RPC_NET_LATENCY.with_label_values(&[&store, "true"]),
        }
    }

    /// The store whose observers these are.
    pub(crate) fn store_id(&self) -> u64 {
        self.store_id
    }

    /// client-go `storeMetrics.updateRPCMetrics`: records one request to this
    /// store, which took `latency` and answered `response` (absent when it
    /// failed).
    pub(crate) fn observe(
        &self,
        request: &dyn crate::store::Request,
        response: Option<&dyn std::any::Any>,
        latency: Duration,
    ) {
        let context = request.tikv_context();
        let stale = context.is_some_and(|context| context.stale_read);
        let source = context.map_or("", |context| context.request_source.as_str());
        let internal = source.starts_with("internal");
        let command = request.command();
        let seconds = duration_to_sec(latency);

        self.send_request.observe(command, stale, internal, seconds);
        if source.is_empty() {
            let m = self
                .source_empty
                .get_or_init(|| self.source_metrics(""));
            m.observe(command, stale, internal, seconds);
        } else if source == "external_oltp" {
            let m = self
                .source_external_oltp
                .get_or_init(|| self.source_metrics("external_oltp"));
            m.observe(command, stale, internal, seconds);
        } else if let Some(m) = self.by_source.load().get(source) {
            // client-go `rpcSrcLatSum.Load(source)`: a lookup, not a
            // reference taken on the shared entry.
            m.observe(command, stale, internal, seconds);
        } else {
            self.source_metrics(source)
                .observe(command, stale, internal, seconds);
        }

        let Some(details) = response.and_then(crate::store::exec_details_v2) else {
            return;
        };
        let total_rpc_wall_time_ns = details
            .time_detail_v2
            .as_ref()
            .map(|time| time.total_rpc_wall_time_ns)
            .or_else(|| {
                details
                    .time_detail
                    .as_ref()
                    .map(|time| time.total_rpc_wall_time_ns)
            })
            .unwrap_or_default();
        if total_rpc_wall_time_ns > 0 {
            let net_latency = if internal {
                &self.net_latency_internal
            } else {
                &self.net_latency_external
            };
            net_latency.observe(seconds - total_rpc_wall_time_ns as f64 / 1_000_000_000.0);
        }
    }

    fn source_metrics(&self, source: &str) -> Arc<RpcMetrics> {
        if let Some(metrics) = self.by_source.load().get(source) {
            return Arc::clone(metrics);
        }
        let metrics = Arc::new(RpcMetrics::new(
            &TIKV_SEND_REQUEST_BY_SOURCE,
            self.store_id.to_string(),
            Some(source.to_owned()),
        ));
        self.by_source.rcu(|by_source| {
            let mut by_source = crate::util::fx_hash::FxHashMap::clone(by_source);
            by_source
                .entry(source.to_owned())
                .or_insert_with(|| Arc::clone(&metrics));
            by_source
        });
        metrics
    }
}

#[cfg(test)]
pub(crate) fn tikv_store_rpc_samples(
    command: &str,
    store: &str,
    stale: &str,
    scope: &str,
    source: &str,
) -> (u64, u64, u64, f64) {
    (
        TIKV_SEND_REQUEST_DURATION
            .with_label_values(&[command, store, stale, scope])
            .get_sample_count(),
        TIKV_SEND_REQUEST_BY_SOURCE
            .with_label_values(&[command, store, stale, scope, source])
            .get_sample_count(),
        TIKV_RPC_NET_LATENCY
            .with_label_values(&[store, scope])
            .get_sample_count(),
        TIKV_RPC_NET_LATENCY
            .with_label_values(&[store, scope])
            .get_sample_sum(),
    )
}

/// Source `TiKVLockResolverCounter`. The caller supplies the source shortcut
/// label (for example `read_async_resolve_fallback`).
pub(crate) fn increment_lock_resolver_action(action: &'static str) {
    TIKV_LOCK_RESOLVER_ACTIONS
        .with_label_values(&[action])
        .inc();
}

/// Source `TiKVLockResolverAsyncRunningTasks`. Detached resolver tasks keep
/// this gauge balanced on both normal completion and cancellation-safe drop.
pub(crate) fn add_lock_resolver_async_running_tasks(kind: &'static str, delta: i64) {
    TIKV_LOCK_RESOLVER_ASYNC_RUNNING_TASKS
        .with_label_values(&[kind])
        .add(delta as f64);
}

#[cfg(test)]
pub(crate) fn lock_resolver_action_count(action: &'static str) -> u64 {
    TIKV_LOCK_RESOLVER_ACTIONS
        .with_label_values(&[action])
        .get() as u64
}

#[cfg(test)]
pub(crate) fn lock_resolver_async_running_tasks(kind: &'static str) -> f64 {
    TIKV_LOCK_RESOLVER_ASYNC_RUNNING_TASKS
        .with_label_values(&[kind])
        .get()
}

#[cfg(test)]
pub(crate) fn store_limit_error_count(address: &str, store_id: u64) -> u64 {
    let store_id = store_id.to_string();
    TIKV_STORE_LIMIT_ERROR_COUNTER
        .with_label_values(&[address, &store_id])
        .get() as u64
}

#[cfg(test)]
pub(crate) fn range_task_stat(task_type: &str, result: &str) -> f64 {
    TIKV_RANGE_TASK_STATS
        .with_label_values(&[task_type, result])
        .get()
}

#[cfg(test)]
pub(crate) fn range_task_push_duration_samples(task_type: &str) -> u64 {
    TIKV_RANGE_TASK_PUSH_DURATION
        .with_label_values(&[task_type])
        .get_sample_count()
}

/// The BatchCommands request-stage observer of one store, stage and outcome.
/// Store is carried from the request context rather than fixed on a
/// connection because a pooled target may serve a replacement store ID;
/// callers resolve it once per store (client-go `newStoreMetrics`).
pub(crate) fn batch_request_stage_observer(
    store: &str,
    stage: &'static str,
    outcome: &'static str,
) -> crate::metrics::ClientGoObserver {
    TIKV_BATCH_REQUEST_STAGE_DURATION.with_label_values(&[store, stage, outcome])
}

/// client-go `batchCommandsClientMetrics`: the receive-loop timings, tail
/// latencies and request counters of one BatchCommands stream, resolved once
/// for the stream's labels instead of on every event.
pub(crate) struct BatchStreamMetrics {
    recv_loop_recv: crate::metrics::ClientGoObserver,
    recv_loop_process: crate::metrics::ClientGoObserver,
    recv_tail: crate::metrics::ClientGoObserver,
    tikv_send_tail: crate::metrics::ClientGoObserver,
    canceled_entry_tail: crate::metrics::ClientGoObserver,
    tracked_requests: Counter,
    retired_requests: Counter,
    completed_responses: Counter,
    outdated_responses: Counter,
}

impl BatchStreamMetrics {
    pub(crate) fn new(target: &str, connection_index: usize, forwarded: bool) -> Self {
        let connection_index = connection_index.to_string();
        let labels = [target, &connection_index, if forwarded { "1" } else { "0" }];
        let recv_loop = |step| {
            TIKV_BATCH_STREAM_RECV_LOOP_DURATION
                .with_label_values(&[labels[0], labels[1], labels[2], step])
        };
        Self {
            recv_loop_recv: recv_loop("recv"),
            recv_loop_process: recv_loop("process"),
            recv_tail: TIKV_BATCH_STREAM_RECV_TAIL_LATENCY.with_label_values(&labels),
            tikv_send_tail: TIKV_BATCH_STREAM_TIKV_SEND_TAIL_LATENCY.with_label_values(&labels),
            canceled_entry_tail: TIKV_BATCH_STREAM_CANCELED_ENTRY_TAIL_LATENCY
                .with_label_values(&labels),
            tracked_requests: TIKV_BATCH_STREAM_TRACKED_REQUEST_COUNT.with_label_values(&labels),
            retired_requests: TIKV_BATCH_STREAM_RETIRED_REQUEST_COUNT.with_label_values(&labels),
            completed_responses: TIKV_BATCH_STREAM_COMPLETED_RESPONSE_COUNT
                .with_label_values(&labels),
            outdated_responses: TIKV_BATCH_STREAM_OUTDATED_RESPONSE_COUNT
                .with_label_values(&labels),
        }
    }

    /// Records the receive loop's wait for the next response.
    pub(crate) fn observe_recv_loop_recv(&self, duration: Duration) {
        self.recv_loop_recv.observe(duration_to_sec(duration));
    }

    /// Records the receive loop's handling of one response.
    pub(crate) fn observe_recv_loop_process(&self, duration: Duration) {
        self.recv_loop_process.observe(duration_to_sec(duration));
    }

    /// Records one source receive-loop tail latency class.
    pub(crate) fn observe_tail(&self, kind: BatchStreamTailKind, duration: Duration) {
        let observer = match kind {
            BatchStreamTailKind::Receive => &self.recv_tail,
            BatchStreamTailKind::TikvSend => &self.tikv_send_tail,
            BatchStreamTailKind::CancelledEntry => &self.canceled_entry_tail,
        };
        observer.observe(duration_to_sec(duration));
    }

    pub(crate) fn increment(&self, counter: BatchStreamRequestCounter, count: usize) {
        let counter = match counter {
            BatchStreamRequestCounter::Tracked => &self.tracked_requests,
            BatchStreamRequestCounter::Retired => &self.retired_requests,
            BatchStreamRequestCounter::Completed => &self.completed_responses,
            BatchStreamRequestCounter::Outdated => &self.outdated_responses,
        };
        counter.inc_by(count as f64);
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum BatchStreamTailKind {
    Receive,
    TikvSend,
    CancelledEntry,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum BatchStreamRequestCounter {
    Tracked,
    Retired,
    Completed,
    Outdated,
}

pub(crate) fn observe_batch_client_unavailable(duration: Duration) {
    TIKV_BATCH_CLIENT_UNAVAILABLE.observe(duration_to_sec(duration));
}

pub(crate) fn observe_batch_client_wait_establish(duration: Duration) {
    TIKV_BATCH_CLIENT_WAIT_ESTABLISH.observe(duration_to_sec(duration));
}

pub(crate) fn observe_batch_client_recycle(duration: Duration) {
    TIKV_BATCH_CLIENT_RECYCLE.observe(duration_to_sec(duration));
}

/// client-go `batchConn.initMetrics`: the send-loop observers of one batch
/// connection target, resolved once for the target instead of on every
/// batch.
pub(crate) struct BatchConnMetrics {
    target: String,
    pending_requests: crate::metrics::ClientGoObserver,
    batch_size: crate::metrics::ClientGoObserver,
    send_loop_wait_head: crate::metrics::ClientGoObserver,
    send_loop_wait_more: crate::metrics::ClientGoObserver,
    send_loop_send: crate::metrics::ClientGoObserver,
    send_tail: crate::metrics::ClientGoObserver,
    head_arrival_interval: crate::metrics::ClientGoObserver,
    more_requests: crate::metrics::ClientGoObserver,
    best_batch_size: crate::metrics::ClientGoObserver,
}

impl BatchConnMetrics {
    pub(crate) fn new(target: String) -> Self {
        let labels = [target.as_str()];
        let send_loop = |step| TIKV_BATCH_SEND_LOOP_DURATION.with_label_values(&[labels[0], step]);
        Self {
            pending_requests: TIKV_BATCH_PENDING_REQUESTS.with_label_values(&labels),
            batch_size: TIKV_BATCH_REQUESTS.with_label_values(&labels),
            send_loop_wait_head: send_loop("wait-head"),
            send_loop_wait_more: send_loop("wait-more"),
            send_loop_send: send_loop("send"),
            send_tail: TIKV_BATCH_SEND_TAIL_LATENCY.with_label_values(&labels),
            head_arrival_interval: TIKV_BATCH_HEAD_ARRIVAL_INTERVAL.with_label_values(&labels),
            more_requests: TIKV_BATCH_MORE_REQUESTS.with_label_values(&labels),
            best_batch_size: TIKV_BATCH_BEST_SIZE.with_label_values(&labels),
            target,
        }
    }

    /// The target whose observers these are.
    pub(crate) fn target(&self) -> &str {
        &self.target
    }

    pub(crate) fn observe_pending_requests(&self, count: usize) {
        self.pending_requests.observe(count as f64);
    }

    pub(crate) fn observe_batch_size(&self, count: usize) {
        self.batch_size.observe(count as f64);
    }

    pub(crate) fn observe_send_loop_wait_head(&self, duration: Duration) {
        self.send_loop_wait_head.observe(duration_to_sec(duration));
    }

    pub(crate) fn observe_send_loop_wait_more(&self, duration: Duration) {
        self.send_loop_wait_more.observe(duration_to_sec(duration));
    }

    pub(crate) fn observe_send_loop_send(&self, duration: Duration) {
        self.send_loop_send.observe(duration_to_sec(duration));
    }

    pub(crate) fn observe_send_tail(&self, duration: Duration) {
        self.send_tail.observe(duration_to_sec(duration));
    }

    pub(crate) fn observe_head_arrival_interval(&self, interval: Duration) {
        self.head_arrival_interval
            .observe(duration_to_sec(interval));
    }

    pub(crate) fn observe_more_requests(&self, count: usize) {
        self.more_requests.observe(count as f64);
    }

    pub(crate) fn observe_best_batch_size(&self, size: f64) {
        self.best_batch_size.observe(size);
    }
}

pub(crate) fn increment_batch_wait_overload() {
    TIKV_BATCH_WAIT_OVERLOAD.inc();
}

pub(crate) fn increment_no_available_batch_connection() {
    TIKV_NO_AVAILABLE_BATCH_CONNECTION_COUNTER.inc();
}

#[cfg(test)]
pub(crate) fn write_conflict_count() -> u64 {
    TIKV_TXN_WRITE_CONFLICT_COUNTER.get() as u64
}

#[cfg(test)]
pub(crate) fn batch_stream_metric_sample_counts(
    target: &str,
    connection_index: usize,
    forwarded: bool,
) -> (u64, u64, u64) {
    let connection_index = connection_index.to_string();
    let labels = [target, &connection_index, if forwarded { "1" } else { "0" }];
    (
        TIKV_BATCH_STREAM_RECV_LOOP_DURATION
            .with_label_values(&[labels[0], labels[1], labels[2], "recv"])
            .get_sample_count(),
        TIKV_BATCH_STREAM_RECV_TAIL_LATENCY
            .with_label_values(&labels)
            .get_sample_count(),
        TIKV_BATCH_STREAM_TIKV_SEND_TAIL_LATENCY
            .with_label_values(&labels)
            .get_sample_count(),
    )
}

#[cfg(test)]
pub(crate) fn batch_stream_request_counter_values(
    target: &str,
    connection_index: usize,
    forwarded: bool,
) -> (u64, u64, u64, u64) {
    let connection_index = connection_index.to_string();
    let labels = [target, &connection_index, if forwarded { "1" } else { "0" }];
    (
        TIKV_BATCH_STREAM_TRACKED_REQUEST_COUNT
            .with_label_values(&labels)
            .get() as u64,
        TIKV_BATCH_STREAM_RETIRED_REQUEST_COUNT
            .with_label_values(&labels)
            .get() as u64,
        TIKV_BATCH_STREAM_COMPLETED_RESPONSE_COUNT
            .with_label_values(&labels)
            .get() as u64,
        TIKV_BATCH_STREAM_OUTDATED_RESPONSE_COUNT
            .with_label_values(&labels)
            .get() as u64,
    )
}

#[cfg(test)]
pub(crate) fn batch_stream_cancelled_entry_tail_samples(
    target: &str,
    connection_index: usize,
    forwarded: bool,
) -> u64 {
    let connection_index = connection_index.to_string();
    TIKV_BATCH_STREAM_CANCELED_ENTRY_TAIL_LATENCY
        .with_label_values(&[target, &connection_index, if forwarded { "1" } else { "0" }])
        .get_sample_count()
}

/// Default PD metrics adapter for the shared source batch controller.
pub(crate) fn pd_tso_best_batch_size_observer() -> Histogram {
    crate::pd::metrics::global_metrics()
        .tso_best_batch_size
        .clone()
}

#[allow(dead_code)]
pub fn observe_tso_batch(batch_size: usize) {
    crate::pd::metrics::global_metrics()
        .tso_batch_size
        .observe(batch_size as f64);
}

/// A `type`-labelled histogram vector in the default registry, as
/// `register_histogram_vec!` with the default buckets, sharded per thread.
fn register_sharded_histogram_vec(name: &str, help: &str) -> crate::metrics::ShardedHistogramVec {
    let vec = crate::metrics::ShardedHistogramVec::new(prometheus::HistogramOpts::new(name, help), &["type"])
        .expect("a valid histogram");
    prometheus::register(Box::new(vec.clone())).expect("registered once");
    vec
}

lazy_static::lazy_static! {
    // Sharded per thread: every request observes these, from every worker.
    static ref TIKV_REQUEST_DURATION_HISTOGRAM_VEC: crate::metrics::ShardedHistogramVec = register_sharded_histogram_vec(
        "tikv_request_duration_seconds",
        "Bucketed histogram of TiKV requests duration",
    );
    static ref TIKV_REQUEST_COUNTER_VEC: crate::metrics::ShardedCounterVec = {
        let vec = crate::metrics::ShardedCounterVec::new(
            prometheus::Opts::new("tikv_request_total", "Total number of requests sent to TiKV"),
            &["type"],
        )
        .expect("a valid counter");
        prometheus::register(Box::new(vec.clone())).expect("registered once");
        vec
    };
    static ref TIKV_FAILED_REQUEST_DURATION_HISTOGRAM_VEC: crate::metrics::ShardedHistogramVec = register_sharded_histogram_vec(
        "tikv_failed_request_duration_seconds",
        "Bucketed histogram of failed TiKV requests duration",
    );
    static ref TIKV_FAILED_REQUEST_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_failed_request_total",
        "Total number of failed requests sent to TiKV",
        &["type"]
    )
    .unwrap();

}

/// Convert Duration to seconds.
fn duration_to_sec(d: Duration) -> f64 {
    let nanos = f64::from(d.subsec_nanos());
    // In most cases, we can't have so large Duration, so here just panic if overflow now.
    d.as_secs() as f64 + (nanos / 1_000_000_000.0)
}

#[cfg(test)]
mod tests {
    /// The per-request duration histograms are exported from the default
    /// registry with their `type` label, sharded or not: a request's
    /// observation shows in the gathered family.
    #[test]
    fn request_durations_are_gathered_by_type() {
        let stats = super::tikv_stats_with_start(Some(crate::store::CommandType::Get), "kv_get", Instant::now());
        let _ = stats.done_with_elapsed(Ok::<(), crate::Error>(()), std::time::Duration::from_millis(3));
        let stats = super::tikv_stats_with_start(None, "kv_unusual_command", Instant::now());
        let _ = stats.done_with_elapsed(Err::<(), _>(crate::Error::StringError("x".into())), std::time::Duration::from_millis(5));
        let families = prometheus::gather();
        let count = |family: &str, kind: &str| {
            families
                .iter()
                .filter(|f| f.name() == family)
                .flat_map(|f| f.get_metric().iter())
                .filter(|m| m.get_label().iter().any(|l| l.name() == "type" && l.value() == kind))
                .map(|m| m.get_histogram().get_sample_count())
                .sum::<u64>()
        };
        assert!(count("tikv_request_duration_seconds", "kv_get") >= 1);
        assert!(count("tikv_failed_request_duration_seconds", "kv_unusual_command") >= 1);
    }

    /// Every command a statement sends has its metrics resolved once for the
    /// process; a coprocessor read's were looked up by label at each request.
    #[test]
    fn a_statements_requests_have_resolved_metrics() {
        use crate::store::Request;
        let requests: [&dyn Request; 7] = [
            &crate::proto::kvrpcpb::GetRequest::default(),
            &crate::proto::kvrpcpb::BatchGetRequest::default(),
            &crate::proto::kvrpcpb::ScanRequest::default(),
            &crate::proto::kvrpcpb::PessimisticLockRequest::default(),
            &crate::proto::kvrpcpb::PrewriteRequest::default(),
            &crate::proto::kvrpcpb::CommitRequest::default(),
            &crate::proto::coprocessor::Request::default(),
        ];
        for request in requests {
            let stats = tikv_stats_with_start(request.command(), request.label(), Instant::now());
            assert!(stats.resolved.is_some(), "{}", request.label());
            let metrics = hot_tikv_cmd_metrics(request.command().unwrap()).unwrap();
            let sent = metrics.counter.get();
            tikv_stats_with_start(request.command(), request.label(), Instant::now());
            assert!(metrics.counter.get() > sent);
        }
    }

    use super::*;
    #[test]
    fn pd_batch_adapter_uses_go_collector_and_exact_buckets() {
        crate::pd::metrics::init_and_register_metrics(Default::default());
        use prometheus::core::Collector;
        let batch = pd_tso_best_batch_size_observer();
        assert_eq!(
            batch.desc()[0].fq_name,
            "pd_client_request_handle_tso_best_batch_size"
        );
        observe_tso_batch(10);
        let families = prometheus::gather();
        let source = families
            .iter()
            .find(|f| f.get_name() == "pd_client_request_handle_tso_batch_size");
        assert!(
            source.is_some(),
            "PD batch collector must use the Go owner, not pd_tso_batch_size"
        );
        let upper: Vec<_> = source.unwrap().get_metric()[0]
            .get_histogram()
            .get_bucket()
            .iter()
            .map(|b| b.get_upper_bound())
            .collect();
        assert_eq!(
            upper,
            vec![
                1., 2., 4., 8., 10., 14., 18., 22., 26., 30., 35., 40., 45., 50., 60., 70., 80.,
                90., 100., 110., 120., 140., 160., 180., 200., 500., 1000.
            ]
        );
        assert!(!families.iter().any(|f| f.get_name() == "pd_tso_batch_size"));
    }

    use crate::proto::{kvrpcpb, metapb};

    #[test]
    fn every_production_adapter_resolves_the_source_collector_type() {
        let metrics = crate::metrics::global_metrics();
        let counters = [
            &TIKV_TXN_WRITE_CONFLICT_COUNTER,
            &TIKV_VALIDATE_READ_TS_FROM_PD_COUNT,
            &TIKV_STALE_REGION_FROM_PD,
            &TIKV_BATCH_WAIT_OVERLOAD,
            &TIKV_NO_AVAILABLE_BATCH_CONNECTION_COUNTER,
        ];
        assert_eq!(counters.len(), 5);
        for metric in counters {
            assert!(metrics.counter(metric.0).is_some(), "{}", metric.0);
        }

        let counter_vecs = [
            &TIKV_PANIC_COUNTER,
            &TIKV_ASYNC_BATCH_GET_COUNTER,
            &TIKV_REGION_CACHE_OPERATIONS,
            &TIKV_STORE_LIMIT_ERROR_COUNTER,
            &TIKV_REGION_ERROR_COUNTER,
            &TIKV_HEALTH_FEEDBACK_OPERATIONS,
            &TIKV_STALE_READ_REQUESTS,
            &TIKV_STALE_READ_BYTES,
            &TIKV_GRPC_CONNECTION_TRANSIENT_FAILURE_COUNTER,
            &TIKV_LOCK_RESOLVER_ACTIONS,
            &TIKV_BATCH_STREAM_TRACKED_REQUEST_COUNT,
            &TIKV_BATCH_STREAM_RETIRED_REQUEST_COUNT,
            &TIKV_BATCH_STREAM_COMPLETED_RESPONSE_COUNT,
            &TIKV_BATCH_STREAM_OUTDATED_RESPONSE_COUNT,
        ];
        assert_eq!(counter_vecs.len(), 14);
        for metric in counter_vecs {
            assert!(metrics.counter_vec(metric.0).is_some(), "{}", metric.0);
        }

        assert!(metrics
            .gauge(TIKV_LOW_RESOLUTION_TSO_UPDATE_INTERVAL_SECONDS.0)
            .is_some());
        let gauge_vecs = [
            &TIKV_RANGE_TASK_STATS,
            &TIKV_PREFER_LEADER_FLOWS,
            &TIKV_STORE_LIVENESS,
            &TIKV_STORE_SLOW_SCORE,
            &TIKV_FEEDBACK_SLOW_SCORE,
            &TIKV_GRPC_CONNECTION_STATE,
            &TIKV_LOCK_RESOLVER_ASYNC_RUNNING_TASKS,
        ];
        assert_eq!(gauge_vecs.len(), 7);
        for metric in gauge_vecs {
            assert!(metrics.gauge_vec(metric.0).is_some(), "{}", metric.0);
        }

        let histograms = [
            &TIKV_TS_FUTURE_WAIT_DURATION,
            &TIKV_PIPELINED_FLUSH_LEN_HISTOGRAM,
            &TIKV_PIPELINED_FLUSH_SIZE_HISTOGRAM,
            &TIKV_PIPELINED_FLUSH_DURATION_HISTOGRAM,
            &TIKV_SMALL_READ_DURATION,
            &TIKV_READ_THROUGHPUT,
            &TIKV_BATCH_CLIENT_UNAVAILABLE,
            &TIKV_BATCH_CLIENT_WAIT_ESTABLISH,
            &TIKV_BATCH_CLIENT_RECYCLE,
        ];
        assert_eq!(histograms.len(), 9);
        for metric in histograms {
            assert!(metrics.histogram(metric.0).is_some(), "{}", metric.0);
        }

        let observers = [
            &TIKV_TXN_CMD_DURATION,
            &TIKV_TXN_REGIONS_NUM,
            &TIKV_BACKOFF_HISTOGRAM,
            &TIKV_RANGE_TASK_PUSH_DURATION,
            &TIKV_LOAD_REGION_CACHE_DURATION,
            &TIKV_READ_REQUEST_BYTES,
            &TIKV_SEND_REQUEST_DURATION,
            &TIKV_SEND_REQUEST_BY_SOURCE,
            &TIKV_RPC_NET_LATENCY,
            &TIKV_BATCH_REQUEST_STAGE_DURATION,
            &TIKV_BATCH_STREAM_RECV_LOOP_DURATION,
            &TIKV_BATCH_STREAM_RECV_TAIL_LATENCY,
            &TIKV_BATCH_STREAM_TIKV_SEND_TAIL_LATENCY,
            &TIKV_BATCH_STREAM_CANCELED_ENTRY_TAIL_LATENCY,
            &TIKV_BATCH_SEND_LOOP_DURATION,
            &TIKV_BATCH_SEND_TAIL_LATENCY,
            &TIKV_BATCH_PENDING_REQUESTS,
            &TIKV_BATCH_REQUESTS,
            &TIKV_BATCH_HEAD_ARRIVAL_INTERVAL,
            &TIKV_BATCH_BEST_SIZE,
            &TIKV_BATCH_MORE_REQUESTS,
        ];
        assert_eq!(observers.len(), 21);
        for metric in observers {
            assert!(
                metrics.histogram_vec(metric.0).is_some()
                    || metrics.summary_vec(metric.0).is_some(),
                "{}",
                metric.0
            );
        }
    }

    /// The common request shapes (client-go `deriveRPCMetrics`' Get, Cop and
    /// BatchGet) report under the same labels as every other shape.
    #[test]
    fn store_rpc_metrics_report_a_common_request_under_its_labels() {
        let source = "external_metrics_common_unique";
        let request = kvrpcpb::GetRequest {
            context: Some(kvrpcpb::Context {
                peer: Some(metapb::Peer {
                    store_id: 987_655,
                    ..Default::default()
                }),
                request_source: source.to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let before = tikv_store_rpc_samples("Get", "987655", "false", "false", source);
        let metrics = StoreRpcMetrics::new(987_655);
        metrics.observe(&request, None, Duration::from_millis(3));
        metrics.observe(&request, None, Duration::from_millis(3));
        let after = tikv_store_rpc_samples("Get", "987655", "false", "false", source);
        assert_eq!(after.0, before.0 + 2);
        assert_eq!(after.1, before.1 + 2);
    }

    #[test]
    fn source_store_rpc_metrics_preserve_dimensions_and_net_latency() {
        let source = "internal_metrics_transport_unique";
        let request = kvrpcpb::GetRequest {
            context: Some(kvrpcpb::Context {
                peer: Some(metapb::Peer {
                    store_id: 987_654,
                    ..Default::default()
                }),
                stale_read: true,
                request_source: source.to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let response = kvrpcpb::GetResponse {
            exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                    total_rpc_wall_time_ns: 1_000_000,
                    ..Default::default()
                }),
                // V2 has source precedence over this legacy value.
                time_detail: Some(kvrpcpb::TimeDetail {
                    total_rpc_wall_time_ns: 2_000_000,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        let before = tikv_store_rpc_samples("Get", "987654", "true", "true", source);

        let metrics = StoreRpcMetrics::new(987_654);
        metrics.observe(&request, Some(&response), Duration::from_millis(4));
        let after_success = tikv_store_rpc_samples("Get", "987654", "true", "true", source);
        assert_eq!(after_success.0, before.0 + 1);
        assert_eq!(after_success.1, before.1 + 1);
        assert_eq!(after_success.2, before.2 + 1);
        assert!((after_success.3 - before.3 - 0.003).abs() < 1e-12);

        metrics.observe(&request, None, Duration::from_millis(2));
        let after_failure = tikv_store_rpc_samples("Get", "987654", "true", "true", source);
        assert_eq!(after_failure.0, after_success.0 + 1);
        assert_eq!(after_failure.1, after_success.1 + 1);
        assert_eq!(after_failure.2, after_success.2);
        assert_eq!(after_failure.3, after_success.3);
    }
}
