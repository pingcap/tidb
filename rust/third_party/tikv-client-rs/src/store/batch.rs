//! BatchCommands request selection and grouping.
//!
//! This module is the ownership-based mapping of client-go's
//! `internal/client/client_batch.go` and `conn_batch.go`: collection,
//! publication, response retirement, stream supervision, forwarding-host
//! isolation, recovery epochs, and connection-local admission live together.

mod inspection;

use arc_swap::ArcSwapOption;
use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{OnceLock, Arc, Mutex};
use std::time::Duration;
use crate::util::monotonic::Instant;
use std::time::SystemTime;

use crate::proto::tikvpb;
use futures::FutureExt;
use rand::RngExt;
use tokio::sync::{mpsc, oneshot, Mutex as AsyncMutex};

use super::client::{ClientEventListener, KvClient, KvRpcClient, TIKV_DIAL_TIMEOUT};
use super::command::BatchRequestIdAllocator;
use super::command::{
    BatchPendingResponses, BatchResponseDisposition, BatchResponsePayload, BatchStreamMetricLabels,
    BatchStreamProgress,
};
use super::priority_queue::{PriorityItem, PriorityQueue};
#[cfg(test)]
use super::BatchCommandRequest;
use super::command::EncodedBatchCommand;
use super::BatchCommandResponse;
use crate::async_util::Cancellation;
use crate::retry::{RetryBackoffer, BO_TIKV_RPC};
use crate::stats::{
    observe_batch_client_recycle, observe_batch_client_unavailable,
    observe_batch_client_wait_establish, BatchConnMetrics, BatchStreamMetrics,
    BatchStreamRequestCounter, BatchStreamTailKind,
};
use crate::{Error, Result};

/// Client-go's threshold for requests which may exceed the normal batch
/// admission limit.
pub(crate) const HIGH_TASK_PRIORITY: u64 = 10;

const TURBO_BATCH_ALWAYS: i64 = 0;
const TURBO_BATCH_TIME_BASED: i64 = 1;
const TURBO_BATCH_PROB_BASED: i64 = 2;
const BATCH_RECV_TAIL_LATENCY_THRESHOLD: Duration = Duration::from_millis(20);
const BATCH_SEND_TAIL_LATENCY_THRESHOLD: Duration = Duration::from_millis(20);
const BATCH_REQUEST_INSPECT_INTERVAL: Duration = Duration::from_secs(60);

/// Source JSON shape for a client-go custom batch policy. Missing fields
/// retain Go's zero values, matching tags are case-insensitive, duplicate
/// keys use the last non-null value, and `null` leaves the current value
/// unchanged.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct TurboBatchOptions {
    strategy: i64,
    max_intervals: i64,
    wait_seconds: f64,
    smoothing_weight: f64,
    fetch_threshold: f64,
    wait_size_fraction: f64,
}

impl<'de> serde::Deserialize<'de> for TurboBatchOptions {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct OptionsVisitor;

        impl<'de> serde::de::Visitor<'de> for OptionsVisitor {
            type Value = TurboBatchOptions;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a client-go custom batch policy object")
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<TurboBatchOptions, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut options = TurboBatchOptions::default();
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "v" | "V" => {
                            if let Some(value) = map.next_value::<Option<i64>>()? {
                                options.strategy = value;
                            }
                        }
                        "n" | "N" => {
                            if let Some(value) = map.next_value::<Option<i64>>()? {
                                options.max_intervals = value;
                            }
                        }
                        "t" | "T" => {
                            if let Some(value) = map.next_value::<Option<f64>>()? {
                                options.wait_seconds = value;
                            }
                        }
                        "w" | "W" => {
                            if let Some(value) = map.next_value::<Option<f64>>()? {
                                options.smoothing_weight = value;
                            }
                        }
                        "p" | "P" => {
                            if let Some(value) = map.next_value::<Option<f64>>()? {
                                options.fetch_threshold = value;
                            }
                        }
                        "q" | "Q" => {
                            if let Some(value) = map.next_value::<Option<f64>>()? {
                                options.wait_size_fraction = value;
                            }
                        }
                        _ => {
                            map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(options)
            }
        }

        deserializer.deserialize_map(OptionsVisitor)
    }
}

/// The dynamic batch trigger from client-go `turboBatchTrigger`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct TurboBatchTrigger {
    options: TurboBatchOptions,
    estimated_fetch_more_probability: f64,
    estimated_arrival_interval: f64,
    max_arrival_interval: f64,
}

impl TurboBatchTrigger {
    fn from_policy(policy: &str) -> (Self, bool) {
        let options = match policy {
            crate::config::BATCH_POLICY_BASIC => TurboBatchOptions::default(),
            crate::config::BATCH_POLICY_STANDARD => TurboBatchOptions {
                strategy: TURBO_BATCH_TIME_BASED,
                wait_seconds: 0.0001,
                max_intervals: 5,
                smoothing_weight: 0.2,
                fetch_threshold: 0.8,
                wait_size_fraction: 0.8,
            },
            crate::config::BATCH_POLICY_POSITIVE => TurboBatchOptions {
                wait_seconds: 0.0001,
                ..TurboBatchOptions::default()
            },
            _ => {
                // Go uses strings.CutPrefix, so a bare JSON policy is also
                // accepted in addition to `custom <json>`.
                let raw = policy
                    .strip_prefix(crate::config::BATCH_POLICY_CUSTOM)
                    .unwrap_or(policy)
                    .trim();
                if raw == "null" {
                    return (Self::default(), true);
                }
                return match serde_json::from_str(raw) {
                    Ok(options) => (
                        Self {
                            options,
                            ..Self::default()
                        },
                        true,
                    ),
                    Err(_) => (
                        Self {
                            options: Self::standard_options(),
                            ..Self::default()
                        },
                        false,
                    ),
                };
            }
        };
        (
            Self {
                options,
                ..Self::default()
            },
            true,
        )
    }

    const fn standard_options() -> TurboBatchOptions {
        TurboBatchOptions {
            strategy: TURBO_BATCH_TIME_BASED,
            max_intervals: 5,
            wait_seconds: 0.0001,
            smoothing_weight: 0.2,
            fetch_threshold: 0.8,
            wait_size_fraction: 0.8,
        }
    }

    fn turbo_wait_time(self) -> Option<Duration> {
        (self.options.wait_seconds > 0.0)
            .then(|| Duration::from_secs_f64(self.options.wait_seconds))
    }

    fn need_fetch_more(&mut self, request_arrival_interval: Duration) -> bool {
        match self.options.strategy {
            TURBO_BATCH_TIME_BASED => {
                let mut interval = request_arrival_interval.as_secs_f64();
                if self.max_arrival_interval == 0.0 {
                    self.max_arrival_interval =
                        self.options.wait_seconds * self.options.max_intervals as f64;
                }
                if interval > self.max_arrival_interval {
                    interval = self.max_arrival_interval;
                }
                if self.estimated_arrival_interval == 0.0 {
                    self.estimated_arrival_interval = interval;
                } else {
                    self.estimated_arrival_interval = self.options.smoothing_weight * interval
                        + (1.0 - self.options.smoothing_weight) * self.estimated_arrival_interval;
                }
                self.estimated_arrival_interval
                    < self.options.wait_seconds * self.options.fetch_threshold
            }
            TURBO_BATCH_PROB_BASED => {
                let probability =
                    if request_arrival_interval.as_secs_f64() < self.options.wait_seconds {
                        1.0
                    } else {
                        0.0
                    };
                self.estimated_fetch_more_probability = self.options.smoothing_weight * probability
                    + (1.0 - self.options.smoothing_weight) * self.estimated_fetch_more_probability;
                self.estimated_fetch_more_probability > self.options.fetch_threshold
            }
            _ => true,
        }
    }

    fn preferred_batch_wait_size(
        &self,
        average_batch_wait_size: f64,
        default_size: usize,
    ) -> usize {
        if self.options.strategy == TURBO_BATCH_ALWAYS {
            return default_size;
        }
        let integer = average_batch_wait_size.trunc() as usize;
        integer + usize::from(average_batch_wait_size.fract() >= self.options.wait_size_fraction)
    }
}

/// The source `batchSendLoop` wait decision, separated from queue ownership so
/// the eventual worker can apply it after its initial greedy head drain.
struct BatchCollectionPolicy {
    max_batch_size: usize,
    batch_wait_size: usize,
    max_batch_wait_time: Duration,
    overload_threshold: u64,
    trigger: TurboBatchTrigger,
    turbo_wait_time: Option<Duration>,
    average_batch_wait_size: f64,
}

impl BatchCollectionPolicy {
    #[inline(never)]
    fn from_config(config: &crate::config::TiKvClient) -> Self {
        let (trigger, _) = TurboBatchTrigger::from_policy(&config.batch_policy);
        Self {
            max_batch_size: usize::try_from(config.max_batch_size).unwrap_or(usize::MAX),
            batch_wait_size: usize::try_from(config.batch_wait_size).unwrap_or(usize::MAX),
            max_batch_wait_time: config.max_batch_wait_time,
            overload_threshold: config.overload_threshold,
            turbo_wait_time: trigger.turbo_wait_time(),
            trigger,
            average_batch_wait_size: config.batch_wait_size as f64,
        }
    }

    /// Returns the exact `(wait-size, wait-duration)` choice for the source's
    /// `fetchMorePendingRequests`, with overload taking precedence.
    fn wait_for_more(
        &mut self,
        current_size: usize,
        head_arrival_interval: Option<Duration>,
        transport_layer_load: u64,
    ) -> Option<(usize, Duration)> {
        if current_size >= self.max_batch_size {
            return None;
        }
        if !self.max_batch_wait_time.is_zero() && transport_layer_load > self.overload_threshold {
            return Some((self.batch_wait_size, self.max_batch_wait_time));
        }
        let interval = head_arrival_interval?;
        let wait = self.turbo_wait_time?;
        self.trigger.need_fetch_more(interval).then(|| {
            (
                self.trigger
                    .preferred_batch_wait_size(self.average_batch_wait_size, self.batch_wait_size),
                wait,
            )
        })
    }

    fn observe_batch_size(&mut self, size: usize) {
        self.average_batch_wait_size = 0.2 * size as f64 + 0.8 * self.average_batch_wait_size;
    }
}

/// Cancellation token for a command which has not yet been selected into a
/// concrete `BatchCommandsRequest`.
#[derive(Clone)]
pub(crate) struct BatchCommandCancellation(Arc<BatchRequestTelemetry>);

impl std::fmt::Debug for BatchCommandCancellation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("BatchCommandCancellation")
            .field(&self.0.is_cancelled())
            .finish()
    }
}

impl BatchCommandCancellation {
    pub(crate) fn cancel(&self) {
        self.0.cancel();
    }
}

/// Caller-owned completion for one enqueued batch command. Dropping
/// `response` after publication represents caller cancellation; the receive
/// path still retires the source request ID when its response arrives.
pub(crate) struct BatchCommandSubmission {
    pub(crate) cancellation: BatchCommandCancellation,
    response: oneshot::Receiver<Result<BatchResponsePayload>>,
}

impl BatchCommandSubmission {
    /// Wait for the one terminal result while retaining cancellation ownership
    /// until the caller has finished observing it.
    pub(crate) async fn recv(
        &mut self,
    ) -> std::result::Result<Result<BatchResponsePayload>, oneshot::error::RecvError> {
        (&mut self.response).await
    }

    #[cfg(test)]
    fn try_recv(
        &mut self,
    ) -> std::result::Result<Result<BatchResponsePayload>, oneshot::error::TryRecvError> {
        self.response.try_recv()
    }

    pub(crate) fn timeout_reason(&self, timeout: Duration, now: Instant) -> String {
        self.cancellation.0.timeout_reason(timeout, now)
    }

    pub(crate) fn complete_with_error(&self, error: &Error) {
        self.cancellation.0.complete(Some(error));
    }
}

/// Source `batchRequestStage` labels, preserved in the request-stage metric.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BatchRequestStage {
    BatchWait,
    SendWait,
    RecvWait,
    Done,
}

impl BatchRequestStage {
    const fn as_str(self) -> &'static str {
        match self {
            Self::BatchWait => "batch_wait",
            Self::SendWait => "send_wait",
            Self::RecvWait => "recv_wait",
            Self::Done => "done",
        }
    }
}

/// Source `batchRequestOutcome` labels, derived from the Rust terminal error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BatchRequestOutcome {
    Ok,
    Timeout,
    Cancelled,
    Failed,
    Closed,
}

impl BatchRequestOutcome {
    /// Every outcome, in declaration order (`outcome as usize`).
    const ALL: [Self; 5] = [
        Self::Ok,
        Self::Timeout,
        Self::Cancelled,
        Self::Failed,
        Self::Closed,
    ];

    fn from_error(error: Option<&Error>) -> Self {
        let Some(error) = error else {
            return Self::Ok;
        };
        match error {
            Error::GrpcAPI(status) if status.code() == tonic::Code::DeadlineExceeded => {
                Self::Timeout
            }
            Error::GrpcAPI(status) if status.code() == tonic::Code::Cancelled => Self::Cancelled,
            Error::Connection { source, .. } => Self::from_error(Some(source)),
            Error::StringError(message)
                if message == "batch client closed" || message == "batchConn closed" =>
            {
                Self::Closed
            }
            Error::StringError(message) if message == "batch request cancelled" => Self::Cancelled,
            _ => Self::Failed,
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Timeout => "timeout",
            Self::Cancelled => "canceled",
            Self::Failed => "failed",
            Self::Closed => "closed",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct BatchRequestObservation {
    stage: BatchRequestStage,
    outcome: BatchRequestOutcome,
    duration: Duration,
}

/// client-go `batchRequestStageMetrics`: the request-stage observers of one
/// store, resolved once for the store (`newStoreMetrics`) instead of on every
/// observation.
pub(crate) struct BatchRequestStageMetrics {
    /// `batch_wait`, `send_wait` and `recv_wait`, each by outcome.
    waits: [[crate::metrics::ClientGoObserver; 5]; 3],
    /// `done` is observed only for an ok outcome.
    done_ok: crate::metrics::ClientGoObserver,
}

impl BatchRequestStageMetrics {
    /// The store's observers, built once per store ID for the process: every
    /// request of every session refers to them without a count to write.
    pub(crate) fn of_store(store_id: u64) -> &'static Self {
        static STORES: std::sync::OnceLock<
            std::sync::Mutex<crate::util::fx_hash::FxHashMap<u64, &'static BatchRequestStageMetrics>>,
        > = std::sync::OnceLock::new();
        let mut stores = STORES
            .get_or_init(Default::default)
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *stores.entry(store_id).or_insert_with(|| Box::leak(Box::new(Self::new(store_id))))
    }

    pub(crate) fn new(store_id: u64) -> Self {
        let store = store_id.to_string();
        let observer = |stage: BatchRequestStage, outcome: BatchRequestOutcome| {
            crate::stats::batch_request_stage_observer(&store, stage.as_str(), outcome.as_str())
        };
        let waits = |stage| BatchRequestOutcome::ALL.map(|outcome| observer(stage, outcome));
        Self {
            waits: [
                waits(BatchRequestStage::BatchWait),
                waits(BatchRequestStage::SendWait),
                waits(BatchRequestStage::RecvWait),
            ],
            done_ok: observer(BatchRequestStage::Done, BatchRequestOutcome::Ok),
        }
    }

    fn observe(&self, observation: &BatchRequestObservation) {
        let stage = match observation.stage {
            BatchRequestStage::BatchWait => 0,
            BatchRequestStage::SendWait => 1,
            BatchRequestStage::RecvWait => 2,
            BatchRequestStage::Done => {
                debug_assert_eq!(observation.outcome, BatchRequestOutcome::Ok);
                self.done_ok.observe(observation.duration.as_secs_f64());
                return;
            }
        };
        self.waits[stage][observation.outcome as usize].observe(observation.duration.as_secs_f64());
    }
}

struct BatchRequestSendState {
    batch_size: usize,
    send_started_at: Instant,
    sent_after_start_ns: AtomicU64,
    first_response_after_start_ns: AtomicU64,
}

impl BatchRequestSendState {
    fn mark_sent(&self, now: Instant) {
        let elapsed = u64::try_from(now.duration_since(self.send_started_at).as_nanos())
            .unwrap_or(u64::MAX)
            .max(1);
        let _ = self.sent_after_start_ns.compare_exchange(
            0,
            elapsed,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

struct BatchRequestPublishedState {
    send_state: Arc<BatchRequestSendState>,
    request_id: u64,
    forwarded_host: String,
    progress: Arc<BatchStreamProgress>,
}

/// Shared timing state follows a command from collector arrival through its
/// response/failure retirement. It is the owned Rust form of client-go's
/// `batchCommandsEntry` plus `batchCommandsRequestState` atomics.
pub(crate) struct BatchRequestTelemetry {
    stage_metrics: &'static BatchRequestStageMetrics,
    arrived_at: Instant,
    selected_after_arrival_ns: AtomicU64,
    published: OnceLock<BatchRequestPublishedState>,
    received_after_arrival_ns: AtomicU64,
    cancelled: AtomicBool,
    terminal: AtomicBool,
    /// Client span scope of the submitting task, client-go's `entry.ctx`.
    client_spans: Option<crate::trace::ClientSpanContext>,
}

impl BatchRequestTelemetry {
    #[cfg(test)]
    pub(crate) fn new(store_id: u64, arrived_at: Instant) -> Self {
        Self::with_stage_metrics(
            BatchRequestStageMetrics::of_store(store_id),
            arrived_at,
        )
    }

    /// A request whose stages report to `stage_metrics`, its store's
    /// observers.
    pub(crate) fn with_stage_metrics(
        stage_metrics: &'static BatchRequestStageMetrics,
        arrived_at: Instant,
    ) -> Self {
        Self {
            stage_metrics,
            arrived_at,
            selected_after_arrival_ns: AtomicU64::new(0),
            published: OnceLock::new(),
            received_after_arrival_ns: AtomicU64::new(0),
            cancelled: AtomicBool::new(false),
            terminal: AtomicBool::new(false),
            client_spans: None,
        }
    }

    fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub(crate) fn client_spans(&self) -> Option<&crate::trace::ClientSpanContext> {
        self.client_spans.as_ref()
    }

    fn elapsed_ns(&self, now: Instant) -> u64 {
        u64::try_from(now.duration_since(self.arrived_at).as_nanos())
            .unwrap_or(u64::MAX)
            .max(1)
    }

    pub(crate) fn wait_duration(&self, now: Instant) -> Duration {
        now.duration_since(self.arrived_at)
    }

    fn mark_selected(&self, now: Instant) {
        self.selected_after_arrival_ns
            .compare_exchange(0, self.elapsed_ns(now), Ordering::AcqRel, Ordering::Acquire)
            .ok();
    }

    fn mark_send_started(
        &self,
        send_state: Arc<BatchRequestSendState>,
        request_id: u64,
        forwarded_host: String,
        progress: Arc<BatchStreamProgress>,
    ) {
        let _ = self.published.set(BatchRequestPublishedState {
            send_state,
            request_id,
            forwarded_host,
            progress,
        });
    }

    #[cfg(test)]
    fn mark_send_started_for_test(&self, batch_size: usize, now: Instant) {
        self.mark_send_started(
            Arc::new(BatchRequestSendState {
                batch_size,
                send_started_at: now,
                sent_after_start_ns: AtomicU64::new(0),
                first_response_after_start_ns: AtomicU64::new(0),
            }),
            1,
            String::new(),
            Arc::new(BatchStreamProgress::default()),
        );
    }

    #[cfg(test)]
    pub(crate) fn mark_sent(&self, now: Instant) {
        if let Some(published) = self.published.get() {
            published.send_state.mark_sent(now);
        }
    }

    pub(crate) fn mark_received(&self, now: Instant) {
        self.received_after_arrival_ns
            .compare_exchange(0, self.elapsed_ns(now), Ordering::AcqRel, Ordering::Acquire)
            .ok();
        if let Some(published) = self.published.get() {
            let state = &published.send_state;
            let elapsed = u64::try_from(now.duration_since(state.send_started_at).as_nanos())
                .unwrap_or(u64::MAX)
                .max(1);
            let _ = state.first_response_after_start_ns.compare_exchange(
                0,
                elapsed,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
    }

    pub(crate) fn cancelled_response_tail(&self) -> Option<Duration> {
        let selected = self.selected_after_arrival_ns.load(Ordering::Acquire);
        let received = self.received_after_arrival_ns.load(Ordering::Acquire);
        (selected != 0 && received != 0)
            .then(|| Duration::from_nanos(received.saturating_sub(selected).max(1)))
    }

    #[cfg(test)]
    fn observations(
        &self,
        terminal: BatchRequestOutcome,
        now: Instant,
    ) -> Vec<BatchRequestObservation> {
        let mut out = Vec::with_capacity(4);
        self.for_each_observation(terminal, now, |obs| out.push(obs));
        out
    }

    fn for_each_observation(
        &self,
        terminal: BatchRequestOutcome,
        now: Instant,
        mut emit: impl FnMut(BatchRequestObservation),
    ) {
        let now_ns = self.elapsed_ns(now);
        let batched_ns = self.selected_after_arrival_ns.load(Ordering::Acquire);
        if batched_ns == 0 {
            emit(BatchRequestObservation {
                stage: BatchRequestStage::BatchWait,
                outcome: terminal,
                duration: Duration::from_nanos(now_ns),
            });
            return;
        }

        let received_ns = self.received_after_arrival_ns.load(Ordering::Acquire);
        let (batch_size, mut sent_ns, first_response_ns) = self
            .published
            .get()
            .map(|published| {
                let state = &published.send_state;
                let start_ns = u64::try_from(
                    state
                        .send_started_at
                        .duration_since(self.arrived_at)
                        .as_nanos(),
                )
                .unwrap_or(u64::MAX)
                .max(1);
                let sent = state.sent_after_start_ns.load(Ordering::Acquire);
                let first = state.first_response_after_start_ns.load(Ordering::Acquire);
                (
                    state.batch_size,
                    (sent != 0)
                        .then(|| sent.saturating_add(start_ns))
                        .unwrap_or(0),
                    (first != 0)
                        .then(|| first.saturating_add(start_ns))
                        .unwrap_or(0),
                )
            })
            .unwrap_or((0, 0, 0));
        let _ = batch_size; // retained in state for source progress diagnostics.
        let boundary_ns = if received_ns != 0 {
            received_ns
        } else {
            first_response_ns
        };
        if boundary_ns != 0 {
            if sent_ns == 0 {
                sent_ns = batched_ns.saturating_add(1);
            } else if sent_ns > boundary_ns {
                sent_ns = boundary_ns.saturating_sub(1).max(1);
            }
        }

        emit(BatchRequestObservation {
            stage: BatchRequestStage::BatchWait,
            outcome: BatchRequestOutcome::Ok,
            duration: Duration::from_nanos(batched_ns),
        });
        if sent_ns == 0 && received_ns == 0 {
            if first_response_ns != 0 {
                emit(BatchRequestObservation {
                    stage: BatchRequestStage::SendWait,
                    outcome: BatchRequestOutcome::Ok,
                    duration: Duration::from_nanos(sent_ns.saturating_sub(batched_ns).max(1)),
                });
                emit(BatchRequestObservation {
                    stage: BatchRequestStage::RecvWait,
                    outcome: terminal,
                    duration: Duration::from_nanos(now_ns.saturating_sub(sent_ns).max(1)),
                });
            } else {
                emit(BatchRequestObservation {
                    stage: BatchRequestStage::SendWait,
                    outcome: terminal,
                    duration: Duration::from_nanos(now_ns.saturating_sub(batched_ns).max(1)),
                });
            }
            return;
        }
        emit(BatchRequestObservation {
            stage: BatchRequestStage::SendWait,
            outcome: BatchRequestOutcome::Ok,
            duration: Duration::from_nanos(sent_ns.saturating_sub(batched_ns).max(1)),
        });
        if received_ns == 0 {
            emit(BatchRequestObservation {
                stage: BatchRequestStage::RecvWait,
                outcome: terminal,
                duration: Duration::from_nanos(now_ns.saturating_sub(sent_ns).max(1)),
            });
            return;
        }
        emit(BatchRequestObservation {
            stage: BatchRequestStage::RecvWait,
            outcome: BatchRequestOutcome::Ok,
            duration: Duration::from_nanos(received_ns.saturating_sub(sent_ns).max(1)),
        });
        if terminal == BatchRequestOutcome::Ok {
            emit(BatchRequestObservation {
                stage: BatchRequestStage::Done,
                outcome: BatchRequestOutcome::Ok,
                duration: Duration::from_nanos(now_ns),
            });
        }
    }

    fn timeout_reason(&self, timeout: Duration, now: Instant) -> String {
        let mut out = format!(
            "wait recvLoop timeout, timeout:{}, ",
            crate::util::format_duration(timeout)
        );
        self.write_progress(&mut out, now);
        out
    }

    /// client-go `writeBatchCommandsEntryProgress(nil, entry, now).String()`.
    pub(crate) fn progress(&self, now: Instant) -> String {
        let mut out = String::new();
        self.write_progress(&mut out, now);
        out
    }

    /// client-go `writeBatchCommandsEntryProgress`: `EntryProgress{...}`.
    fn write_progress(&self, out: &mut String, now: Instant) {
        use std::fmt::Write;

        out.push_str("EntryProgress{");
        let now_ns = self.elapsed_ns(now);
        let batched_ns = self.selected_after_arrival_ns.load(Ordering::Acquire);
        if batched_ns == 0 {
            out.push('}');
            return;
        }
        let received_ns = self.received_after_arrival_ns.load(Ordering::Acquire);
        let published = self.published.get();
        let (batch_size, mut sent_ns, first_response_ns) = published
            .map(|published| {
                let state = &published.send_state;
                let start_ns = u64::try_from(
                    state
                        .send_started_at
                        .duration_since(self.arrived_at)
                        .as_nanos(),
                )
                .unwrap_or(u64::MAX)
                .max(1);
                let sent = state.sent_after_start_ns.load(Ordering::Acquire);
                let first = state.first_response_after_start_ns.load(Ordering::Acquire);
                (
                    state.batch_size,
                    (sent != 0)
                        .then(|| start_ns.saturating_add(sent))
                        .unwrap_or(0),
                    (first != 0)
                        .then(|| start_ns.saturating_add(first))
                        .unwrap_or(0),
                )
            })
            .unwrap_or((0, 0, 0));
        let boundary_ns = if received_ns != 0 {
            received_ns
        } else {
            first_response_ns
        };
        if boundary_ns != 0 {
            if sent_ns == 0 {
                sent_ns = batched_ns.saturating_add(1);
            } else if sent_ns > boundary_ns {
                sent_ns = boundary_ns.saturating_sub(1).max(1);
            }
        }
        let received_by_tikv = published.is_some_and(|published| {
            published.request_id != 0
                && published.request_id <= published.progress.max_response_id()
        });

        let _ = write!(
            out,
            "batch:{}",
            crate::util::format_duration(Duration::from_nanos(batched_ns))
        );
        if batch_size != 0 {
            let _ = write!(out, ", size:{batch_size}");
        }
        if sent_ns == 0 && received_ns == 0 {
            let _ = write!(
                out,
                ", send:{}",
                crate::util::format_duration(Duration::from_nanos(
                    now_ns.saturating_sub(batched_ns).max(1)
                ))
            );
            if received_by_tikv {
                out.push_str(", ack:yes");
            }
            out.push('}');
            return;
        }
        let _ = write!(
            out,
            ", send:{}",
            crate::util::format_duration(Duration::from_nanos(
                sent_ns.saturating_sub(batched_ns).max(1)
            ))
        );
        if first_response_ns != 0 {
            let _ = write!(
                out,
                ", ack:{}",
                crate::util::format_duration(Duration::from_nanos(
                    first_response_ns.saturating_sub(sent_ns).max(1)
                ))
            );
        } else if received_by_tikv {
            out.push_str(", ack:yes");
        }
        if received_ns != 0 {
            let _ = write!(
                out,
                ", recv:{}",
                crate::util::format_duration(Duration::from_nanos(
                    received_ns.saturating_sub(sent_ns).max(1)
                ))
            );
        }
        if let Some(published) = published
            .filter(|published| !published.forwarded_host.is_empty())
        {
            let _ = write!(out, ", fwd:{}", published.forwarded_host);
        }
        out.push('}');
    }

    pub(crate) fn complete(&self, error: Option<&Error>) {
        self.complete_at(error, Instant::now());
    }

    pub(crate) fn complete_at(&self, error: Option<&Error>, now: Instant) {
        if self
            .terminal
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let outcome = BatchRequestOutcome::from_error(error);
        self.for_each_observation(outcome, now, |observation| {
            self.stage_metrics.observe(&observation);
        });
    }
}

impl Drop for BatchCommandSubmission {
    fn drop(&mut self) {
        // A Rust caller cancels an in-flight `dispatch` future by dropping
        // it. Make that cancellation visible before the builder assigns an
        // ID, just as client-go's context AfterFunc marks its async entry
        // cancelled before `buildWithLimit` selects it. Once published, the
        // receive path still owns retirement of the request ID.
        self.cancellation.cancel();
    }
}

/// An owned batch candidate. A non-empty forwarding host must use a distinct
/// gRPC stream, matching client-go's metadata-per-stream constraint.
/// The channel, priority queue and selected group pass a pointer to this
/// entry, like client-go's `*batchCommandsEntry`. Its inline protobuf
/// request stays in place until the builder moves it into the wire batch.
pub(crate) struct BatchCommandEntry {
    // The command is moved into the protobuf batch at selection time. The
    // selected entry remains in its group to carry cancellation and routing
    // metadata until the response loop retires its request ID.
    request: Option<EncodedBatchCommand>,
    priority: u64,
    forwarded_host: String,
    response_sender: oneshot::Sender<Result<BatchResponsePayload>>,
    arrived_at: Instant,
    telemetry: Arc<BatchRequestTelemetry>,
}

/// Queue-driven counterpart to client-go's `fetchAllPendingRequests` plus
/// `fetchMorePendingRequests`. It owns no streams: callers decide whether a
/// turbo/overload wait is appropriate, then pass that wait into `collect`.
struct BatchRequestCollector {
    last_head_received_at: Option<Instant>,
    last_head_arrival_interval: Option<Duration>,
    last_extra_fetched: Option<usize>,
    last_waited_for_overload: bool,
}

impl BatchRequestCollector {
    fn new() -> Self {
        Self {
            last_head_received_at: None,
            last_head_arrival_interval: None,
            last_extra_fetched: None,
            last_waited_for_overload: false,
        }
    }

    #[cfg(test)]
    /// Blocks for one head entry, drains immediately available work, then—if
    /// requested—waits only until the source wait-size/deadline boundary.
    /// Returns the head-arrival interval used by `turboBatchTrigger`, or
    /// `None` when the sender is closed before a head arrives.
    async fn collect(
        &mut self,
        receiver: &mut mpsc::Receiver<Box<BatchCommandEntry>>,
        builder: &mut BatchCommandsBuilder,
        max_batch_size: usize,
        batch_wait_size: usize,
        wait: Option<Duration>,
    ) -> Option<Option<Duration>> {
        let head = receiver.recv().await?;
        let interval = self.accept_head(head, builder);
        Self::drain_ready(receiver, builder, max_batch_size);
        if let Some(wait) = wait {
            Self::collect_more(receiver, builder, max_batch_size, batch_wait_size, wait).await;
        }
        Some(interval)
    }

    fn accept_head(
        &mut self,
        head: Box<BatchCommandEntry>,
        builder: &mut BatchCommandsBuilder,
    ) -> Option<Duration> {
        self.last_head_received_at = Some(Instant::now());
        let interval = builder
            .latest_req_arrive_time
            .filter(|previous| head.arrived_at > *previous)
            .map(|previous| head.arrived_at.duration_since(previous));
        builder.push_entry(head);
        interval
    }

    async fn collect_more(
        receiver: &mut mpsc::Receiver<Box<BatchCommandEntry>>,
        builder: &mut BatchCommandsBuilder,
        max_batch_size: usize,
        batch_wait_size: usize,
        wait: Duration,
    ) {
        if builder.len() >= max_batch_size {
            return;
        }
        let target = batch_wait_size.min(max_batch_size);
        // client-go `time.NewTimer(maxWaitTime)`: Go's timers fire at their
        // deadline, Tokio's wheel only on its next millisecond tick; on a
        // goroutine the timer is its thread's, as Go's is its P's.
        let mut timer = crate::go::sleep(wait);
        while builder.len() < target {
            tokio::select! {
                biased;
                entry = receiver.recv() => match entry {
                    Some(entry) => builder.push_entry(entry),
                    None => return,
                },
                () = timer.as_mut() => return,
            }
        }

        // client-go yields once before its final non-blocking drain.
        crate::go::gosched().await;
        Self::drain_ready(receiver, builder, max_batch_size);
    }

    #[cfg(test)]
    async fn collect_with_policy(
        &mut self,
        receiver: &mut mpsc::Receiver<Box<BatchCommandEntry>>,
        builder: &mut BatchCommandsBuilder,
        policy: &mut BatchCollectionPolicy,
        transport_layer_load: u64,
    ) -> bool {
        let Some(head) = receiver.recv().await else {
            return false;
        };
        self.collect_head_with_policy(receiver, builder, policy, transport_layer_load, head)
            .await;
        true
    }

    async fn collect_head_with_policy(
        &mut self,
        receiver: &mut mpsc::Receiver<Box<BatchCommandEntry>>,
        builder: &mut BatchCommandsBuilder,
        policy: &mut BatchCollectionPolicy,
        transport_layer_load: u64,
        head: Box<BatchCommandEntry>,
    ) {
        self.last_head_received_at = None;
        self.last_head_arrival_interval = None;
        self.last_extra_fetched = None;
        self.last_waited_for_overload = false;
        let interval = self.accept_head(head, builder);
        Self::drain_ready(receiver, builder, policy.max_batch_size);
        self.last_head_arrival_interval = interval;
        let initial_size = builder.len();
        let overload_wait = initial_size < policy.max_batch_size
            && !policy.max_batch_wait_time.is_zero()
            && transport_layer_load > policy.overload_threshold;
        if let Some((wait_size, wait)) =
            policy.wait_for_more(builder.len(), interval, transport_layer_load)
        {
            Self::collect_more(receiver, builder, policy.max_batch_size, wait_size, wait).await;
            if overload_wait {
                self.last_waited_for_overload = true;
            } else {
                self.last_extra_fetched = Some(builder.len().saturating_sub(initial_size));
            }
        }
        policy.observe_batch_size(builder.len());
    }

    fn drain_ready(
        receiver: &mut mpsc::Receiver<Box<BatchCommandEntry>>,
        builder: &mut BatchCommandsBuilder,
        max_batch_size: usize,
    ) {
        while builder.len() < max_batch_size {
            match receiver.try_recv() {
                Ok(entry) => builder.push_entry(entry),
                Err(mpsc::error::TryRecvError::Empty | mpsc::error::TryRecvError::Disconnected) => {
                    return;
                }
            }
        }
    }
}

impl PriorityItem for Box<BatchCommandEntry> {
    fn priority(&self) -> u64 {
        self.priority
    }

    fn is_cancelled(&self) -> bool {
        self.telemetry.is_cancelled()
    }
}

impl BatchCommandEntry {
    #[cold]
    #[inline(never)]
    fn fail<F>(self, error: F)
    where
        F: FnOnce() -> Error,
    {
        let error = error();
        self.telemetry.complete(Some(&error));
        let _ = self.response_sender.send(Err(error));
    }
}

/// One sendable group for either the direct stream or one forwarding host.
pub(crate) struct BatchCommandGroup {
    pub(crate) forwarded_host: String,
    pub(crate) request: EncodedBatchCommandsRequest,
    pub(crate) entries: Vec<Box<BatchCommandEntry>>,
}

/// client-go's `tikvpb.BatchCommandsRequest` as the batch loop sends it: its
/// requests already encoded at submit ([`EncodedBatchCommand`]), written in
/// the order prost writes the generated message (requests, packed request
/// IDs, the send time), so the frame's bytes are the generated message's.
#[derive(Debug, Default)]
pub(crate) struct EncodedBatchCommandsRequest {
    pub(crate) requests: Vec<EncodedBatchCommand>,
    pub(crate) request_ids: Vec<u64>,
    pub(crate) client_send_time_ns: u64,
}

/// Frames decoded back into the generated message (the tests count them).
#[cfg(test)]
pub(crate) static DECODED_FRAMES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

impl EncodedBatchCommandsRequest {
    /// The generated message these bytes encode (tonic's typed stream).
    pub(crate) fn decode_typed(&self) -> tikvpb::BatchCommandsRequest {
        use prost::Message as _;
        #[cfg(test)]
        DECODED_FRAMES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tikvpb::BatchCommandsRequest::decode(self.encode_to_vec().as_slice())
            .expect("an encoded batch frame decodes")
    }
}

impl prost::Message for EncodedBatchCommandsRequest {
    fn encode_raw(&self, buf: &mut impl prost::bytes::BufMut) {
        for request in &self.requests {
            buf.put_slice(request.framed());
        }
        prost::encoding::uint64::encode_packed(2, &self.request_ids, buf);
        if self.client_send_time_ns != 0 {
            prost::encoding::uint64::encode(3, &self.client_send_time_ns, buf);
        }
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: prost::encoding::WireType,
        buf: &mut impl prost::bytes::Buf,
        ctx: prost::encoding::DecodeContext,
    ) -> std::result::Result<(), prost::DecodeError> {
        // An outbound frame only: nothing decodes into it.
        prost::encoding::skip_field(wire_type, tag, buf, ctx)
    }

    fn encoded_len(&self) -> usize {
        let requests: usize = self.requests.iter().map(|request| request.framed().len()).sum();
        let send_time = if self.client_send_time_ns != 0 {
            prost::encoding::uint64::encoded_len(3, &self.client_send_time_ns)
        } else {
            0
        };
        requests + prost::encoding::uint64::encoded_len_packed(2, &self.request_ids) + send_time
    }

    fn clear(&mut self) {
        self.requests.clear();
        self.request_ids.clear();
        self.client_send_time_ns = 0;
    }
}

impl BatchCommandGroup {
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    /// Publishes every entry before attempting the stream send. If the stream
    /// channel is already closed, only this group's IDs are retired, leaving a
    /// potential server response from an ambiguous earlier send classified as
    /// outdated rather than routed to another caller.
    pub(crate) async fn publish(
        self,
        pending: &BatchPendingResponses,
        outbound: &mut BatchOutbound,
        target: &str,
        connection_index: usize,
    ) -> Result<()> {
        let stream_labels = Arc::new(BatchStreamMetricLabels::new(
            target.to_owned(),
            connection_index,
            !self.forwarded_host.is_empty(),
        ));
        self.publish_with_labels(pending, outbound, target, &stream_labels)
            .await
    }

    /// Publishes the group on the stream identified by `stream_labels`.
    async fn publish_with_labels(
        mut self,
        pending: &BatchPendingResponses,
        outbound: &mut BatchOutbound,
        target: &str,
        stream_labels: &Arc<BatchStreamMetricLabels>,
    ) -> Result<()> {
        assert_eq!(
            self.request.request_ids.len(),
            self.entries.len(),
            "BatchCommands group IDs and entries must stay aligned"
        );
        let connection_index = stream_labels.connection_index;
        let send_started_at = Instant::now();
        let batch_size = self.entries.len();
        let send_state = Arc::new(BatchRequestSendState {
            batch_size,
            send_started_at,
            sent_after_start_ns: AtomicU64::new(0),
            first_response_after_start_ns: AtomicU64::new(0),
        });
        let forwarded_host = &self.forwarded_host;
        if !pending.register_batch_for_connection(
            connection_index,
            forwarded_host,
            stream_labels,
            self.request
                .request_ids
                .iter()
                .copied()
                .zip(self.entries)
                .map(|(id, entry)| {
                    entry.telemetry.mark_send_started(
                        Arc::clone(&send_state),
                        id,
                        forwarded_host.clone(),
                        Arc::clone(&stream_labels.progress),
                    );
                    (id, entry.response_sender, entry.telemetry)
                }),
        ) {
            return Err(Error::StringError("batch client closed".to_owned()));
        }
        stream_labels
            .metrics
            .increment(BatchStreamRequestCounter::Tracked, batch_size);
        self.request.client_send_time_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |duration| {
                u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
            });
        let send_result = outbound.send(self.request).await;
        if let Err(failed_request) = send_result {
            let failed_ids = failed_request.request_ids;
            let error =
                Error::StringError("BatchCommands stream request channel closed".to_owned());
            log::info!(
                target = target,
                forwardedHost = self.forwarded_host.as_str(),
                requestIDs:serde = failed_ids,
                error:% = error;
                "sending batch commands meets error"
            );
            pending.fail_ids_for_connection(connection_index, &failed_ids, || {
                Error::StringError("BatchCommands stream request channel closed".to_owned())
            });
            return Err(error);
        }
        send_state.mark_sent(Instant::now());
        Ok(())
    }

    /// Delivers a stream-creation failure to entries which have not yet been
    /// published. Unlike a send failure, no request ID is in flight yet.
    fn fail<F>(self, mut error: F)
    where
        F: FnMut() -> Error,
    {
        for entry in self.entries {
            entry.fail(&mut error);
        }
    }
}

/// An owned queue and task for the source batch-send loop. The existing
/// `enqueue`/`flush` pair remains available for deterministic tests; normal
/// scheduling should use this worker so collection owns timing.
pub(crate) struct BatchCommandsWorker {
    sender: mpsc::Sender<Box<BatchCommandEntry>>,
    task: LoopTask,
    dispatcher: Arc<BatchCommandsDispatcher>,
}

/// client-go's `batchConn.batchCommandsCh`: the queue a store's send loops
/// take their requests from. A store whose connections are split over home
/// threads gives every home's send loop the same queue; one loop collects a
/// batch at a time (the receiver's lock), so batches are as large as one
/// loop's, and each loop sends its batches on, and takes their responses
/// from, its own connections.
#[derive(Clone)]
pub(crate) struct BatchQueue {
    sender: mpsc::Sender<Box<BatchCommandEntry>>,
    receiver: Arc<AsyncMutex<mpsc::Receiver<Box<BatchCommandEntry>>>>,
    /// Send loops taking from the queue: the last one to exit fails what is
    /// left in it.
    loops: Arc<std::sync::atomic::AtomicUsize>,
}

impl BatchQueue {
    pub(crate) fn new(config: &crate::config::TiKvClient) -> Self {
        let capacity =
            usize::try_from(config.max_batch_size).expect("enabled batch size fits usize");
        let (sender, receiver) = mpsc::channel(capacity);
        Self {
            sender,
            receiver: Arc::new(AsyncMutex::new(receiver)),
            loops: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }
}

/// The batch send loop: a tokio task, or a goroutine kept on the thread
/// whose runtime drives its connections ([`crate::go::go_local`]).
enum LoopTask {
    Spawned(crate::go::Task<()>),
    Go(crate::go::LocalGoroutine),
}

impl LoopTask {
    fn abort(&self) {
        match self {
            LoopTask::Spawned(task) => task.abort(),
            LoopTask::Go(task) => task.abort(),
        }
    }

    #[cfg(test)]
    fn is_finished(&self) -> bool {
        match self {
            LoopTask::Spawned(task) => task.is_finished(),
            LoopTask::Go(task) => task.is_finished(),
        }
    }
}

const BATCH_IDLE_TIMEOUT: Duration = Duration::from_secs(3 * 60);

impl BatchCommandsWorker {
    /// Queues `request` for the send loop until `deadline`. Its stages report
    /// to `stage_metrics`, its store's observers (client-go
    /// `storeMetrics.batchReqStage`).
    /// Synchronous non-blocking fast path for submitting a batch command when
    /// the bounded queue has capacity, avoiding `tokio::select!` and timer
    /// registration on the send path and keeping `BatchCommandRequest` out of
    /// caller async state machines.
    pub(crate) fn try_submit_with_stage_metrics(
        &self,
        request: impl Into<EncodedBatchCommand>,
        priority: u64,
        forwarded_host: impl Into<String>,
        stage_metrics: &'static BatchRequestStageMetrics,
    ) -> std::result::Result<
        BatchCommandSubmission,
        (Box<BatchCommandEntry>, BatchCommandSubmission),
    > {
        let (entry, submission) = BatchCommandsBuilder::entry_with_stage_metrics(
            request,
            priority,
            forwarded_host,
            stage_metrics,
        );
        if self.dispatcher.cancellation.is_cancelled() {
            entry.fail(|| Error::StringError("batch client closed".to_owned()));
            return Ok(submission);
        }
        match self.sender.try_reserve() {
            Ok(permit) => {
                permit.send(entry);
                Ok(submission)
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(())) => {
                entry.fail(|| Error::StringError("batch client closed".to_owned()));
                Ok(submission)
            }
            Err(tokio::sync::mpsc::error::TrySendError::Full(())) => Err((entry, submission)),
        }
    }

    pub(crate) async fn submit_entry_until(
        &self,
        entry: Box<BatchCommandEntry>,
        submission: BatchCommandSubmission,
        deadline: tokio::time::Instant,
    ) -> Result<BatchCommandSubmission> {
        if self.dispatcher.cancellation.is_cancelled() {
            entry.fail(|| Error::StringError("batch client closed".to_owned()));
            return Ok(submission);
        }
        let reservation = tokio::select! {
            _ = self.dispatcher.cancellation.cancelled() => {
                entry.fail(|| Error::StringError("batch client closed".to_owned()));
                return Ok(submission);
            }
            reservation = crate::go::transport::timeout(
                deadline.saturating_duration_since(tokio::time::Instant::now()), self.sender.reserve()
            ) => reservation,
        };
        match reservation {
            Ok(Ok(permit)) => permit.send(entry),
            Ok(Err(_)) => {
                entry.fail(|| Error::StringError("batch client closed".to_owned()));
            }
            Err(_) => {
                entry.fail(|| Error::GrpcAPI(tonic::Status::deadline_exceeded("wait sendLoop")));
                return Err(Error::GrpcAPI(tonic::Status::deadline_exceeded(
                    "wait sendLoop",
                )));
            }
        }
        Ok(submission)
    }

    #[cfg(test)]
    pub(crate) async fn submit_until(
        &self,
        request: impl Into<EncodedBatchCommand>,
        priority: u64,
        forwarded_host: impl Into<String>,
        deadline: tokio::time::Instant,
        stage_metrics: &'static BatchRequestStageMetrics,
    ) -> Result<BatchCommandSubmission> {
        match self.try_submit_with_stage_metrics(request, priority, forwarded_host, stage_metrics) {
            Ok(submission) => Ok(submission),
            Err((entry, submission)) => self.submit_entry_until(entry, submission, deadline).await,
        }
    }

    #[cfg(test)]
    pub(crate) async fn submit(
        &self,
        request: impl Into<EncodedBatchCommand>,
        priority: u64,
        forwarded_host: impl Into<String>,
    ) -> BatchCommandSubmission {
        let (entry, submission) = BatchCommandsBuilder::entry(request, priority, forwarded_host);
        if self.dispatcher.cancellation.is_cancelled() {
            entry.fail(|| Error::StringError("batch client closed".to_owned()));
            return submission;
        }
        if let Err(error) = self.sender.send(entry).await {
            error
                .0
                .fail(|| Error::StringError("batch client closed".to_owned()));
        }
        submission
    }

    /// Mirrors `batchConn.Close`: subsequent submissions fail, the collector
    /// drains queued entries, and published entries are retired by the shared
    /// dispatcher shutdown path.
    pub(crate) fn close(&self) {
        self.dispatcher.close_now();
    }
}

impl Drop for BatchCommandsWorker {
    fn drop(&mut self) {
        self.dispatcher.close_now();
        self.task.abort();
    }
}

/// Source receive-loop accounting for one protobuf batch response. It is kept
/// separate from transport timing/metrics until the stream lifecycle owns
/// those values as well.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct BatchReceiveSummary {
    pub(crate) delivered: usize,
    pub(crate) cancelled: usize,
    pub(crate) outdated: usize,
    pub(crate) highest_request_id: Option<u64>,
    pub(crate) transport_layer_load: u64,
}

#[derive(Debug)]
struct BatchReceiveError {
    error: Error,
    summary: BatchReceiveSummary,
}

impl std::fmt::Display for BatchReceiveError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.error, formatter)
    }
}

impl std::error::Error for BatchReceiveError {}

enum BatchReceiveLoopExit {
    Stopped,
    Failed(Error),
}

fn duplicate_batch_failure(error: &Error) -> Error {
    match error {
        Error::GrpcAPI(status) => Error::GrpcAPI(status.clone()),
        Error::Connection {
            source,
            address,
            version,
        } => Error::Connection {
            source: Box::new(duplicate_batch_failure(source)),
            address: address.clone(),
            version: *version,
        },
        Error::StringError(message) => Error::StringError(message.clone()),
        error => Error::StringError(error.to_string()),
    }
}

/// client-go's `batchRecvLoop re-create streaming fail` line.
fn log_recreate_streaming_fail(target: &str, forwarded_host: &str, error: &Error) {
    log::info!(
        target = target,
        forwardedHost = forwarded_host,
        error:% = error;
        "batchRecvLoop re-create streaming fail"
    );
}

fn claim_batch_recovery_epoch(epoch: &AtomicU64, observed_epoch: &mut u64) -> bool {
    match epoch.compare_exchange(
        *observed_epoch,
        observed_epoch.wrapping_add(1),
        Ordering::AcqRel,
        Ordering::Acquire,
    ) {
        Ok(_) => {
            *observed_epoch = observed_epoch.wrapping_add(1);
            true
        }
        Err(current) => {
            *observed_epoch = current;
            false
        }
    }
}

#[cfg(test)]
/// Correlates all IDs in one received protobuf batch. Extra responses without
/// IDs are ignored. For a malformed short response, the valid prefix is
/// retired before the missing index is reported, preserving client-go's
/// observable loop order before its receive supervisor recovers the panic.
fn receive_batch_response(
    pending: &BatchPendingResponses,
    response: tikvpb::BatchCommandsResponse,
    target: &str,
) -> std::result::Result<BatchReceiveSummary, BatchReceiveError> {
    receive_batch_response_logged(
        pending,
        response,
        &mut BatchRecvLog {
            target,
            connection_index: 0,
            forwarded_host: "",
            estimated_one_way_delay: Duration::ZERO,
            last_canceled_entry_log_time: None,
        },
        Instant::now(),
    )
}

/// The `logger.With(target, conn, forwardedHost)` of client-go's
/// `batchRecvLoop` and the state its per-response warnings use.
struct BatchRecvLog<'a> {
    target: &'a str,
    connection_index: usize,
    forwarded_host: &'a str,
    estimated_one_way_delay: Duration,
    /// Go `lastCanceledEntryLogTime`: canceled-response lines at most once a
    /// second per receive loop.
    last_canceled_entry_log_time: Option<Instant>,
}

fn receive_batch_response_logged(
    pending: &BatchPendingResponses,
    response: tikvpb::BatchCommandsResponse,
    log_context: &mut BatchRecvLog<'_>,
    response_received_at: Instant,
) -> std::result::Result<BatchReceiveSummary, BatchReceiveError> {
    let target = log_context.target;
    let request_id_count = response.request_ids.len();
    let response_count = response.responses.len();
    let mut responses = response.responses.into_iter();
    let mut summary = BatchReceiveSummary {
        transport_layer_load: response.transport_layer_load,
        ..Default::default()
    };
    let pair_count = request_id_count.min(response_count);
    let deliver_one = |id: u64,
                       entry: Option<super::command::BatchPendingResponse>,
                       resp: tikvpb::batch_commands_response::Response,
                       summary: &mut BatchReceiveSummary,
                       log_context: &mut BatchRecvLog<'_>| {
        summary.highest_request_id = Some(summary.highest_request_id.map_or(id, |max| max.max(id)));
        let cmd_type = BatchCommandResponse::go_cmd_type(resp.cmd.as_ref());
        let disposition = BatchPendingResponses::deliver_entry(
            entry,
            BatchCommandResponse::from_proto(resp),
            response_received_at,
            |telemetry| {
                if let Some(context) = telemetry.client_spans() {
                    context.log(format!(
                        "receive {cmd_type} response with other {response_count} batched requests from {target}"
                    ));
                }
            },
            |telemetry, response| {
                if log_context
                    .last_canceled_entry_log_time
                    .is_some_and(|last| response_received_at.duration_since(last) <= Duration::from_secs(1))
                {
                    return;
                }
                let tikv_details = response
                    .and_then(|response| {
                        super::request::exec_details_v2(response.as_ref())
                            .and_then(|details| details.time_detail_v2.as_ref())
                            .map(crate::error::protobuf_text)
                    })
                    .unwrap_or_default();
                log::warn!(
                    target = log_context.target,
                    conn:% = log_context.connection_index,
                    forwardedHost = log_context.forwarded_host,
                    requestID = id,
                    estimatedOneWayDelay:% = crate::logutil::go_duration(log_context.estimated_one_way_delay),
                    tidbDetails:% = telemetry.progress(response_received_at),
                    tikvDetails:% = tikv_details;
                    "batchRecvLoop receives response for canceled request"
                );
                log_context.last_canceled_entry_log_time = Some(response_received_at);
            },
        );
        match disposition {
            BatchResponseDisposition::Delivered => summary.delivered += 1,
            BatchResponseDisposition::Cancelled => summary.cancelled += 1,
            BatchResponseDisposition::Outdated => {
                // A response for a request already failed by an ambiguous
                // send error.
                log::warn!(
                    target = log_context.target,
                    conn:% = log_context.connection_index,
                    forwardedHost = log_context.forwarded_host,
                    requestID = id,
                    estimatedOneWayDelay:% = crate::logutil::go_duration(log_context.estimated_one_way_delay);
                    "batchRecvLoop receives outdated response"
                );
                summary.outdated += 1
            }
        }
    };

    if pair_count == 1 {
        let id = response.request_ids[0];
        let entry = pending.take_for_connection(log_context.connection_index, id);
        let resp = responses.next().expect("pair_count == 1 implies a response");
        deliver_one(id, entry, resp, &mut summary, log_context);
    } else if pair_count > 1 {
        let taken = pending.take_batch_for_connection(
            log_context.connection_index,
            &response.request_ids[..pair_count],
        );
        for ((&id, entry), resp) in response.request_ids[..pair_count]
            .iter()
            .zip(taken)
            .zip(responses)
        {
            deliver_one(id, entry, resp, &mut summary, log_context);
        }
    }

    if request_id_count > response_count {
        return Err(BatchReceiveError {
            error: Error::InternalError {
                message: format!(
                    "BatchCommands response has {request_id_count} request IDs but only {response_count} responses"
                ),
            },
            summary,
        });
    }
    Ok(summary)
}

#[cfg(test)]
/// Runs the response half of one direct or forwarded batch stream. A stream
/// failure is deliberately isolated to its forwarding host: client-go keeps
/// sibling forwarding streams alive on the same pooled connection.
async fn run_batch_receive_loop<S>(
    mut responses: S,
    pending: Arc<BatchPendingResponses>,
    forwarded_host: String,
    target: &str,
    connection_index: usize,
    progress: Arc<BatchStreamProgress>,
    cancellation: Cancellation,
    transport_layer_load: Arc<AtomicU64>,
    event_listener: Arc<std::sync::RwLock<Option<Arc<dyn ClientEventListener>>>>,
) -> BatchReceiveLoopExit
where
    S: futures::Stream<Item = std::result::Result<tikvpb::BatchCommandsResponse, tonic::Status>>
        + Unpin,
{
    run_batch_receive_loop_generation(
        &mut responses,
        &pending,
        &forwarded_host,
        target,
        connection_index,
        &progress,
        &cancellation,
        &transport_layer_load,
        &event_listener,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_batch_receive_loop_generation<S>(
    responses: &mut S,
    pending: &BatchPendingResponses,
    forwarded_host: &str,
    target: &str,
    connection_index: usize,
    progress: &BatchStreamProgress,
    cancellation: &Cancellation,
    transport_layer_load: &AtomicU64,
    event_listener: &std::sync::RwLock<Option<Arc<dyn ClientEventListener>>>,
) -> BatchReceiveLoopExit
where
    S: futures::Stream<Item = std::result::Result<tikvpb::BatchCommandsResponse, tonic::Status>>
        + Unpin,
{
    use futures::StreamExt;

    // client-go `initBatchCommandsClientMetrics`: the stream's observers
    // and counters, resolved once for its labels.
    let metrics = BatchStreamMetrics::new(target, connection_index, !forwarded_host.is_empty());
    let mut last_canceled_entry_log_time = None;
    // One wait for the stop, kept across the loop's turns: a new one per
    // response would register with the cancellation again each time.
    let cancelled = cancellation.cancelled();
    tokio::pin!(cancelled);
    loop {
        let receive_started = Instant::now();
        let response = tokio::select! {
            biased;
            _ = &mut cancelled => return BatchReceiveLoopExit::Stopped,
            response = responses.next() => response,
        };
        // The moment the response arrived: also when its processing starts
        // and what its requests' receive stage is measured to.
        let received_at = Instant::now();
        let receive_duration = received_at.saturating_duration_since(receive_started);
        metrics.observe_recv_loop_recv(receive_duration);
        if receive_duration > BATCH_RECV_TAIL_LATENCY_THRESHOLD {
            metrics.observe_tail(BatchStreamTailKind::Receive, receive_duration);
        }
        let Some(response) = response else {
            return BatchReceiveLoopExit::Failed(Error::StringError(
                "BatchCommands response stream closed".to_owned(),
            ));
        };
        match response {
            Ok(response) => {
                let mut one_way_delay = Duration::ZERO;
                if response.tikv_send_time_ns != 0 {
                    let tikv_send_time = Duration::from_nanos(response.tikv_send_time_ns);
                    if let Ok(elapsed_since_epoch) =
                        SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)
                    {
                        let estimated_one_way_delay =
                            elapsed_since_epoch.saturating_sub(tikv_send_time);
                        one_way_delay = estimated_one_way_delay;
                        if estimated_one_way_delay > BATCH_RECV_TAIL_LATENCY_THRESHOLD / 2 {
                            metrics.observe_tail(
                                BatchStreamTailKind::TikvSend,
                                estimated_one_way_delay,
                            );
                        }
                    }
                }
                let process_started = received_at;
                if let Some(feedback) = response.health_feedback.as_ref() {
                    if let Some(listener) = event_listener.read().unwrap().clone() {
                        listener.on_health_feedback(feedback);
                    }
                }
                let mut log_context = BatchRecvLog {
                    target,
                    connection_index,
                    forwarded_host,
                    estimated_one_way_delay: one_way_delay,
                    last_canceled_entry_log_time,
                };
                let result = receive_batch_response_logged(pending, response, &mut log_context, received_at);
                last_canceled_entry_log_time = log_context.last_canceled_entry_log_time;
                if let Ok(summary) = &result {
                    if let Some(highest_request_id) = summary.highest_request_id {
                        progress.observe_response_ids(&[highest_request_id]);
                    }
                    // The collection policy ignores this value unless
                    // overload batching is enabled, matching client-go's
                    // conditional use of transport-layer feedback.
                    if summary.transport_layer_load > 0 {
                        transport_layer_load.store(summary.transport_layer_load, Ordering::Release);
                    }
                    metrics.increment(BatchStreamRequestCounter::Outdated, summary.outdated);
                }
                if let Err(error) = result {
                    metrics.increment(BatchStreamRequestCounter::Outdated, error.summary.outdated);
                    // client-go indexes the response slice while iterating
                    // request IDs. A short response therefore panics only
                    // after delivering its valid prefix; the outer receive
                    // supervisor catches that panic and resumes `Recv` on the
                    // same stream without retiring the remaining entries.
                    panic!("{error}");
                }
                metrics.observe_recv_loop_process(process_started.elapsed());
            }
            Err(status) => {
                return BatchReceiveLoopExit::Failed(Error::GrpcAPI(status));
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_batch_receive_loop_recovering_panics<S>(
    mut responses: S,
    pending: Arc<BatchPendingResponses>,
    forwarded_host: String,
    target: &str,
    connection_index: usize,
    progress: Arc<BatchStreamProgress>,
    cancellation: Cancellation,
    transport_layer_load: Arc<AtomicU64>,
    event_listener: Arc<std::sync::RwLock<Option<Arc<dyn ClientEventListener>>>>,
) -> BatchReceiveLoopExit
where
    S: futures::Stream<Item = std::result::Result<tikvpb::BatchCommandsResponse, tonic::Status>>
        + Unpin,
{
    loop {
        let result = AssertUnwindSafe(run_batch_receive_loop_generation(
            &mut responses,
            &pending,
            &forwarded_host,
            target,
            connection_index,
            &progress,
            &cancellation,
            &transport_layer_load,
            &event_listener,
        ))
        .catch_unwind()
        .await;
        match result {
            Ok(stop) => return stop,
            Err(panic) => {
                // client-go's deferred recovery starts another recv loop over
                // the existing stream. Pending requests remain owned by that
                // stream and are retired only by a later response, stream
                // error, explicit close, or caller timeout.
                crate::stats::increment_batch_receive_loop_panic();
                let value = panic
                    .downcast_ref::<&str>()
                    .map(|value| (*value).to_owned())
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_default();
                log::error!(
                    r:% = value,
                    stack:% = std::backtrace::Backtrace::force_capture();
                    "batchRecvLoop"
                );
                log::info!("restart batchRecvLoop");
            }
        }
    }
}

/// Owned bidirectional stream for exactly one forwarding destination on one
/// selected pool channel. Its supervisor resumes receive-loop panics on the
/// same stream and participates in the connection-wide recovery epoch after
/// an actual stream failure.
pub(crate) struct BatchCommandsStream {
    forwarded_host: String,
    target: String,
    /// Shared stream identity (`connection_index`, `progress`, and request
    /// counters) cloned as one `Arc` per published entry.
    stream_labels: Arc<BatchStreamMetricLabels>,
    pending: Arc<BatchPendingResponses>,
    state: Arc<AsyncMutex<BatchStreamState>>,
    outbound_ready: Arc<AtomicBool>,
    ready: Arc<tokio::sync::Notify>,
    cancellation: Cancellation,
    supervisor: LoopTask,
}

struct BatchStreamState {
    outbound: Option<BatchOutbound>,
}

/// Where a stream's published requests go.
pub(crate) enum BatchOutbound {
    /// tonic's request stream, on a channel that opens no raw streams.
    Queue(mpsc::Sender<EncodedBatchCommandsRequest>),
    /// A raw stream being opened: requests published meanwhile wait here and
    /// are written first once it opens, as they wait in tonic's queue.
    Opening(Vec<EncodedBatchCommandsRequest>),
    /// The open raw stream, written directly (client-go `batchSendLoop`'s
    /// `stream.Send`).
    Direct(crate::go::grpc_stream::GrpcWriter),
}

impl BatchOutbound {
    /// Sends `request`, or hands it back when the stream is gone.
    async fn send(
        &mut self,
        request: EncodedBatchCommandsRequest,
    ) -> std::result::Result<(), EncodedBatchCommandsRequest> {
        match self {
            Self::Queue(outbound) => match outbound.try_send(request) {
                Ok(()) => Ok(()),
                Err(mpsc::error::TrySendError::Full(request)) => {
                    outbound.send(request).await.map_err(|err| err.0)
                }
                Err(mpsc::error::TrySendError::Closed(request)) => Err(request),
            },
            Self::Opening(waiting) => {
                waiting.push(request);
                Ok(())
            }
            Self::Direct(writer) => match writer.write(&request).await {
                Ok(()) => Ok(()),
                Err(status) => {
                    log::debug!(error:% = status; "BatchCommands stream write failed");
                    Err(request)
                }
            },
        }
    }
}

/// A stream's responses: tonic's decoder, or a raw stream's reader.
pub(crate) enum BatchResponses {
    Tonic(tonic::codec::Streaming<tikvpb::BatchCommandsResponse>),
    Direct(crate::go::grpc_stream::GrpcReader<tikvpb::BatchCommandsResponse>),
}

impl futures::Stream for BatchResponses {
    type Item = std::result::Result<tikvpb::BatchCommandsResponse, tonic::Status>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        match self.get_mut() {
            Self::Tonic(responses) => std::pin::Pin::new(responses).poll_next(cx),
            Self::Direct(responses) => std::pin::Pin::new(responses).poll_next(cx),
        }
    }
}

/// Takes the failed stream out of service and answers the IDs of the requests
/// still waiting for it to open.
async fn begin_batch_recovery(
    reconnect_gate: Arc<AsyncMutex<()>>,
    state: &AsyncMutex<BatchStreamState>,
    outbound_ready: &AtomicBool,
    ready: &tokio::sync::Notify,
) -> (tokio::sync::OwnedMutexGuard<()>, Vec<u64>) {
    // client-go's lockForRecreate first excludes batchSendLoop and only then
    // makes the stream unavailable. Clearing `outbound` before this gate can
    // make a finite-limit sender wait for readiness while it holds the same
    // gate, preventing recovery forever.
    let reconnect_guard = reconnect_gate.lock_owned().await;
    let unsent = match state.lock().await.outbound.take() {
        Some(BatchOutbound::Opening(waiting)) => waiting.into_iter().flat_map(|request| request.request_ids).collect(),
        _ => Vec::new(),
    };
    outbound_ready.store(false, Ordering::Release);
    ready.notify_waiters();
    (reconnect_guard, unsent)
}

/// A stream's opening: on a raw stream, its writer too.
type BatchOpenFuture = futures::future::BoxFuture<
    'static,
    Result<(Option<crate::go::grpc_stream::GrpcWriter>, BatchResponses)>,
>;

impl BatchCommandsStream {
    pub(crate) fn open_on(
        client: &KvRpcClient,
        connection_index: usize,
        forwarded_host: impl Into<String>,
        pending: Arc<BatchPendingResponses>,
        queue_capacity: usize,
        cancellation: Cancellation,
        reconnect_gate: Arc<AsyncMutex<()>>,
        connection_epoch: Arc<AtomicU64>,
        transport_layer_load: Arc<AtomicU64>,
        event_listener: Arc<std::sync::RwLock<Option<Arc<dyn ClientEventListener>>>>,
    ) -> Result<Self> {
        assert_ne!(
            queue_capacity, 0,
            "batch stream queue capacity must be nonzero"
        );
        let forwarded_host = forwarded_host.into();
        let target = client.batch_metric_target();
        let progress = Arc::new(BatchStreamProgress::default());
        let (outbound, responses) =
            Self::start_generation(client, connection_index, &forwarded_host, queue_capacity);
        let state = Arc::new(AsyncMutex::new(BatchStreamState {
            outbound: Some(outbound),
        }));
        let outbound_ready = Arc::new(AtomicBool::new(true));
        let ready = Arc::new(tokio::sync::Notify::new());
        // The receive loop runs beside its connection (a goroutine on the
        // dialing thread, [`crate::go::LocalExecutor`]).
        let supervise = Self::supervise(
            client.clone(),
            connection_index,
            progress.clone(),
            pending.clone(),
            forwarded_host.clone(),
            queue_capacity,
            state.clone(),
            outbound_ready.clone(),
            ready.clone(),
            reconnect_gate.clone(),
            cancellation.clone(),
            connection_epoch,
            transport_layer_load,
            event_listener,
            responses,
        );
        let supervisor = match crate::go::go_transport(supervise) {
            Ok(task) => LoopTask::Go(task),
            Err(supervise) => LoopTask::Spawned(crate::go::spawn(supervise)),
        };
        let stream_labels = Arc::new(BatchStreamMetricLabels {
            connection_index,
            progress,
            metrics: Arc::new(BatchStreamMetrics::new(
                &target,
                connection_index,
                !forwarded_host.is_empty(),
            )),
        });
        Ok(Self {
            forwarded_host,
            target,
            stream_labels,
            pending,
            state,
            outbound_ready,
            ready,
            cancellation,
            supervisor,
        })
    }

    fn start_generation(
        client: &KvRpcClient,
        connection_index: usize,
        forwarded_host: &str,
        queue_capacity: usize,
    ) -> (BatchOutbound, BatchOpenFuture) {
        if let Some(open) = client.open_raw_batch_commands_on(connection_index, forwarded_host) {
            let opening = async move {
                let (writer, reader) = open.await?;
                Ok((Some(writer), BatchResponses::Direct(reader)))
            }
            .boxed();
            return (BatchOutbound::Opening(Vec::new()), opening);
        }
        let (outbound, inbound) = mpsc::channel(queue_capacity);
        let requests = futures::stream::unfold(inbound, |mut inbound| async move {
            inbound.recv().await.map(|request: EncodedBatchCommandsRequest| (request, inbound))
        });
        let client = client.clone();
        let forwarded_host = forwarded_host.to_owned();
        let responses = async move {
            client
                .open_encoded_batch_commands_on(connection_index, &forwarded_host, requests)
                .await
                .map(|responses| (None, BatchResponses::Tonic(responses)))
        }
        .boxed();
        (BatchOutbound::Queue(outbound), responses)
    }

    /// A raw stream opened: the requests published while it opened are
    /// written first, in order, under the state lock (publishers wait), then
    /// the writer takes their place.
    async fn start_writing(
        state: &AsyncMutex<BatchStreamState>,
        mut writer: crate::go::grpc_stream::GrpcWriter,
    ) -> Result<()> {
        let mut state = state.lock().await;
        let waiting = match state.outbound.take() {
            Some(BatchOutbound::Opening(waiting)) => waiting,
            other => {
                state.outbound = other;
                Vec::new()
            }
        };
        let mut waiting = waiting.into_iter();
        while let Some(request) = waiting.next() {
            if let Err(status) = writer.write(&request).await {
                // The recovery fails the unsent requests with the stream.
                state.outbound = Some(BatchOutbound::Opening(std::iter::once(request).chain(waiting).collect()));
                return Err(status.into());
            }
        }
        state.outbound = Some(BatchOutbound::Direct(writer));
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn supervise(
        client: KvRpcClient,
        connection_index: usize,
        progress: Arc<BatchStreamProgress>,
        pending: Arc<BatchPendingResponses>,
        forwarded_host: String,
        queue_capacity: usize,
        state: Arc<AsyncMutex<BatchStreamState>>,
        outbound_ready: Arc<AtomicBool>,
        ready: Arc<tokio::sync::Notify>,
        reconnect_gate: Arc<AsyncMutex<()>>,
        cancellation: Cancellation,
        connection_epoch: Arc<AtomicU64>,
        transport_layer_load: Arc<AtomicU64>,
        event_listener: Arc<std::sync::RwLock<Option<Arc<dyn ClientEventListener>>>>,
        mut opening: BatchOpenFuture,
    ) {
        let target = client.batch_metric_target();
        let mut observed_epoch = connection_epoch.load(Ordering::Acquire);
        loop {
            let failure = match opening.await {
                Ok((Some(writer), responses)) => match Self::start_writing(&state, writer).await {
                    Ok(()) => match run_batch_receive_loop_recovering_panics(
                        responses,
                        pending.clone(),
                        forwarded_host.clone(),
                        &target,
                        connection_index,
                        progress.clone(),
                        cancellation.clone(),
                        transport_layer_load.clone(),
                        event_listener.clone(),
                    )
                    .await
                    {
                        BatchReceiveLoopExit::Stopped => return,
                        BatchReceiveLoopExit::Failed(error) => error,
                    },
                    Err(error) => error,
                },
                Ok((None, responses)) => {
                    match run_batch_receive_loop_recovering_panics(
                        responses,
                        pending.clone(),
                        forwarded_host.clone(),
                        &target,
                        connection_index,
                        progress.clone(),
                        cancellation.clone(),
                        transport_layer_load.clone(),
                        event_listener.clone(),
                    )
                    .await
                    {
                        BatchReceiveLoopExit::Stopped => return,
                        BatchReceiveLoopExit::Failed(error) => error,
                    }
                }
                Err(error) => error,
            };
            log::debug!(
                target:% = target,
                conn:% = connection_index,
                forwardedHost = forwarded_host.as_str(),
                error:% = failure;
                "batchRecvLoop fails when receiving, needs to reconnect"
            );
            client.mark_connection_transient_failure(connection_index);

            // client-go advances one epoch per pooled connection, so sibling
            // direct/forwarded streams cannot simultaneously run independent
            // transport retry loops. They still each reopen their own stream
            // once the shared channel is available.
            let (_reconnect_guard, unsent) = begin_batch_recovery(
                reconnect_gate.clone(),
                &state,
                &outbound_ready,
                &ready,
            )
            .await;
            let unavailable_started = Instant::now();

            let recovery_leader =
                claim_batch_recovery_epoch(&connection_epoch, &mut observed_epoch);
            if !recovery_leader {
                // Another direct/forwarded stream already advanced this
                // pooled connection's epoch. client-go recreates this sibling
                // stream once without retiring its pending requests or
                // running a second transport backoff loop.
                if cancellation.is_cancelled() {
                    return;
                }
                // Requests that never reached the stream are client-go's
                // failed `Send`s (`failRequestsByIDs`).
                pending.fail_ids(&unsent, || duplicate_batch_failure(&failure));
                // client-go `streamClient.recreate`: a new stream on the
                // same connection, opened without waiting for TiKV; an open
                // that fails surfaces as this stream's next receive error.
                let (outbound, reopen) = Self::start_generation(
                    &client,
                    connection_index,
                    &forwarded_host,
                    queue_capacity,
                );
                state.lock().await.outbound = Some(outbound);
                outbound_ready.store(true, Ordering::Release);
                ready.notify_waiters();
                progress.reset();
                observe_batch_client_unavailable(unavailable_started.elapsed());
                opening = reopen;
                continue;
            }

            pending.fail_for_host_on_connection(connection_index, &forwarded_host, || duplicate_batch_failure(&failure));
            let mut backoffer = RetryBackoffer::new(cancellation.child(), i32::MAX as u64);
            loop {
                if cancellation.is_cancelled() {
                    return;
                }
                // client-go `recreateStreamingClientOnce`: wait for the
                // connection to be ready, then recreate the stream.
                let establish_started = Instant::now();
                let ready_result = client
                    .wait_conn_ready(connection_index, TIKV_DIAL_TIMEOUT)
                    .await;
                observe_batch_client_wait_establish(establish_started.elapsed());
                match ready_result {
                    Ok(()) => {
                        let (outbound, reopen) = Self::start_generation(
                            &client,
                            connection_index,
                            &forwarded_host,
                            queue_capacity,
                        );
                        state.lock().await.outbound = Some(outbound);
                        outbound_ready.store(true, Ordering::Release);
                        ready.notify_waiters();
                        log::info!(
                            target:% = target,
                            forwardedHost = forwarded_host.as_str();
                            "batchRecvLoop re-create streaming success"
                        );
                        progress.reset();
                        opening = reopen;
                        observe_batch_client_unavailable(unavailable_started.elapsed());
                        break;
                    }
                    Err(error) => {
                        log_recreate_streaming_fail(&target, &forwarded_host, &error);
                        if backoffer
                            .backoff(BO_TIKV_RPC, error.to_string())
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                }
            }
        }
    }

    pub(crate) async fn publish(
        &self,
        group: BatchCommandGroup,
        fast_fail_when_unavailable: bool,
    ) -> Result<()> {
        assert_eq!(
            group.forwarded_host, self.forwarded_host,
            "BatchCommands group must use its matching forwarding stream"
        );
        loop {
            let mut state = match self.state.try_lock() {
                Ok(guard) => guard,
                Err(_) => self.state.lock().await,
            };
            if self.cancellation.is_cancelled() {
                drop(state);
                group.fail(|| Error::StringError("batch client closed".to_owned()));
                return Err(Error::StringError("batch client closed".to_owned()));
            }
            if let Some(outbound) = state.outbound.as_mut() {
                // Holding the state lock across `send` prevents a receive
                // failure from retiring the old generation between request-ID
                // publication and the outbound handoff.
                return group
                    .publish_with_labels(
                        &self.pending,
                        outbound,
                        &self.target,
                        &self.stream_labels,
                    )
                    .await;
            }
            drop(state);
            if fast_fail_when_unavailable {
                crate::stats::increment_no_available_batch_connection();
                group.fail(|| Error::StringError("no available connections".to_owned()));
                return Err(Error::StringError("no available connections".to_owned()));
            }
            tokio::select! {
                _ = self.ready.notified() => {}
                _ = self.cancellation.cancelled() => {
                    group.fail(|| Error::StringError("batch client closed".to_owned()));
                    return Err(Error::StringError("batch client closed".to_owned()));
                }
            }
        }
    }
}

impl Drop for BatchCommandsStream {
    fn drop(&mut self) {
        self.cancellation.cancel();
        self.supervisor.abort();
    }
}

/// Source batch-connection coordinator. A flush scans pool slots in source
/// round-robin order, then all direct and forwarded groups selected for one
/// slot reuse distinct streams on that slot. It owns adaptive wait,
/// connection-local concurrency admission, and stream recreation.
#[allow(dead_code)]
pub(crate) struct BatchCommandsDispatcher {
    client: KvRpcClient,
    pending: Arc<BatchPendingResponses>,
    builder: Mutex<BatchCommandsBuilder>,
    streams: AsyncMutex<HashMap<usize, HashMap<String, Arc<BatchCommandsStream>>>>,
    direct_streams: Vec<ArcSwapOption<BatchCommandsStream>>,
    has_forwarded_streams: AtomicBool,
    reconnect_gates_fast: Vec<Arc<AsyncMutex<()>>>,
    connection_epochs_fast: Vec<Arc<AtomicU64>>,
    reconnect_gates: Mutex<HashMap<usize, Arc<AsyncMutex<()>>>>,
    connection_epochs: Mutex<HashMap<usize, Arc<AtomicU64>>>,
    queue_capacity: usize,
    max_concurrency_request_limit: usize,
    cancellation: Cancellation,
    transport_layer_load: Arc<AtomicU64>,
    /// client-go `batchConn.metrics`: the send-loop observers of the
    /// connection's target.
    conn_metrics: ArcSwapOption<BatchConnMetrics>,
    #[cfg(test)]
    panic_next_send_loop: AtomicBool,
    #[cfg(test)]
    panic_after_collect: AtomicBool,
}

#[allow(dead_code)]
impl BatchCommandsDispatcher {
    /// Creates the per-store batch dispatcher only when client-go would
    /// enable batching for the configured `max-batch-size`.
    pub(crate) fn from_config(
        client: KvRpcClient,
        config: &crate::config::TiKvClient,
    ) -> Option<Self> {
        let queue_capacity = usize::try_from(config.max_batch_size).ok()?;
        (queue_capacity != 0).then(|| {
            Self::new_with_concurrency(
                client,
                queue_capacity,
                usize::try_from(config.max_concurrency_request_limit).unwrap_or(usize::MAX),
            )
        })
    }

    /// Starts the source-style queue worker. The worker is intentionally
    /// constructed from an `Arc` so its task and callers share exactly one
    /// dispatcher/stream registry.
    pub(crate) fn spawn_worker(
        self: Arc<Self>,
        config: &crate::config::TiKvClient,
    ) -> BatchCommandsWorker {
        self.spawn_worker_with_idle_timeout(config, BATCH_IDLE_TIMEOUT, false, None)
    }

    /// [`Self::spawn_worker`] whose send loop is a goroutine on the caller's
    /// thread, beside the connections that thread's runtime drives: callers
    /// on other threads wake it as a goroutine is woken.
    pub(crate) fn spawn_local_worker(
        self: Arc<Self>,
        config: &crate::config::TiKvClient,
        queue: Option<BatchQueue>,
    ) -> BatchCommandsWorker {
        self.spawn_worker_with_idle_timeout(config, BATCH_IDLE_TIMEOUT, true, queue)
    }

    fn spawn_worker_with_idle_timeout(
        self: Arc<Self>,
        config: &crate::config::TiKvClient,
        idle_timeout: Duration,
        local: bool,
        queue: Option<BatchQueue>,
    ) -> BatchCommandsWorker {
        let queue = queue.unwrap_or_else(|| BatchQueue::new(config));
        queue.loops.fetch_add(1, Ordering::AcqRel);
        let sender = queue.sender.clone();
        let config = config.clone();
        let transport_layer_load = self.transport_layer_load.clone();
        let dispatcher = self.clone();
        let send_loop = async move {
            // These are connection-owned in client-go. Keeping them outside
            // the caught generation preserves already-collected entries and
            // the latest-arrival boundary if the send loop panics.
            let mut collector = BatchRequestCollector::new();
            let mut collected = BatchCommandsBuilder::new();
            // client-go owns this timer at the batch-connection level. It is
            // reset as soon as a head request is accepted and is not reset by
            // either a completed send or send-loop panic recovery.
            // client-go resets `idleDetect` on every head. The deadline
            // follows each head; the timer is re-armed only when it fires
            // early, so a busy loop never touches the timer wheel.
            let mut idle_deadline = tokio::time::Instant::now() + idle_timeout;
            loop {
                let generation = AssertUnwindSafe(async {
                    #[cfg(test)]
                    if dispatcher
                        .panic_next_send_loop
                        .swap(false, Ordering::AcqRel)
                    {
                        panic!("source batch-send-loop panic injection");
                    }
                    let mut policy = BatchCollectionPolicy::from_config(&config);
                    let initial_inspect_age = Duration::from_nanos(
                        rand::rng().random_range(
                            0..u64::try_from(BATCH_REQUEST_INSPECT_INTERVAL.as_nanos())
                                .expect("batch inspection interval fits u64 nanoseconds"),
                        ),
                    );
                    let mut next_pending_inspect_at =
                        inspection::first_deadline(Instant::now(), initial_inspect_age);
                    let mut idle_sleep = crate::go::transport::sleep_until(idle_deadline);
                    // One wait for the close, kept across the loop's turns
                    // (each of its exits returns): a new one per turn would
                    // register with the cancellation again each time.
                    let cancelled = dispatcher.cancellation.cancelled();
                    tokio::pin!(cancelled);
                    loop {
                        collected.reset();
                        let send_loop_started = Instant::now();
                        let mut idle = false;
                        // One loop collects at a time; a closed pool's loop
                        // stops waiting for its turn.
                        let receiver = tokio::select! {
                            biased;
                            _ = &mut cancelled => None,
                            receiver = queue.receiver.lock() => Some(receiver),
                        };
                        let Some(mut receiver) = receiver else {
                            dispatcher.inspect_pending_requests(Instant::now());
                            collected
                                .cancel(|| Error::StringError("batch client closed".to_owned()));
                            if queue.loops.fetch_sub(1, Ordering::AcqRel) == 1 {
                                let mut receiver = queue.receiver.lock().await;
                                while let Ok(entry) = receiver.try_recv() {
                                    entry.fail(|| Error::StringError("batch client closed".to_owned()));
                                }
                            }
                            return;
                        };
                        let head = if dispatcher.cancellation.is_cancelled() {
                            None
                        } else if let Ok(head) = receiver.try_recv() {
                            Some(head)
                        } else {
                            tokio::select! {
                                _ = &mut cancelled => None,
                                _ = &mut idle_sleep => {
                                    if tokio::time::Instant::now() < idle_deadline {
                                        idle_sleep = crate::go::transport::sleep_until(idle_deadline);
                                        continue;
                                    }
                                    idle = true;
                                    None
                                }
                                head = receiver.recv() => head,
                            }
                        };
                        let Some(head) = head else {
                            // client-go inspects pending published entries before a
                            // closed or idle batch-send loop exits. Those entries may
                            // still be waiting in a live stream even though no new
                            // candidate was collected.
                            dispatcher.inspect_pending_requests(Instant::now());
                            if idle {
                                // client-go's batch loop marks its pool idle, then
                                // the next request recycles it. Closing this shared
                                // pool state makes the next Rust dispatch take the
                                // existing connection-error retry/replacement path.
                                let recycle_started = Instant::now();
                                dispatcher.client.mark_idle();
                                KvClient::close(&dispatcher.client);
                                dispatcher.close_now();
                                observe_batch_client_recycle(recycle_started.elapsed());
                            }
                            collected
                                .cancel(|| Error::StringError("batch client closed".to_owned()));
                            // The last loop fails what is left; another
                            // home's loop still serves the queue.
                            if queue.loops.fetch_sub(1, Ordering::AcqRel) == 1 {
                                while let Ok(entry) = receiver.try_recv() {
                                    entry.fail(|| Error::StringError("batch client closed".to_owned()));
                                }
                            }
                            return;
                        };
                        collector
                            .collect_head_with_policy(
                                &mut *receiver,
                                &mut collected,
                                &mut policy,
                                transport_layer_load.load(Ordering::Acquire),
                                head,
                            )
                            .await;
                        #[cfg(test)]
                        if dispatcher.panic_after_collect.swap(false, Ordering::AcqRel) {
                            panic!("source batch-send-loop post-collect panic injection");
                        }
                        let metrics = dispatcher.conn_metrics();
                        let head_received_at =
                            collector.last_head_received_at.unwrap_or(send_loop_started);
                        // `head_received_at + idle_timeout` on Tokio's clock.
                        idle_deadline = tokio::time::Instant::now()
                            + idle_timeout.saturating_sub(head_received_at.elapsed());
                        metrics.observe_pending_requests(receiver.len() + collected.len());
                        // The next loop collects while this one sends.
                        drop(receiver);
                        metrics.observe_best_batch_size(policy.average_batch_wait_size);
                        metrics.observe_head_arrival_interval(
                            collector.last_head_arrival_interval.unwrap_or_default(),
                        );
                        metrics.observe_send_loop_wait_head(
                            head_received_at.saturating_duration_since(send_loop_started),
                        );
                        metrics.observe_send_loop_wait_more(send_loop_started.elapsed());
                        if collector.last_waited_for_overload {
                            crate::stats::increment_batch_wait_overload();
                        }
                        if let Some(extra) = collector.last_extra_fetched {
                            metrics.observe_more_requests(extra);
                        }
                        let _ = dispatcher.flush_collected(&mut collected.entries).await;
                        let now = Instant::now();
                        metrics.observe_send_loop_send(
                            now.saturating_duration_since(send_loop_started),
                        );
                        let send_tail = now.saturating_duration_since(head_received_at);
                        if send_tail > BATCH_SEND_TAIL_LATENCY_THRESHOLD {
                            metrics.observe_send_tail(send_tail);
                        }
                        if now >= next_pending_inspect_at {
                            dispatcher.inspect_pending_requests(now);
                            next_pending_inspect_at = now + BATCH_REQUEST_INSPECT_INTERVAL;
                        }
                    }
                })
                .catch_unwind()
                .await;
                if generation.is_ok() {
                    return;
                }
                crate::stats::increment_batch_send_loop_panic();
            }
        };
        let task = if local || crate::go::transport::shared().is_some() {
            match crate::go::go_transport(send_loop) {
                Ok(task) => LoopTask::Go(task),
                Err(send_loop) => LoopTask::Spawned(crate::go::spawn(send_loop)),
            }
        } else {
            LoopTask::Spawned(crate::go::spawn(send_loop))
        };
        BatchCommandsWorker {
            sender,
            task,
            dispatcher: self,
        }
    }

    pub(crate) fn new(client: KvRpcClient, queue_capacity: usize) -> Self {
        Self::new_with_concurrency(client, queue_capacity, usize::MAX)
    }

    pub(crate) fn new_with_concurrency(
        client: KvRpcClient,
        queue_capacity: usize,
        max_concurrency_request_limit: usize,
    ) -> Self {
        assert_ne!(
            queue_capacity, 0,
            "batch stream queue capacity must be nonzero"
        );
        let conn_count = client.batch_connection_count();
        let direct_streams = (0..conn_count).map(|_| ArcSwapOption::empty()).collect();
        let reconnect_gates_fast = (0..conn_count)
            .map(|_| Arc::new(AsyncMutex::new(())))
            .collect();
        let connection_epochs_fast = (0..conn_count)
            .map(|_| Arc::new(AtomicU64::new(0)))
            .collect();
        Self {
            client,
            pending: Arc::new(BatchPendingResponses::with_connections(conn_count)),
            builder: Mutex::new(BatchCommandsBuilder::new()),
            streams: AsyncMutex::new(HashMap::new()),
            direct_streams,
            has_forwarded_streams: AtomicBool::new(false),
            reconnect_gates_fast,
            connection_epochs_fast,
            reconnect_gates: Mutex::new(HashMap::new()),
            connection_epochs: Mutex::new(HashMap::new()),
            queue_capacity,
            max_concurrency_request_limit,
            cancellation: Cancellation::default(),
            transport_layer_load: Arc::new(AtomicU64::new(0)),
            conn_metrics: ArcSwapOption::empty(),
            #[cfg(test)]
            panic_next_send_loop: AtomicBool::new(false),
            #[cfg(test)]
            panic_after_collect: AtomicBool::new(false),
        }
    }

    /// The send-loop observers of the connection's current metric target.
    fn conn_metrics(&self) -> Arc<BatchConnMetrics> {
        if let Some(metrics) = self.conn_metrics.load_full() {
            if self.client.batch_metric_target_eq(metrics.target()) {
                return metrics;
            }
        }
        let target = self.client.batch_metric_target();
        let metrics = Arc::new(BatchConnMetrics::new(target));
        self.conn_metrics.store(Some(Arc::clone(&metrics)));
        metrics
    }

    pub(crate) fn enqueue(
        &self,
        request: impl Into<EncodedBatchCommand>,
        priority: u64,
        forwarded_host: impl Into<String>,
    ) -> BatchCommandSubmission {
        self.builder
            .lock()
            .unwrap()
            .push(request, priority, forwarded_host)
    }

    /// Builds and publishes at most the source normal-priority limit, while
    /// still admitting every queued high-priority entry. Returns the number
    /// of individual RPCs selected into this flush.
    pub(crate) async fn flush(&self) -> Result<usize> {
        if self.cancellation.is_cancelled() {
            return Err(Error::StringError("batch client closed".to_owned()));
        }
        let has_high_priority_task = self.builder.lock().unwrap().has_high_priority_task();
        self.flush_with_high_priority(has_high_priority_task).await
    }

    async fn flush_collected(
        &self,
        collected: &mut PriorityQueue<Box<BatchCommandEntry>>,
    ) -> Result<usize> {
        if self.cancellation.is_cancelled() {
            return Err(Error::StringError("batch client closed".to_owned()));
        }
        let has_high_priority_task = {
            let mut builder = self.builder.lock().unwrap();
            if builder.entries.is_empty() {
                std::mem::swap(&mut builder.entries, collected);
            } else {
                for entry in collected.take(collected.len()) {
                    builder.entries.push(entry);
                }
            }
            builder.has_high_priority_task()
        };
        self.flush_with_high_priority(has_high_priority_task).await
    }

    async fn flush_with_high_priority(&self, has_high_priority_task: bool) -> Result<usize> {
        let Some((connection_index, normal_limit, _send_guard)) = self
            .select_connection_for_send(has_high_priority_task)
            .await
        else {
            crate::stats::increment_no_available_batch_connection();
            if self.max_concurrency_request_limit == i64::MAX as usize {
                self.builder
                    .lock()
                    .unwrap()
                    .cancel(|| Error::StringError("no available connections".to_owned()));
            }
            // With an explicit finite limit client-go leaves the candidates
            // queued until another head wakes the send loop (or callers time
            // out). The legacy/default limit fails them immediately above.
            return Ok(0);
        };
        let (direct, forwarded) = self.builder.lock().unwrap().build_with_limit(normal_limit);
        let fast_fail_when_unavailable = self.max_concurrency_request_limit == i64::MAX as usize;

        // Fast path: single direct (unforwarded) group on an already-opened stream.
        if forwarded.is_empty() {
            let Some(group) = direct else {
                return Ok(0);
            };
            let group_len = group.len();
            if let Some(stream) = self
                .direct_streams
                .get(connection_index)
                .and_then(|slot| slot.load_full())
            {
                let result = stream.publish(group, fast_fail_when_unavailable).await;
                return match result {
                    Ok(()) => {
                        self.conn_metrics().observe_batch_size(group_len);
                        Ok(group_len)
                    }
                    Err(error) => Err(error),
                };
            }
            let reconnect_gate = self.reconnect_gate(connection_index);
            let stream = {
                let mut streams = self.streams.lock().await;
                let entry = streams
                    .entry(connection_index)
                    .or_default()
                    .entry(String::new());
                match entry {
                    std::collections::hash_map::Entry::Occupied(entry) => {
                        Arc::clone(entry.get())
                    }
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        match BatchCommandsStream::open_on(
                            &self.client,
                            connection_index,
                            String::new(),
                            self.pending.clone(),
                            self.queue_capacity,
                            self.cancellation.child(),
                            reconnect_gate,
                            self.connection_epoch(connection_index),
                            self.transport_layer_load.clone(),
                            self.client.event_listener(),
                        ) {
                            Ok(stream) => {
                                let stream = Arc::new(stream);
                                if let Some(slot) = self.direct_streams.get(connection_index) {
                                    slot.store(Some(Arc::clone(&stream)));
                                }
                                entry.insert(Arc::clone(&stream));
                                stream
                            }
                            Err(error) => {
                                let message = error.to_string();
                                group.fail(|| Error::StringError(message.clone()));
                                return Err(error);
                            }
                        }
                    }
                }
            };
            return match stream.publish(group, fast_fail_when_unavailable).await {
                Ok(()) => {
                    self.conn_metrics().observe_batch_size(group_len);
                    Ok(group_len)
                }
                Err(error) => Err(error),
            };
        }

        let groups = direct
            .into_iter()
            .chain(forwarded.into_values())
            .collect::<Vec<_>>();
        if groups.is_empty() {
            return Ok(0);
        }
        let reconnect_gate = self.reconnect_gate(connection_index);
        let mut published = 0;
        let mut first_error = None;

        for group in groups {
            let group_len = group.len();
            let forwarded_host = group.forwarded_host.clone();
            let is_direct = forwarded_host.is_empty();
            let stream_res = {
                let mut streams = self.streams.lock().await;
                match streams
                    .entry(connection_index)
                    .or_default()
                    .entry(forwarded_host.clone())
                {
                    std::collections::hash_map::Entry::Occupied(entry) => Ok(Arc::clone(entry.get())),
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        match BatchCommandsStream::open_on(
                            &self.client,
                            connection_index,
                            forwarded_host,
                            self.pending.clone(),
                            self.queue_capacity,
                            self.cancellation.child(),
                            reconnect_gate.clone(),
                            self.connection_epoch(connection_index),
                            self.transport_layer_load.clone(),
                            self.client.event_listener(),
                        ) {
                            Ok(stream) => {
                                let stream = Arc::new(stream);
                                if is_direct {
                                    if let Some(slot) = self.direct_streams.get(connection_index) {
                                        slot.store(Some(Arc::clone(&stream)));
                                    }
                                } else {
                                    self.has_forwarded_streams.store(true, Ordering::Release);
                                }
                                entry.insert(Arc::clone(&stream));
                                Ok(stream)
                            }
                            Err(error) => Err(error),
                        }
                    }
                }
            };
            let result = match stream_res {
                Ok(stream) => stream.publish(group, fast_fail_when_unavailable).await,
                Err(error) => {
                    let message = error.to_string();
                    group.fail(|| Error::StringError(message.clone()));
                    Err(error)
                }
            };
            match result {
                Ok(()) => published += group_len,
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
        }
        if published != 0 {
            self.conn_metrics().observe_batch_size(published);
        }
        first_error.map_or(Ok(published), Err)
    }

    fn reconnect_gate(&self, connection_index: usize) -> Arc<AsyncMutex<()>> {
        if let Some(gate) = self.reconnect_gates_fast.get(connection_index) {
            return Arc::clone(gate);
        }
        self.reconnect_gates
            .lock()
            .unwrap()
            .entry(connection_index)
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }

    fn connection_epoch(&self, connection_index: usize) -> Arc<AtomicU64> {
        if let Some(epoch) = self.connection_epochs_fast.get(connection_index) {
            return Arc::clone(epoch);
        }
        self.connection_epochs
            .lock()
            .unwrap()
            .entry(connection_index)
            .or_insert_with(|| Arc::new(AtomicU64::new(0)))
            .clone()
    }

    async fn connection_streams_ready(&self, connection_index: usize) -> bool {
        if !self.has_forwarded_streams.load(Ordering::Acquire) {
            if let Some(slot) = self.direct_streams.get(connection_index) {
                return slot
                    .load()
                    .as_deref()
                    .is_none_or(|stream| stream.outbound_ready.load(Ordering::Acquire));
            }
        }
        let streams = self.streams.lock().await;
        let Some(streams) = streams.get(&connection_index) else {
            return true;
        };
        for stream in streams.values() {
            if !stream.outbound_ready.load(Ordering::Acquire) {
                return false;
            }
        }
        true
    }

    async fn select_connection_for_send(
        &self,
        has_high_priority_task: bool,
    ) -> Option<(usize, usize, tokio::sync::OwnedMutexGuard<()>)> {
        for _ in 0..self.client.batch_connection_count() {
            let connection_index = self.client.next_batch_connection_index();
            let available = self
                .max_concurrency_request_limit
                .saturating_sub(self.pending.len_for_connection(connection_index));
            if !has_high_priority_task && available == 0 {
                continue;
            }
            let Ok(send_guard) = self.reconnect_gate(connection_index).try_lock_owned() else {
                continue;
            };
            if self.connection_streams_ready(connection_index).await {
                return Some((connection_index, available, send_guard));
            }
        }
        None
    }

    /// Stops stream tasks and rejects future flushes. Unlike a recoverable
    /// per-stream failure, explicit source-pool close retires both queued and
    /// published work because all channels have been shut down.
    pub(crate) async fn close(&self) {
        self.close_now();
        for slot in &self.direct_streams {
            slot.store(None);
        }
        self.has_forwarded_streams.store(false, Ordering::Release);
        self.streams.lock().await.clear();
    }

    fn close_now(&self) {
        self.cancellation.cancel();
        self.builder
            .lock()
            .unwrap()
            .cancel(|| Error::StringError("batch client closed".to_owned()));
        self.pending
            .fail_all(|| Error::StringError("batch client closed".to_owned()));
    }

    /// client-go `batchConn.inspectPendingRequests`: one
    /// `logPendingBatchRequests` line per pooled `batchCommandsClient`.
    fn inspect_pending_requests(&self, now: Instant) {
        let target = self.client.batch_metric_target();
        for (connection_index, stats) in self.pending.inspect(now) {
            let (Some(oldest_id), Some(oldest_wait)) = (stats.oldest_id, stats.oldest_wait) else {
                continue;
            };
            log::warn!(
                target:% = target,
                conn:% = connection_index,
                requestID = oldest_id,
                waitTime:% = crate::logutil::go_duration(oldest_wait),
                canceled = stats.oldest_canceled,
                progress:% = stats.oldest_progress,
                receivedByTiKV = stats.oldest_received_by_tikv,
                slowCount = stats.slow_count,
                slowUnconfirmedCount = stats.slow_unconfirmed_count,
                hangingCount = stats.hanging_count,
                hangingUnconfirmedCount = stats.hanging_unconfirmed_count;
                "batchRecvLoop detects slow pending request"
            );
        }
    }
}

/// Source-compatible batch selector. IDs remain monotonic over `reset`, just
/// as a Go `batchCommandsBuilder` is retained by its batch connection.
pub(crate) struct BatchCommandsBuilder {
    id_allocator: BatchRequestIdAllocator,
    entries: PriorityQueue<Box<BatchCommandEntry>>,
    /// client-go `batchCommandsBuilder.latestReqArriveTime`: the newest
    /// arrival among every entry collected so far ([`Self::push_entry`]);
    /// `reset` keeps it, so the next head's arrival interval runs from the
    /// previous batch's newest request.
    latest_req_arrive_time: Option<Instant>,
}

impl BatchCommandsBuilder {
    pub(crate) fn new() -> Self {
        Self {
            id_allocator: BatchRequestIdAllocator::default(),
            entries: PriorityQueue::new(),
            latest_req_arrive_time: None,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// client-go `batchCommandsBuilder.push` for a collected entry.
    fn push_entry(&mut self, entry: Box<BatchCommandEntry>) {
        if self.latest_req_arrive_time.is_none_or(|latest| entry.arrived_at > latest) {
            self.latest_req_arrive_time = Some(entry.arrived_at);
        }
        self.entries.push(entry);
    }

    /// Queues one candidate and returns the token that can cancel it before
    /// selection. Once selected, cancellation is owned by the response path.
    pub(crate) fn push(
        &mut self,
        request: impl Into<EncodedBatchCommand>,
        priority: u64,
        forwarded_host: impl Into<String>,
    ) -> BatchCommandSubmission {
        let (entry, submission) = Self::entry(request, priority, forwarded_host);
        self.entries.push(entry);
        submission
    }

    fn entry(
        request: impl Into<EncodedBatchCommand>,
        priority: u64,
        forwarded_host: impl Into<String>,
    ) -> (Box<BatchCommandEntry>, BatchCommandSubmission) {
        let request = request.into();
        let stage_metrics = BatchRequestStageMetrics::of_store(request.store_id());
        Self::entry_with_stage_metrics(request, priority, forwarded_host, stage_metrics)
    }

    /// [`Self::entry`] for a request whose store's stage observers the caller
    /// already resolved.
    fn entry_with_stage_metrics(
        request: impl Into<EncodedBatchCommand>,
        priority: u64,
        forwarded_host: impl Into<String>,
        stage_metrics: &'static BatchRequestStageMetrics,
    ) -> (Box<BatchCommandEntry>, BatchCommandSubmission) {
        let (response_sender, response) = oneshot::channel();
        let arrived_at = Instant::now();
        let mut telemetry = BatchRequestTelemetry::with_stage_metrics(stage_metrics, arrived_at);
        telemetry.client_spans = crate::trace::current_client_span_context();
        let telemetry = Arc::new(telemetry);
        let entry = Box::new(BatchCommandEntry {
            request: Some(request.into()),
            priority,
            forwarded_host: forwarded_host.into(),
            response_sender,
            arrived_at,
            telemetry: Arc::clone(&telemetry),
        });
        let submission = BatchCommandSubmission {
            cancellation: BatchCommandCancellation(telemetry),
            response,
        };
        (entry, submission)
    }

    fn has_high_priority_task(&self) -> bool {
        self.entries.highest_priority() >= HIGH_TASK_PRIORITY
    }

    /// Builds direct and forwarding request groups with client-go's limit
    /// accounting. Normal requests consume `limit`; high-priority requests do
    /// not. A zero limit therefore admits only high-priority requests.
    pub(crate) fn build_with_limit(
        &mut self,
        limit: usize,
    ) -> (
        Option<BatchCommandGroup>,
        crate::util::fx_hash::FxHashMap<String, BatchCommandGroup>,
    ) {
        let mut normal_count = 0;
        let estimated = self.entries.len().min(limit.max(1));
        let mut direct = BatchCommandGroup {
            forwarded_host: String::new(),
            request: EncodedBatchCommandsRequest {
                requests: Vec::with_capacity(estimated),
                request_ids: Vec::with_capacity(estimated),
                client_send_time_ns: 0,
            },
            entries: Vec::with_capacity(estimated),
        };
        // Built per batch: no random keys read, FxHash for the rare forward.
        let mut forwarded = crate::util::fx_hash::FxHashMap::default();
        let selected_at = (!self.entries.is_empty()).then(Instant::now);

        while (normal_count < limit && !self.entries.is_empty()) || self.has_high_priority_task() {
            // `batchCommandsBuilder` asks its priority queue to take one item
            // when the configured limit is zero. That path is reachable only
            // for high-priority work because of the loop condition above.
            let take = limit.max(1);
            let now = selected_at.unwrap_or_else(Instant::now);
            for mut entry in self.entries.take(take) {
                if entry.is_cancelled() {
                    entry.fail(|| {
                        Error::StringError(
                            "BatchCommands request cancelled before selection".to_owned(),
                        )
                    });
                    continue;
                }
                if entry.priority < HIGH_TASK_PRIORITY {
                    normal_count += 1;
                }

                let id = self.id_allocator.next();
                entry.telemetry.mark_selected(now);
                let group = if entry.forwarded_host.is_empty() {
                    &mut direct
                } else {
                    forwarded
                        .entry(entry.forwarded_host.clone())
                        .or_insert_with(|| BatchCommandGroup {
                            forwarded_host: entry.forwarded_host.clone(),
                            request: EncodedBatchCommandsRequest::default(),
                            entries: Vec::new(),
                        })
                };
                group.request.request_ids.push(id);
                group.request.requests.push(
                    entry
                        .request
                        .take()
                        .expect("a queued batch command has a request"),
                );
                group.entries.push(entry);
            }
        }

        let direct = (!direct.entries.is_empty()).then_some(direct);
        (direct, forwarded)
    }

    /// Retires canceled candidates before the next batch. Selected requests
    /// are owned by returned groups and are intentionally unaffected.
    pub(crate) fn reset(&mut self) {
        // Go's context cancellation settles its callback before `reset`
        // removes the entry. Rust owns that completion sender here, so keep
        // the same terminal outcome instead of silently dropping it.
        for entry in self.entries.take(self.entries.len()) {
            if entry.is_cancelled() {
                entry.fail(|| {
                    Error::StringError(
                        "BatchCommands request cancelled before selection".to_owned(),
                    )
                });
            } else {
                self.entries.push(entry);
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn cancel<F>(&mut self, mut error: F)
    where
        F: FnMut() -> Error,
    {
        for entry in self.entries.take(self.entries.len()) {
            entry.fail(&mut error);
        }
    }
}

#[cfg(test)]
mod encoded_frame_tests {
    use super::*;
    use crate::proto::{coprocessor, kvrpcpb};
    use prost::Message as _;

    fn context(origin: kvrpcpb::RequestOrigin) -> kvrpcpb::Context {
        kvrpcpb::Context {
            region_id: 7,
            peer: Some(crate::proto::metapb::Peer { id: 3, store_id: 11, ..Default::default() }),
            resource_group_tag: b"tag".to_vec(),
            request_source: "internal_others".to_owned(),
            request_origin: origin as i32,
            resource_control_context: Some(kvrpcpb::ResourceControlContext {
                resource_group_name: "rg".to_owned(),
                override_priority: 0,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// Every command a batch carries, with a context and with none, some
    /// with payload beyond the context.
    fn requests(origin: kvrpcpb::RequestOrigin) -> Vec<Box<dyn crate::store::Request>> {
        let mut all: Vec<Box<dyn crate::store::Request>> = Vec::new();
        macro_rules! both {
            ($($type:ty),+ $(,)?) => {$(
                all.push(Box::new(<$type>::default()));
                let mut with_context = <$type>::default();
                with_context.context = Some(context(origin));
                all.push(Box::new(with_context));
            )+};
        }
        both!(
            kvrpcpb::GetRequest, kvrpcpb::ScanRequest, kvrpcpb::PrewriteRequest, kvrpcpb::CommitRequest,
            kvrpcpb::CleanupRequest, kvrpcpb::BatchGetRequest, kvrpcpb::BatchRollbackRequest,
            kvrpcpb::ScanLockRequest, kvrpcpb::ResolveLockRequest, kvrpcpb::GcRequest,
            kvrpcpb::DeleteRangeRequest, kvrpcpb::RawGetRequest, kvrpcpb::RawBatchGetRequest,
            kvrpcpb::RawPutRequest, kvrpcpb::RawBatchPutRequest, kvrpcpb::RawDeleteRequest,
            kvrpcpb::RawBatchDeleteRequest, kvrpcpb::RawDeleteRangeRequest, kvrpcpb::RawScanRequest,
            coprocessor::Request, kvrpcpb::PessimisticLockRequest, kvrpcpb::PessimisticRollbackRequest,
            kvrpcpb::CheckTxnStatusRequest, kvrpcpb::CheckSecondaryLocksRequest, kvrpcpb::TxnHeartBeatRequest,
            kvrpcpb::FlashbackToVersionRequest, kvrpcpb::PrepareFlashbackToVersionRequest,
            kvrpcpb::FlushRequest, kvrpcpb::BufferBatchGetRequest,
        );
        all.push(Box::new(kvrpcpb::GetRequest {
            context: Some(context(origin)),
            key: b"k1".to_vec(),
            version: 42,
            need_commit_ts: true,
        }));
        all.push(Box::new(kvrpcpb::PrewriteRequest {
            context: Some(context(origin)),
            mutations: vec![kvrpcpb::Mutation { op: 1, key: b"k".to_vec(), value: b"v".to_vec(), ..Default::default() }],
            primary_lock: b"k".to_vec(),
            start_version: 5,
            lock_ttl: 3000,
            secondaries: vec![b"s".to_vec()],
            ..Default::default()
        }));
        all.push(Box::new(kvrpcpb::CommitRequest {
            context: Some(context(origin)),
            start_version: 5,
            keys: vec![b"k".to_vec(), b"l".to_vec()],
            commit_version: 6,
            ..Default::default()
        }));
        all.push(Box::new(tikvpb::BatchCommandsEmptyRequest { test_id: 9, delay_time: 1 }));
        all.push(Box::new(kvrpcpb::GetHealthFeedbackRequest::default()));
        all.push(Box::new(kvrpcpb::BroadcastTxnStatusRequest::default()));
        all
    }

    /// The frame bytes the typed path sent (the request copied, patched and
    /// converted, then the generated message encoded) and the encoded path's,
    /// for every batch command, without and with a resource-control patch,
    /// with the request's own origin and with the process default filling it.
    #[test]
    fn encoded_frames_match_the_typed_frames_byte_for_byte() {
        let patch = crate::store::ResourceControlPatch {
            penalty: Some(crate::proto::resource_manager::Consumption { r_r_u: 1.5, w_r_u: 2.5, ..Default::default() }),
            priority: 16,
        };
        for (origin, default) in [
            (kvrpcpb::RequestOrigin::Unknown, kvrpcpb::RequestOrigin::Unknown),
            (kvrpcpb::RequestOrigin::Unknown, kvrpcpb::RequestOrigin::TiDb),
            (kvrpcpb::RequestOrigin::Br, kvrpcpb::RequestOrigin::TiDb),
        ] {
            crate::store::request::set_default_request_origin(default);
            for patch in [None, Some(&patch)] {
                let requests = requests(origin);
                let typed = tikvpb::BatchCommandsRequest {
                    requests: requests
                        .iter()
                        .map(|request| {
                            BatchCommandRequest::from_store_request(&**request, patch)
                                .expect("a batch command")
                                .into_proto()
                        })
                        .collect(),
                    request_ids: (1..=requests.len() as u64).collect(),
                    client_send_time_ns: 1_700_000_000_000_000_000,
                };
                let encoded = EncodedBatchCommandsRequest {
                    requests: requests
                        .iter()
                        .map(|request| {
                            EncodedBatchCommand::from_store_request(&**request, patch).expect("a batch command")
                        })
                        .collect(),
                    request_ids: (1..=requests.len() as u64).collect(),
                    client_send_time_ns: 1_700_000_000_000_000_000,
                };
                assert_eq!(encoded.encoded_len(), typed.encoded_len());
                assert_eq!(encoded.encode_to_vec(), typed.encode_to_vec(), "patch {:?} default {default:?}", patch.is_some());
                assert_eq!(encoded.decode_typed(), typed);
                for (request, typed) in requests.iter().zip(&typed.requests) {
                    let single = EncodedBatchCommand::from_store_request(&**request, patch).unwrap();
                    let mut expected = Vec::new();
                    prost::encoding::message::encode(1, typed, &mut expected);
                    assert_eq!(single.framed(), expected.as_slice());
                }
            }
        }
        crate::store::request::set_default_request_origin(kvrpcpb::RequestOrigin::Unknown);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_response_id(response: &dyn std::any::Any) -> u64 {
        response
            .downcast_ref::<tikvpb::BatchCommandsEmptyResponse>()
            .unwrap()
            .test_id
    }
    use crate::proto::kvrpcpb;
    use crate::proto::tikvpb::tikv_client::TikvClient;
    use crate::store::KvClient;
    use std::convert::Infallible;
    use std::pin::Pin;
    use std::sync::atomic::AtomicUsize;
    use std::sync::Mutex;
    use std::task::{Context, Poll};
    use tonic::codegen::{http, Body, BoxFuture, Service, StdError};
    use tonic::transport::{Channel, Endpoint, Server};

    type BatchResponseStream = Pin<
        Box<
            dyn futures::Stream<
                    Item = std::result::Result<tikvpb::BatchCommandsResponse, tonic::Status>,
                > + Send
                + 'static,
        >,
    >;

    /// A deliberately narrow in-process TiKV service. Implementing the full
    /// generated `Tikv` trait would require unrelated RPC stubs; this router
    /// exercises the exact generated BatchCommands gRPC route instead.
    #[derive(Clone)]
    struct BatchOnlyService {
        metadata: Arc<Mutex<Vec<(Option<String>, Option<String>)>>>,
        client_send_times: Arc<Mutex<Vec<u64>>>,
        core: Arc<super::super::mockserver::MockServerCore>,
        close_after_first_stream: bool,
        served_streams: Arc<AtomicUsize>,
    }

    impl tonic::server::StreamingService<tikvpb::BatchCommandsRequest> for BatchOnlyService {
        type Response = tikvpb::BatchCommandsResponse;
        type ResponseStream = BatchResponseStream;
        type Future = BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;

        fn call(
            &mut self,
            request: tonic::Request<tonic::Streaming<tikvpb::BatchCommandsRequest>>,
        ) -> Self::Future {
            let forwarded_host = request.metadata().get("tikv-forwarded-host").map(|value| {
                value
                    .to_str()
                    .expect("valid forwarding metadata")
                    .to_owned()
            });
            let connection_index = request
                .metadata()
                .get("tikv-batch-conn-index")
                .map(|value| {
                    value
                        .to_str()
                        .expect("valid connection metadata")
                        .to_owned()
                });
            self.metadata
                .lock()
                .unwrap()
                .push((forwarded_host, connection_index));
            let close_after_response = self.close_after_first_stream
                && self.served_streams.fetch_add(1, Ordering::Relaxed) == 0;
            let core = self.core.clone();
            let client_send_times = self.client_send_times.clone();
            let mut requests = request.into_inner();

            Box::pin(async move {
                // TiKV's grpcio handler does not complete the stream-open
                // future until it has received the first envelope. Keeping
                // this test server equally strict catches clients which wait
                // for response headers before publishing that envelope.
                let first_request = requests.message().await?;
                let responses: BatchResponseStream = Box::pin(futures::stream::unfold(
                    (Some(requests), false, first_request, 1_u64),
                    move |(requests, complete, buffered_request, mut feedback_sequence)| {
                        let core = core.clone();
                        let client_send_times = client_send_times.clone();
                        async move {
                            if complete {
                                return None;
                            }
                            let mut requests = requests?;
                            let request = match buffered_request {
                                Some(request) => Some(request),
                                None => match requests.message().await {
                                    Ok(request) => request,
                                    Err(status) => {
                                        return Some((
                                            Err(status),
                                            (None, true, None, feedback_sequence),
                                        ));
                                    }
                                },
                            };
                            match request {
                                Some(request) => {
                                    client_send_times
                                        .lock()
                                        .unwrap()
                                        .push(request.client_send_time_ns);
                                    let responses: Vec<tikvpb::batch_commands_response::Response> =
                                        request
                                            .requests
                                            .into_iter()
                                            .map(|request| {
                                                match request.cmd {
                                    Some(tikvpb::batch_commands_request::request::Cmd::Get(
                                        request,
                                    )) => tikvpb::batch_commands_response::Response {
                                        cmd: Some(
                                            tikvpb::batch_commands_response::response::Cmd::Get(
                                                crate::proto::kvrpcpb::GetResponse {
                                                    value: request.key,
                                                    ..Default::default()
                                                },
                                            ),
                                        ),
                                    },
                                    Some(tikvpb::batch_commands_request::request::Cmd::Empty(
                                        request,
                                    )) => tikvpb::batch_commands_response::Response {
                                        cmd: Some(
                                            tikvpb::batch_commands_response::response::Cmd::Empty(
                                                tikvpb::BatchCommandsEmptyResponse {
                                                    test_id: request.test_id,
                                                },
                                            ),
                                        ),
                                    },
                                    _ => tikvpb::batch_commands_response::Response::default(),
                                }
                                            })
                                            .collect();
                                    let response = if responses.iter().all(|response| {
                                        matches!(
                                    response.cmd,
                                    Some(tikvpb::batch_commands_response::response::Cmd::Empty(_))
                                )
                                    }) {
                                        core.batch_commands(
                                            tikvpb::BatchCommandsRequest {
                                                request_ids: request.request_ids,
                                                ..Default::default()
                                            },
                                            &mut feedback_sequence,
                                        )
                                    } else {
                                        Ok(tikvpb::BatchCommandsResponse {
                                            request_ids: request.request_ids,
                                            responses,
                                            ..Default::default()
                                        })
                                    };
                                    Some((
                                        response,
                                        (
                                            Some(requests),
                                            close_after_response,
                                            None,
                                            feedback_sequence,
                                        ),
                                    ))
                                }
                                None => None,
                            }
                        }
                    },
                ));
                Ok(tonic::Response::new(responses))
            })
        }
    }

    #[derive(Clone)]
    struct BatchOnlyServer {
        service: BatchOnlyService,
    }

    impl tonic::server::NamedService for BatchOnlyServer {
        const NAME: &'static str = "tikvpb.Tikv";
    }

    impl<B> Service<http::Request<B>> for BatchOnlyServer
    where
        B: Body + Send + 'static,
        B::Error: Into<StdError> + Send + 'static,
    {
        type Response = http::Response<tonic::body::Body>;
        type Error = Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _: &mut Context<'_>,
        ) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<B>) -> Self::Future {
            match request.uri().path() {
                "/tikvpb.Tikv/BatchCommands" => {
                    let service = self.service.clone();
                    Box::pin(async move {
                        let mut grpc =
                            tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                        Ok(grpc.streaming(service, request).await)
                    })
                }
                _ => Box::pin(async move {
                    Ok(http::Response::builder()
                        .status(200)
                        .header("grpc-status", "12")
                        .header("content-type", "application/grpc")
                        .body(tonic::body::Body::empty())
                        .unwrap())
                }),
            }
        }
    }

    fn empty(id: u64) -> BatchCommandRequest {
        BatchCommandRequest::Empty(tikvpb::BatchCommandsEmptyRequest {
            test_id: id,
            delay_time: 0,
        })
    }

    fn queued_entry(builder: &mut BatchCommandsBuilder, id: u64) -> Box<BatchCommandEntry> {
        let _submission = builder.push(empty(id), 0, "");
        builder
            .entries
            .take(1)
            .into_iter()
            .next()
            .expect("one queued entry")
    }

    #[tokio::test]
    async fn batch_send_queue_keeps_the_entry_in_place_until_selection() {
        let (sender, mut receiver) = mpsc::channel(1);
        let (entry, _submission) = BatchCommandsBuilder::entry(empty(41), 1, "");
        let original = std::ptr::addr_of!(entry.priority) as usize;
        sender.send(entry).await.unwrap();

        let mut builder = BatchCommandsBuilder::new();
        BatchRequestCollector::new()
            .collect(&mut receiver, &mut builder, 1, 1, None)
            .await
            .unwrap();
        let (direct, forwarded) = builder.build_with_limit(1);
        let group = direct.unwrap();
        assert!(forwarded.is_empty());
        assert_eq!(group.request.request_ids.len(), 1);
        assert!(group.entries[0].request.is_none());
        assert_eq!(
            std::ptr::addr_of!(group.entries[0].priority) as usize,
            original,
            "moving the batch request through the queue relocated its entry",
        );
    }

    #[tokio::test]
    async fn source_collector_blocks_for_head_then_greedily_drains_to_max_size() {
        let (sender, mut receiver) = mpsc::channel(4);
        let mut source = BatchCommandsBuilder::new();
        sender.send(queued_entry(&mut source, 1)).await.unwrap();
        sender.send(queued_entry(&mut source, 2)).await.unwrap();
        sender.send(queued_entry(&mut source, 3)).await.unwrap();

        let mut collector = BatchRequestCollector::new();
        let mut collected = BatchCommandsBuilder::new();
        assert_eq!(
            collector
                .collect(&mut receiver, &mut collected, 2, 2, None)
                .await,
            Some(None)
        );
        assert_eq!(collected.len(), 2);
        assert_eq!(receiver.len(), 1);
    }

    // BatchPolicyStandard waits 100µs for more requests (client-go
    // `fetchMorePendingRequests`); a request arriving inside that wait joins
    // the batch.
    #[tokio::test]
    async fn a_sub_millisecond_wait_collects_a_request_that_arrives_inside_it() {
        let (sender, mut receiver) = mpsc::channel(4);
        let mut source = BatchCommandsBuilder::new();
        let delayed = queued_entry(&mut source, 2);
        let mut collected = BatchCommandsBuilder::new();
        collected.entries.push(queued_entry(&mut source, 1));
        let started = Instant::now();
        // Polled in this order: the collector finds nothing and waits, then
        // the request arrives.
        tokio::join!(
            biased;
            BatchRequestCollector::collect_more(
                &mut receiver,
                &mut collected,
                4,
                2,
                Duration::from_micros(900),
            ),
            async { sender.send(delayed).await.unwrap() },
        );
        assert_eq!(collected.len(), 2, "gave up after {:?}", started.elapsed());
    }

    /// client-go measures a head's arrival interval from the newest request
    /// collected before it (`batchCommandsBuilder.push` updates
    /// `latestReqArriveTime` for every entry), not from the previous head.
    #[tokio::test]
    async fn the_head_arrival_interval_runs_from_the_newest_collected_request() {
        let (sender, mut receiver) = mpsc::channel(4);
        let mut source = BatchCommandsBuilder::new();
        let first = queued_entry(&mut source, 1);
        std::thread::sleep(Duration::from_millis(2));
        let second = queued_entry(&mut source, 2);
        let newest = second.arrived_at;
        sender.send(first).await.unwrap();
        sender.send(second).await.unwrap();
        let mut collector = BatchRequestCollector::new();
        let mut collected = BatchCommandsBuilder::new();
        collector.collect(&mut receiver, &mut collected, 4, 4, None).await.unwrap();
        assert_eq!(collected.len(), 2);
        drop(collected.entries.take(collected.len()));

        std::thread::sleep(Duration::from_millis(1));
        let head = queued_entry(&mut source, 3);
        let expected = head.arrived_at.duration_since(newest);
        sender.send(head).await.unwrap();
        let interval = collector.collect(&mut receiver, &mut collected, 4, 4, None).await.unwrap();
        assert_eq!(interval, Some(expected));
    }

    #[tokio::test]
    async fn source_collector_applies_overload_wait_even_for_first_head() {
        let (sender, mut receiver) = mpsc::channel(4);
        let mut source = BatchCommandsBuilder::new();
        sender.send(queued_entry(&mut source, 1)).await.unwrap();
        let delayed = queued_entry(&mut source, 2);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(1)).await;
            sender.send(delayed).await.unwrap();
        });

        let mut config = crate::config::TiKvClient::default();
        config.max_batch_size = 4;
        config.batch_wait_size = 2;
        config.max_batch_wait_time = Duration::from_millis(20);
        config.overload_threshold = 0;
        let mut policy = BatchCollectionPolicy::from_config(&config);
        let mut collector = BatchRequestCollector::new();
        let mut collected = BatchCommandsBuilder::new();
        assert!(
            collector
                .collect_with_policy(&mut receiver, &mut collected, &mut policy, 1)
                .await
        );
        assert_eq!(collected.len(), 2);
    }

    #[test]
    fn source_test_batch_policy() {
        let (basic, valid) = TurboBatchTrigger::from_policy(crate::config::BATCH_POLICY_BASIC);
        assert!(valid);
        assert_eq!(basic.turbo_wait_time(), None);

        let (mut positive, valid) =
            TurboBatchTrigger::from_policy(crate::config::BATCH_POLICY_POSITIVE);
        assert!(valid);
        assert_eq!(positive.turbo_wait_time(), Some(Duration::from_micros(100)));
        assert!(positive.need_fetch_more(Duration::from_secs(1)));
        assert_eq!(positive.preferred_batch_wait_size(1.8, 8), 8);

        let (mut standard, valid) =
            TurboBatchTrigger::from_policy(crate::config::BATCH_POLICY_STANDARD);
        assert!(valid);
        assert_eq!(standard.preferred_batch_wait_size(1.0, 8), 1);
        assert_eq!(standard.preferred_batch_wait_size(1.8, 8), 2);
        assert!(!standard.need_fetch_more(Duration::from_micros(100)));
        assert!(!standard.need_fetch_more(Duration::from_micros(80)));
        assert!(standard.need_fetch_more(Duration::from_micros(10)));
        assert!(standard.need_fetch_more(Duration::from_micros(80)));
        assert!(!standard.need_fetch_more(Duration::from_micros(90)));

        let (custom, valid) =
            TurboBatchTrigger::from_policy(r#"{"v":2,"t":0.001,"w":0.2,"p":0.5}"#);
        assert!(valid);
        assert_eq!(custom.turbo_wait_time(), Some(Duration::from_millis(1)));
        assert_eq!(custom.preferred_batch_wait_size(1.2, 8), 2);

        let (mut go_int_domain, valid) =
            TurboBatchTrigger::from_policy(r#"{"v":256,"n":-5,"t":0.001}"#);
        assert!(valid, "valid Go int values must not trigger fallback");
        assert!(go_int_domain.need_fetch_more(Duration::from_secs(1)));
        assert_eq!(go_int_domain.options.strategy, 256);
        assert_eq!(go_int_domain.options.max_intervals, -5);

        let (go_json_case_and_null, valid) =
            TurboBatchTrigger::from_policy(r#"{"V":2,"N":null,"T":0.001}"#);
        assert!(valid);
        assert_eq!(go_json_case_and_null.options.strategy, 2);
        assert_eq!(go_json_case_and_null.options.max_intervals, 0);
        assert_eq!(go_json_case_and_null.options.wait_seconds, 0.001);
        let (duplicate_keys, valid) =
            TurboBatchTrigger::from_policy(r#"{"v":1,"V":2,"v":null,"N":3,"n":4}"#);
        assert!(valid, "Go accepts duplicate JSON object keys");
        assert_eq!(duplicate_keys.options.strategy, 2);
        assert_eq!(duplicate_keys.options.max_intervals, 4);
        let (null_policy, valid) = TurboBatchTrigger::from_policy("custom null");
        assert!(valid);
        assert_eq!(null_policy.options, TurboBatchOptions::default());

        let (fallback, valid) = TurboBatchTrigger::from_policy("custom {x:1}");
        assert!(!valid);
        assert_eq!(fallback.options, TurboBatchTrigger::standard_options());
    }

    #[test]
    fn source_collection_policy_prioritizes_overload_then_turbo_wait() {
        let mut config = crate::config::TiKvClient::default();
        config.max_batch_size = 8;
        config.batch_wait_size = 3;
        config.max_batch_wait_time = Duration::from_millis(5);
        config.overload_threshold = 200;
        let mut policy = BatchCollectionPolicy::from_config(&config);
        assert_eq!(
            policy.wait_for_more(1, None, 201),
            Some((3, Duration::from_millis(5)))
        );
        assert_eq!(
            policy.wait_for_more(8, Some(Duration::from_nanos(1)), 201),
            None
        );

        config.max_batch_wait_time = Duration::ZERO;
        let mut policy = BatchCollectionPolicy::from_config(&config);
        // The first short positive interval establishes the source moving
        // average and activates the standard turbo policy.
        assert_eq!(
            policy.wait_for_more(1, Some(Duration::from_micros(10)), 0),
            Some((3, Duration::from_micros(100)))
        );
        policy.observe_batch_size(5);
        assert!((policy.average_batch_wait_size - 3.4).abs() < 1e-12);
    }

    /// client-go logs one `batchRecvLoop detects slow pending request` line
    /// per pooled client, with its `conn`, the oldest entry's `canceled` flag
    /// and its `EntryProgress`.
    #[tokio::test]
    async fn slow_pending_request_lines_are_per_connection_with_progress() {
        crate::logutil::test_capture::install();
        let clients = vec![
            TikvClient::new(Channel::from_static("http://127.0.0.1:1").connect_lazy().into()),
            TikvClient::new(Channel::from_static("http://127.0.0.1:2").connect_lazy().into()),
        ];
        let dispatcher = BatchCommandsDispatcher::new_with_concurrency(
            KvRpcClient::new(clients, Duration::from_secs(1)),
            8,
            1,
        );
        let now = Instant::now();
        let mut kept = Vec::new();
        for (id, connection_index, wait_secs, cancel) in
            [(71_001, 0, 40, false), (71_002, 1, 100, true)]
        {
            let arrived_at = now - Duration::from_secs(wait_secs);
            let telemetry = Arc::new(BatchRequestTelemetry::new(0, arrived_at));
            telemetry.mark_selected(arrived_at);
            let (sender, receiver) = oneshot::channel();
            dispatcher.pending.register_sender_with_telemetry(
                id,
                "",
                sender,
                telemetry,
                Some(BatchStreamMetricLabels::new(
                    String::new(),
                    connection_index,
                    false,
                )),
            );
            if cancel {
                drop(receiver);
            } else {
                kept.push(receiver);
            }
        }
        dispatcher.inspect_pending_requests(now);
        let lines = crate::logutil::test_capture::lines();
        let line = |id: u64| {
            lines
                .iter()
                .find(|line| {
                    line.starts_with("WARN batchRecvLoop detects slow pending request")
                        && line.contains(&format!(" requestID={id} "))
                })
                .unwrap_or_else(|| panic!("no line for {id}: {lines:?}"))
                .clone()
        };
        let first = line(71_001);
        assert!(first.contains(" conn=0 requestID=71001 waitTime=40s canceled=false progress=EntryProgress{batch:1ns, send:40s} "), "{first}");
        assert!(
            first.ends_with(
                "slowCount=1 slowUnconfirmedCount=1 hangingCount=0 hangingUnconfirmedCount=0"
            ),
            "{first}"
        );
        let second = line(71_002);
        assert!(
            second.contains(" conn=1 requestID=71002 waitTime=1m40s canceled=true "),
            "{second}"
        );
        assert!(
            second.ends_with(
                "slowCount=1 slowUnconfirmedCount=1 hangingCount=1 hangingUnconfirmedCount=1"
            ),
            "{second}"
        );
        drop(kept);
    }

    #[tokio::test]
    async fn source_test_limit_concurrency() {
        let clients = vec![
            TikvClient::new(Channel::from_static("http://127.0.0.1:1").connect_lazy().into()),
            TikvClient::new(Channel::from_static("http://127.0.0.1:2").connect_lazy().into()),
        ];
        let dispatcher = BatchCommandsDispatcher::new_with_concurrency(
            KvRpcClient::new(clients, Duration::from_secs(1)),
            8,
            1,
        );
        let (sender, _receiver) = oneshot::channel();
        dispatcher.pending.register_sender_with_telemetry(
            1,
            "",
            sender,
            Arc::new(BatchRequestTelemetry::new(0, Instant::now())),
            Some(BatchStreamMetricLabels::new(String::new(), 1, false)),
        );

        // Round robin checks slot 1 first, sees its independent limit is
        // exhausted, and selects slot 0 instead of applying a pool-wide cap.
        let (connection_index, available, send_guard) = dispatcher
            .select_connection_for_send(false)
            .await
            .expect("the second pooled connection remains available");
        assert_eq!(connection_index, 0);
        assert_eq!(available, 1);
        drop(send_guard);

        let (sender, _receiver) = oneshot::channel();
        dispatcher.pending.register_sender_with_telemetry(
            2,
            "",
            sender,
            Arc::new(BatchRequestTelemetry::new(0, Instant::now())),
            Some(BatchStreamMetricLabels::new(String::new(), 0, false)),
        );
        let (connection_index, available, send_guard) = dispatcher
            .select_connection_for_send(true)
            .await
            .expect("high-priority work bypasses the exhausted normal limit");
        assert_eq!(connection_index, 1);
        assert_eq!(available, 0);
        drop(send_guard);

        let mut builder = BatchCommandsBuilder::new();
        let _first = builder.push(empty(1), 0, "");
        let _second = builder.push(empty(2), HIGH_TASK_PRIORITY, "");
        let (group, _) = builder.build_with_limit(0);
        assert_eq!(group.expect("high-priority group").request.request_ids, [1]);
        assert_eq!(builder.len(), 1);
    }

    #[tokio::test]
    async fn source_test_send_when_reconnect() {
        let clients = vec![
            TikvClient::new(Channel::from_static("http://127.0.0.1:1").connect_lazy().into()),
            TikvClient::new(Channel::from_static("http://127.0.0.1:2").connect_lazy().into()),
        ];
        let dispatcher = BatchCommandsDispatcher::new_with_concurrency(
            KvRpcClient::new(clients, Duration::from_secs(1)),
            8,
            usize::MAX,
        );
        let recreating = dispatcher.reconnect_gate(1).lock_owned().await;

        let (connection_index, _, send_guard) = dispatcher
            .select_connection_for_send(false)
            .await
            .expect("the next ready pool slot is selected");
        assert_eq!(connection_index, 0);
        drop(send_guard);
        drop(recreating);
    }

    #[tokio::test]
    async fn source_recovery_waits_for_active_sender_before_retiring_stream() {
        let reconnect_gate = Arc::new(AsyncMutex::new(()));
        let active_sender = reconnect_gate.clone().lock_owned().await;
        let (outbound, _inbound) = mpsc::channel(1);
        let state = Arc::new(AsyncMutex::new(BatchStreamState {
            outbound: Some(BatchOutbound::Queue(outbound)),
        }));
        let ready = Arc::new(tokio::sync::Notify::new());
        let recovery = tokio::spawn({
            let reconnect_gate = reconnect_gate.clone();
            let state = state.clone();
            let ready = ready.clone();
            async move {
                let outbound_ready = AtomicBool::new(true);
                begin_batch_recovery(reconnect_gate, &state, &outbound_ready, &ready).await;
            }
        });

        tokio::task::yield_now().await;
        assert!(
            state.lock().await.outbound.is_some(),
            "lockForRecreate cannot invalidate the stream while send owns the gate"
        );
        drop(active_sender);
        recovery.await.unwrap();
        assert!(state.lock().await.outbound.is_none());
    }

    #[tokio::test]
    async fn source_test_recv_error_in_multiple_recv_loops() {
        let epoch = AtomicU64::new(0);
        let mut direct_epoch = 0;
        let mut forwarded_epoch = 0;
        let pending = BatchPendingResponses::new();
        let direct = pending.register(1, "");
        let mut forwarded = pending.register(2, "store-2");

        assert!(claim_batch_recovery_epoch(&epoch, &mut direct_epoch));
        pending.fail_for_host("", || {
            Error::GrpcAPI(tonic::Status::unavailable("shared channel failed"))
        });
        assert!(!claim_batch_recovery_epoch(&epoch, &mut forwarded_epoch));

        assert!(matches!(
            direct.await,
            Ok(Err(Error::GrpcAPI(status))) if status.code() == tonic::Code::Unavailable
        ));
        assert!(matches!(
            forwarded.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(direct_epoch, 1);
        assert_eq!(forwarded_epoch, 1);
        assert_eq!(pending.len(), 1);
    }

    /// A request's stages report under the labels of the store whose
    /// observers it carries.
    #[test]
    fn a_requests_stages_report_under_its_stores_labels() {
        const STORE: u64 = 9_025_001;
        let metrics = BatchRequestStageMetrics::of_store(STORE);
        let batch_wait_ok = || {
            crate::stats::batch_request_stage_observer(&STORE.to_string(), "batch_wait", "ok")
                .sample_count()
        };
        let before = batch_wait_ok();
        let telemetry = BatchRequestTelemetry::with_stage_metrics(metrics, Instant::now());
        telemetry.mark_selected(Instant::now());
        telemetry.complete(Some(&Error::StringError("batch client closed".to_owned())));
        assert_eq!(batch_wait_ok(), before + 1);
    }

    #[tokio::test]
    async fn source_request_deadline_includes_waiting_for_queue_capacity() {
        let client = KvRpcClient::new(
            vec![TikvClient::new(
                Channel::from_static("http://127.0.0.1:1").connect_lazy().into(),
            )],
            Duration::from_secs(1),
        );
        let dispatcher = Arc::new(BatchCommandsDispatcher::new(client, 1));
        let (sender, receiver) = mpsc::channel(1);
        let (occupied, _submission) = BatchCommandsBuilder::entry(empty(1), 0, "");
        sender.send(occupied).await.unwrap();
        let worker = BatchCommandsWorker {
            sender,
            task: LoopTask::Spawned(crate::go::spawn(futures::future::pending())),
            dispatcher,
        };

        let error = match worker
            .submit_until(
                empty(2),
                0,
                "",
                tokio::time::Instant::now() + Duration::from_millis(5),
                BatchRequestStageMetrics::of_store(0),
            )
            .await
        {
            Ok(_) => panic!("a full queue must honor the enqueue deadline"),
            Err(error) => error,
        };
        assert!(matches!(
            error,
            Error::GrpcAPI(status)
                if status.code() == tonic::Code::DeadlineExceeded
                    && status.message() == "wait sendLoop"
        ));
        assert_eq!(receiver.len(), 1, "the timed-out entry was never enqueued");
        worker.close();
        drop(receiver);
    }

    #[tokio::test]
    async fn source_close_interrupts_waiting_for_queue_capacity() {
        let client = KvRpcClient::new(
            vec![TikvClient::new(
                Channel::from_static("http://127.0.0.1:1").connect_lazy().into(),
            )],
            Duration::from_secs(1),
        );
        let dispatcher = Arc::new(BatchCommandsDispatcher::new(client, 1));
        let (sender, receiver) = mpsc::channel(1);
        let (occupied, _submission) = BatchCommandsBuilder::entry(empty(1), 0, "");
        sender.send(occupied).await.unwrap();
        let worker = BatchCommandsWorker {
            sender,
            task: LoopTask::Spawned(crate::go::spawn(futures::future::pending())),
            dispatcher,
        };

        let (submission, ()) = tokio::join!(
            worker.submit_until(
                empty(2),
                0,
                "",
                tokio::time::Instant::now() + Duration::from_secs(1),
                BatchRequestStageMetrics::of_store(0),
            ),
            async {
                tokio::task::yield_now().await;
                worker.close();
            }
        );
        let mut submission = submission.expect("source close is a response, not enqueue failure");
        assert!(matches!(
            submission.recv().await,
            Ok(Err(Error::StringError(message))) if message == "batch client closed"
        ));
        drop(receiver);
    }

    #[test]
    fn source_test_format_batch_request_timeout_reason_normalizes_observed_sent_ns() {
        let start = Instant::now();
        let first = Arc::new(BatchRequestTelemetry::new(0, start));
        let second = Arc::new(BatchRequestTelemetry::new(0, start));
        first.mark_selected(start + Duration::from_millis(4));
        second.mark_selected(start + Duration::from_millis(4));
        let progress = Arc::new(BatchStreamProgress::default());
        let send_state = Arc::new(BatchRequestSendState {
            batch_size: 2,
            send_started_at: start + Duration::from_millis(4),
            sent_after_start_ns: AtomicU64::new(0),
            first_response_after_start_ns: AtomicU64::new(0),
        });
        first.mark_send_started(
            send_state.clone(),
            1,
            "store-2".to_owned(),
            progress.clone(),
        );
        second.mark_send_started(send_state, 2, "store-2".to_owned(), progress);
        first.mark_sent(start + Duration::from_millis(5));
        first.mark_received(start + Duration::from_millis(8));

        assert_eq!(
            second.timeout_reason(Duration::from_millis(10), start + Duration::from_millis(14)),
            "wait recvLoop timeout, timeout:10ms, EntryProgress{batch:4ms, size:2, send:1ms, ack:3ms, fwd:store-2}"
        );
    }

    #[test]
    fn source_test_visit_batch_request_observations() {
        assert_eq!(
            BatchRequestOutcome::from_error(Some(&Error::StringError(
                "BatchCommands stream request channel closed".to_owned()
            ))),
            BatchRequestOutcome::Failed
        );
        assert_eq!(
            BatchRequestOutcome::from_error(Some(&Error::StringError(
                "batch client closed".to_owned()
            ))),
            BatchRequestOutcome::Closed
        );
        let start = Instant::now();
        let observation = |stage, outcome, duration| BatchRequestObservation {
            stage,
            outcome,
            duration,
        };
        let telemetry = BatchRequestTelemetry::new(7, start);
        assert_eq!(
            telemetry.observations(
                BatchRequestOutcome::Timeout,
                start + Duration::from_millis(25)
            ),
            vec![observation(
                BatchRequestStage::BatchWait,
                BatchRequestOutcome::Timeout,
                Duration::from_millis(25)
            )]
        );

        let telemetry = BatchRequestTelemetry::new(7, start);
        telemetry.mark_selected(start + Duration::from_millis(4));
        assert_eq!(
            telemetry.observations(
                BatchRequestOutcome::Cancelled,
                start + Duration::from_millis(11)
            ),
            vec![
                observation(
                    BatchRequestStage::BatchWait,
                    BatchRequestOutcome::Ok,
                    Duration::from_millis(4)
                ),
                observation(
                    BatchRequestStage::SendWait,
                    BatchRequestOutcome::Cancelled,
                    Duration::from_millis(7)
                ),
            ]
        );

        let telemetry = BatchRequestTelemetry::new(7, start);
        telemetry.mark_selected(start + Duration::from_millis(4));
        telemetry.mark_send_started_for_test(1, start + Duration::from_millis(4));
        telemetry.mark_sent(start + Duration::from_millis(5));
        assert_eq!(
            telemetry.observations(
                BatchRequestOutcome::Timeout,
                start + Duration::from_millis(10)
            ),
            vec![
                observation(
                    BatchRequestStage::BatchWait,
                    BatchRequestOutcome::Ok,
                    Duration::from_millis(4)
                ),
                observation(
                    BatchRequestStage::SendWait,
                    BatchRequestOutcome::Ok,
                    Duration::from_millis(1)
                ),
                observation(
                    BatchRequestStage::RecvWait,
                    BatchRequestOutcome::Timeout,
                    Duration::from_millis(5)
                ),
            ]
        );

        let telemetry = BatchRequestTelemetry::new(7, start);
        telemetry.mark_selected(start + Duration::from_millis(4));
        telemetry.mark_send_started_for_test(1, start + Duration::from_millis(4));
        telemetry.mark_sent(start + Duration::from_millis(5));
        telemetry.mark_received(start + Duration::from_millis(10));
        assert_eq!(
            telemetry.observations(BatchRequestOutcome::Ok, start + Duration::from_millis(12)),
            vec![
                observation(
                    BatchRequestStage::BatchWait,
                    BatchRequestOutcome::Ok,
                    Duration::from_millis(4)
                ),
                observation(
                    BatchRequestStage::SendWait,
                    BatchRequestOutcome::Ok,
                    Duration::from_millis(1)
                ),
                observation(
                    BatchRequestStage::RecvWait,
                    BatchRequestOutcome::Ok,
                    Duration::from_millis(5)
                ),
                observation(
                    BatchRequestStage::Done,
                    BatchRequestOutcome::Ok,
                    Duration::from_millis(12)
                ),
            ]
        );

        let telemetry = BatchRequestTelemetry::new(7, start);
        telemetry.mark_selected(start + Duration::from_millis(4));
        telemetry.mark_send_started_for_test(1, start + Duration::from_millis(4));
        telemetry.mark_received(start + Duration::from_millis(8));
        assert_eq!(
            telemetry.observations(BatchRequestOutcome::Ok, start + Duration::from_millis(10)),
            vec![
                observation(
                    BatchRequestStage::BatchWait,
                    BatchRequestOutcome::Ok,
                    Duration::from_millis(4)
                ),
                observation(
                    BatchRequestStage::SendWait,
                    BatchRequestOutcome::Ok,
                    Duration::from_nanos(1)
                ),
                observation(
                    BatchRequestStage::RecvWait,
                    BatchRequestOutcome::Ok,
                    Duration::from_millis(4) - Duration::from_nanos(1)
                ),
                observation(
                    BatchRequestStage::Done,
                    BatchRequestOutcome::Ok,
                    Duration::from_millis(10)
                ),
            ]
        );
    }

    #[tokio::test]
    async fn source_batch_dispatcher_construction_uses_client_configuration() {
        let clients = vec![TikvClient::new(
            Channel::from_static("http://127.0.0.1:1").connect_lazy().into(),
        )];
        let client = KvRpcClient::new(clients, Duration::from_secs(1));
        let mut config = crate::config::TiKvClient::default();
        config.max_batch_size = 0;
        assert!(BatchCommandsDispatcher::from_config(client.clone(), &config).is_none());

        config.max_batch_size = 17;
        config.max_concurrency_request_limit = 9;
        let dispatcher = BatchCommandsDispatcher::from_config(client, &config)
            .expect("batching enabled by nonzero max batch size");
        assert_eq!(dispatcher.queue_capacity, 17);
        assert_eq!(dispatcher.max_concurrency_request_limit, 9);
    }

    #[tokio::test]
    async fn source_epoch_retires_only_the_recovery_leader_when_reopen_cannot_finish() {
        let client = KvRpcClient::new(
            vec![TikvClient::new(
                Channel::from_static("http://127.0.0.1:1").connect_lazy().into(),
            )],
            Duration::from_secs(1),
        );
        let dispatcher = Arc::new(BatchCommandsDispatcher::new(client, 4));
        let mut config = crate::config::TiKvClient::default();
        config.max_batch_size = 4;
        let worker = dispatcher.clone().spawn_worker(&config);
        let mut first = worker.submit(empty(1), 0, "invalid\nforward-1").await;
        let mut second = worker.submit(empty(2), 0, "invalid\nforward-2").await;

        let (first_failed, second_failed) = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let first_failed = matches!(first.try_recv(), Ok(Err(_)));
                let second_failed = matches!(second.try_recv(), Ok(Err(_)));
                if first_failed || second_failed {
                    break (first_failed, second_failed);
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("one stream promptly wins recovery");
        assert_ne!(
            first_failed, second_failed,
            "only the stream that won the shared epoch retires its host while it owns recovery"
        );
        dispatcher.close().await;
        let remaining = if first_failed {
            second.recv().await
        } else {
            first.recv().await
        };
        assert!(matches!(
            remaining,
            Ok(Err(Error::StringError(message))) if message == "batch client closed"
        ));
        drop(worker);
    }

    #[test]
    fn source_test_batch_commands_builder() {
        let mut builder = BatchCommandsBuilder::new();
        let _first = builder.push(empty(1), 0, "");
        let _second = builder.push(empty(2), 0, "store-2");
        let _third = builder.push(
            BatchCommandRequest::Get(kvrpcpb::GetRequest {
                key: b"key".to_vec(),
                ..Default::default()
            }),
            0,
            "",
        );

        let (direct, forwarded) = builder.build_with_limit(8);
        let direct = direct.expect("direct group");
        assert_eq!(direct.forwarded_host, "");
        assert_eq!(direct.request.request_ids, [1, 3]);
        assert_eq!(direct.len(), 2);
        assert_eq!(forwarded.len(), 1);
        let forwarded = &forwarded["store-2"];
        assert_eq!(forwarded.forwarded_host, "store-2");
        assert_eq!(forwarded.request.request_ids, [2]);
        assert_eq!(forwarded.len(), 1);

        let _fourth = builder.push(empty(4), 0, "");
        let (next, forwarded) = builder.build_with_limit(1);
        assert!(forwarded.is_empty());
        assert_eq!(next.expect("next direct group").request.request_ids, [4]);
    }

    #[test]
    fn source_test_priority_sent_limit() {
        let mut builder = BatchCommandsBuilder::new();
        let _first = builder.push(empty(1), 1, "");
        let _second = builder.push(empty(2), HIGH_TASK_PRIORITY, "");
        let _third = builder.push(empty(3), HIGH_TASK_PRIORITY + 1, "");
        let _fourth = builder.push(empty(4), 2, "");

        let (group, forwarded) = builder.build_with_limit(1);
        assert!(forwarded.is_empty());
        let group = group.expect("direct group");
        // 11 and 10 bypass the normal limit; the next lower-priority entry
        // consumes its single normal slot.
        assert_eq!(group.request.request_ids, [1, 2, 3]);
        assert_eq!(group.len(), 3);
        assert_eq!(builder.len(), 1);
        let (remaining, _) = builder.build_with_limit(1);
        assert_eq!(remaining.expect("remaining group").request.request_ids, [4]);
    }

    #[test]
    fn source_builder_skips_cancelled_entries_without_consuming_ids() {
        let mut builder = BatchCommandsBuilder::new();
        let mut cancellation = builder.push(empty(1), 0, "");
        let _live = builder.push(empty(2), 0, "");
        cancellation.cancellation.cancel();

        let (group, forwarded) = builder.build_with_limit(8);
        assert!(forwarded.is_empty());
        assert_eq!(group.expect("non-cancelled group").request.request_ids, [1]);
        builder.reset();
        assert_eq!(builder.len(), 0);
        assert!(matches!(
            cancellation.try_recv(),
            Ok(Err(Error::StringError(message))) if message == "BatchCommands request cancelled before selection"
        ));
    }

    #[test]
    fn source_test_send_request_async_timeout() {
        let mut builder = BatchCommandsBuilder::new();
        let dropped = builder.push(empty(1), 0, "");
        let live = builder.push(empty(2), 0, "");
        drop(dropped);

        let (group, forwarded) = builder.build_with_limit(8);
        assert!(forwarded.is_empty());
        assert_eq!(group.expect("live group").request.request_ids, [1]);
        drop(live);
    }

    #[test]
    fn source_reset_settles_cancelled_entries_left_unselected_by_the_limit() {
        let mut builder = BatchCommandsBuilder::new();
        let mut cancelled = builder.push(empty(1), 0, "");
        let _selected = builder.push(empty(2), HIGH_TASK_PRIORITY, "");
        cancelled.cancellation.cancel();

        let (selected, _) = builder.build_with_limit(0);
        assert_eq!(selected.unwrap().request.request_ids, [1]);
        assert_eq!(builder.len(), 1);
        builder.reset();
        assert!(builder.entries.is_empty());
        assert!(matches!(
            cancelled.try_recv(),
            Ok(Err(Error::StringError(message))) if message == "BatchCommands request cancelled before selection"
        ));
    }

    /// client-go's `batchRecvLoop` warns about a response nobody waits for:
    /// outdated (no entry) or for a canceled request, with its progress.
    #[tokio::test]
    async fn receive_loop_warns_about_outdated_and_canceled_responses() {
        crate::logutil::test_capture::install();
        let pending = BatchPendingResponses::new();
        let cancelled = pending.register(81_002, "");
        drop(cancelled);
        let empty_response = || tikvpb::batch_commands_response::Response {
            cmd: Some(tikvpb::batch_commands_response::response::Cmd::Empty(
                tikvpb::BatchCommandsEmptyResponse::default(),
            )),
        };
        let mut log_context = BatchRecvLog {
            target: "store-81",
            connection_index: 3,
            forwarded_host: "",
            estimated_one_way_delay: Duration::from_millis(2),
            last_canceled_entry_log_time: None,
        };
        let summary = receive_batch_response_logged(
            &pending,
            tikvpb::BatchCommandsResponse {
                request_ids: vec![81_001, 81_002],
                responses: vec![empty_response(), empty_response()],
                ..Default::default()
            },
            &mut log_context,
            Instant::now(),
        )
        .unwrap();
        assert_eq!((summary.outdated, summary.cancelled), (1, 1));
        assert!(crate::logutil::test_capture::any(|line| {
            line
            == "WARN batchRecvLoop receives outdated response target=store-81 conn=3 forwardedHost= requestID=81001 estimatedOneWayDelay=2ms"
        }));
        let cancelled_line = "WARN batchRecvLoop receives response for canceled request target=store-81 conn=3 forwardedHost= requestID=81002 estimatedOneWayDelay=2ms tidbDetails=EntryProgress{";
        assert!(
            crate::logutil::test_capture::any(
                |line| line.starts_with(cancelled_line) && line.ends_with(" tikvDetails=")
            ),
            "{:?}",
            crate::logutil::test_capture::lines()
        );
        assert!(log_context.last_canceled_entry_log_time.is_some());
    }

    #[tokio::test]
    async fn source_test_batch_request_terminal_outcome() {
        let pending = BatchPendingResponses::new();
        let received = pending.register(1, "");
        let cancelled = pending.register(2, "");
        drop(cancelled);

        let summary = receive_batch_response(
            &pending,
            tikvpb::BatchCommandsResponse {
                request_ids: vec![2, 8, 1],
                responses: vec![
                    tikvpb::batch_commands_response::Response {
                        cmd: Some(tikvpb::batch_commands_response::response::Cmd::Empty(
                            tikvpb::BatchCommandsEmptyResponse { test_id: 2 },
                        )),
                    },
                    tikvpb::batch_commands_response::Response {
                        cmd: Some(tikvpb::batch_commands_response::response::Cmd::Empty(
                            tikvpb::BatchCommandsEmptyResponse { test_id: 8 },
                        )),
                    },
                    tikvpb::batch_commands_response::Response {
                        cmd: Some(tikvpb::batch_commands_response::response::Cmd::Empty(
                            tikvpb::BatchCommandsEmptyResponse { test_id: 1 },
                        )),
                    },
                ],
                ..Default::default()
            },
            "",
        )
        .expect("well-formed batch response");
        assert_eq!(
            summary,
            BatchReceiveSummary {
                delivered: 1,
                cancelled: 1,
                outdated: 1,
                highest_request_id: Some(8),
                transport_layer_load: 0,
            }
        );
        assert!(matches!(
            received.await,
            Ok(Ok(response)) if empty_response_id(response.as_ref()) == 1
        ));
    }

    #[tokio::test]
    async fn source_receive_loop_delivers_one_response_conversion_error() {
        let pending = BatchPendingResponses::new();
        let received = pending.register(1, "");
        let summary = receive_batch_response(
            &pending,
            tikvpb::BatchCommandsResponse {
                request_ids: vec![1],
                responses: vec![tikvpb::batch_commands_response::Response { cmd: None }],
                ..Default::default()
            },
            "",
        )
        .expect("the response itself was well formed");
        assert_eq!(summary.delivered, 1);
        assert!(matches!(
            received.await,
            Ok(Err(Error::StringError(message))) if message == "Unknown command response"
        ));
    }

    #[tokio::test]
    async fn source_malformed_batch_response_retires_valid_prefix_before_failure() {
        let pending = BatchPendingResponses::new();
        let mut first = pending.register(1, "");
        let mut missing = pending.register(2, "");

        let error = receive_batch_response(
            &pending,
            tikvpb::BatchCommandsResponse {
                request_ids: vec![1, 2],
                responses: vec![tikvpb::batch_commands_response::Response {
                    cmd: Some(tikvpb::batch_commands_response::response::Cmd::Empty(
                        tikvpb::BatchCommandsEmptyResponse { test_id: 1 },
                    )),
                }],
                ..Default::default()
            },
            "",
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "BatchCommands response has 2 request IDs but only 1 responses"
        );
        assert_eq!(error.summary.delivered, 1);
        assert_eq!(error.summary.outdated, 0);
        assert!(matches!(
            first.try_recv(),
            Ok(Ok(response)) if empty_response_id(response.as_ref()) == 1
        ));
        assert!(matches!(
            missing.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(pending.len(), 1);
    }

    #[tokio::test]
    async fn source_test_write_batch_commands_entry_progress() {
        let target = "source-test-publish-accounting";
        let connection_index = 29;
        let pending = BatchPendingResponses::new();
        let mut builder = BatchCommandsBuilder::new();
        let mut submitted = builder.push(empty(1), 0, "");
        let (outbound, mut receiver) = mpsc::channel(1);
        let (group, forwarded) = builder.build_with_limit(1);
        assert!(forwarded.is_empty());
        group
            .expect("direct group")
            .publish(&pending, &mut BatchOutbound::Queue(outbound.clone()), target, connection_index)
            .await
            .expect("open request stream channel");
        let request = receiver.recv().await.expect("published request");
        assert_eq!(request.request_ids, [1]);
        assert_eq!(
            pending.complete(
                1,
                BatchCommandResponse::Empty(tikvpb::BatchCommandsEmptyResponse { test_id: 1 })
            ),
            BatchResponseDisposition::Delivered
        );
        assert!(matches!(
            submitted.recv().await,
            Ok(Ok(response)) if empty_response_id(response.as_ref()) == 1
        ));

        let mut submitted = builder.push(empty(2), 0, "");
        let (outbound, receiver) = mpsc::channel(1);
        drop(receiver);
        let (group, _) = builder.build_with_limit(1);
        assert!(matches!(
            group
                .expect("second direct group")
                .publish(&pending, &mut BatchOutbound::Queue(outbound.clone()), target, connection_index)
                .await,
            Err(Error::StringError(message)) if message == "BatchCommands stream request channel closed"
        ));
        assert!(matches!(
            submitted.recv().await,
            Ok(Err(Error::StringError(message))) if message == "BatchCommands stream request channel closed"
        ));
        assert_eq!(
            pending.complete(
                2,
                BatchCommandResponse::Empty(tikvpb::BatchCommandsEmptyResponse { test_id: 2 })
            ),
            BatchResponseDisposition::Outdated
        );
        assert_eq!(
            crate::stats::batch_stream_request_counter_values(target, connection_index, false),
            (2, 2, 1, 0)
        );
    }

    #[tokio::test]
    async fn source_test_send_request_async_and_close_client_before_send() {
        let mut builder = BatchCommandsBuilder::new();
        let mut published = builder.push(empty(1), 0, "");
        let pending = BatchPendingResponses::new();
        let mut queued = builder.push(empty(2), 0, "");
        let (group, _) = builder.build_with_limit(1);
        let (outbound, _receiver) = mpsc::channel(1);
        group
            .expect("first group")
            .publish(&pending, &mut BatchOutbound::Queue(outbound.clone()), "test", 0)
            .await
            .expect("publish first request");

        builder.cancel(|| Error::StringError("batch client closed".to_owned()));
        assert!(matches!(
            queued.recv().await,
            Ok(Err(Error::StringError(message))) if message == "batch client closed"
        ));
        assert!(matches!(
            published.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn source_test_send_request_async_and_close_client_on_handle() {
        let client = KvRpcClient::new(
            vec![TikvClient::new(
                Channel::from_static("http://127.0.0.1:1").connect_lazy().into(),
            )],
            Duration::from_secs(1),
        );
        let dispatcher = Arc::new(BatchCommandsDispatcher::new(client, 2));
        let published = dispatcher.pending.register(1, "");
        let mut config = crate::config::TiKvClient::default();
        config.max_batch_size = 2;
        let worker = dispatcher.clone().spawn_worker(&config);

        worker.close();
        assert!(matches!(
            published.await,
            Ok(Err(Error::StringError(message))) if message == "batch client closed"
        ));

        let mut after_close = worker.submit(empty(2), 0, "").await;
        assert!(matches!(
            after_close.recv().await,
            Ok(Err(Error::StringError(message))) if message == "batch client closed"
        ));
    }

    #[tokio::test]
    async fn source_idle_batch_worker_retires_its_pool_before_the_next_submission() {
        let client = KvRpcClient::new(
            vec![TikvClient::new(
                Channel::from_static("http://127.0.0.1:1").connect_lazy().into(),
            )],
            Duration::from_secs(1),
        )
        .with_connection_info("127.0.0.1:1".to_owned(), 1);
        let cached = client.clone();
        let dispatcher = Arc::new(BatchCommandsDispatcher::new(client, 2));
        let mut config = crate::config::TiKvClient::default();
        config.max_batch_size = 2;
        let worker = dispatcher
            .clone()
            .spawn_worker_with_idle_timeout(&config, Duration::from_millis(5), false, None);

        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut after_idle = worker.submit(empty(1), 0, "").await;
        assert!(matches!(
            after_idle.recv().await,
            Ok(Err(Error::StringError(message))) if message == "batch client closed"
        ));
        // client-go marks the pool idle, so the next lookup recycles it.
        assert!(KvClient::is_idle(&cached));
    }

    /// Two homes' send loops share a store's queue (client-go's one
    /// `batchCommandsCh`): one home's pool closing leaves the queue to the
    /// other loop, and only the last loop to leave fails what is queued.
    #[tokio::test]
    async fn the_homes_of_a_store_serve_one_queue() {
        let pool = || {
            KvRpcClient::new(
                vec![TikvClient::new(Channel::from_static("http://127.0.0.1:1").connect_lazy().into())],
                Duration::from_secs(1),
            )
            .with_connection_info("127.0.0.1:1".to_owned(), 1)
        };
        let mut config = crate::config::TiKvClient::default();
        config.max_batch_size = 2;
        let queue = BatchQueue::new(&config);
        let first = Arc::new(BatchCommandsDispatcher::new(pool(), 2));
        let second = Arc::new(BatchCommandsDispatcher::new(pool(), 2));
        let first_worker = first.clone().spawn_worker_with_idle_timeout(
            &config,
            Duration::from_secs(60),
            false,
            Some(queue.clone()),
        );
        let second_worker = second.clone().spawn_worker_with_idle_timeout(
            &config,
            Duration::from_secs(60),
            false,
            Some(queue.clone()),
        );
        assert_eq!(queue.loops.load(Ordering::Acquire), 2);

        first.close_now();
        while !first_worker.task.is_finished() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(queue.loops.load(Ordering::Acquire), 1, "the closed home's loop left");

        // The other home's loop still takes from the queue: its request is
        // sent (on an unreachable connection), not failed as closed, as the
        // last loop to leave would fail it.
        let mut served = second_worker.submit(empty(1), 0, "").await;
        let answer = tokio::time::timeout(Duration::from_secs(10), served.recv()).await.unwrap();
        assert!(
            !matches!(&answer, Ok(Err(Error::StringError(message))) if message == "batch client closed"),
            "{answer:?}"
        );

        second.close_now();
        while !second_worker.task.is_finished() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(queue.loops.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn source_idle_deadline_does_not_interrupt_collection_after_a_head_arrives() {
        let dispatcher = Arc::new(BatchCommandsDispatcher::new(
            KvRpcClient::new(
                vec![TikvClient::new(
                    Channel::from_static("http://127.0.0.1:1").connect_lazy().into(),
                )],
                Duration::from_secs(1),
            ),
            2,
        ));
        dispatcher.transport_layer_load.store(1, Ordering::Release);
        let mut config = crate::config::TiKvClient::default();
        config.max_batch_size = 2;
        config.batch_wait_size = 2;
        config.max_batch_wait_time = Duration::from_millis(30);
        config.overload_threshold = 0;
        let worker = dispatcher
            .clone()
            .spawn_worker_with_idle_timeout(&config, Duration::from_millis(5), false, None);

        let _submitted = worker.submit(empty(1), 0, "").await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            !worker.task.is_finished(),
            "idle expiry must not interrupt source fetchMorePendingRequests"
        );
        drop(worker);
    }

    #[tokio::test]
    async fn source_test_random_restart_store_and_forwarding() {
        let target = "source-test-receive-accounting";
        let connection_index = 31;
        let pending = Arc::new(BatchPendingResponses::new());
        let (direct_completed_sender, direct_completed) = oneshot::channel();
        pending.register_sender_with_telemetry(
            1,
            "",
            direct_completed_sender,
            Arc::new(BatchRequestTelemetry::new(0, Instant::now())),
            Some(BatchStreamMetricLabels::new(
                target.to_owned(),
                connection_index,
                false,
            )),
        );
        let (direct_failed_sender, direct_failed) = oneshot::channel();
        pending.register_sender_with_telemetry(
            2,
            "",
            direct_failed_sender,
            Arc::new(BatchRequestTelemetry::new(0, Instant::now())),
            Some(BatchStreamMetricLabels::new(
                target.to_owned(),
                connection_index,
                false,
            )),
        );
        let mut forwarded_live = pending.register(3, "store-2");
        let transport_layer_load = Arc::new(AtomicU64::new(0));
        let responses = futures::stream::iter(vec![
            Ok(tikvpb::BatchCommandsResponse {
                request_ids: vec![1],
                transport_layer_load: 42,
                responses: vec![tikvpb::batch_commands_response::Response {
                    cmd: Some(tikvpb::batch_commands_response::response::Cmd::Empty(
                        tikvpb::BatchCommandsEmptyResponse { test_id: 1 },
                    )),
                }],
                ..Default::default()
            }),
            Err(tonic::Status::unavailable("direct stream failed")),
        ]);

        let failure = match run_batch_receive_loop(
            responses,
            pending.clone(),
            String::new(),
            target,
            connection_index,
            Arc::new(BatchStreamProgress::default()),
            Cancellation::default(),
            transport_layer_load.clone(),
            Arc::new(std::sync::RwLock::new(None)),
        )
        .await
        {
            BatchReceiveLoopExit::Failed(error) => error,
            BatchReceiveLoopExit::Stopped => panic!("the test stream was not cancelled"),
        };
        pending.fail_for_host("", || duplicate_batch_failure(&failure));
        assert_eq!(transport_layer_load.load(Ordering::Acquire), 42);
        assert!(matches!(
            direct_completed.await,
            Ok(Ok(response)) if empty_response_id(response.as_ref()) == 1
        ));
        assert!(matches!(
            direct_failed.await,
            Ok(Err(Error::GrpcAPI(status))) if status.code() == tonic::Code::Unavailable
        ));
        assert!(matches!(
            forwarded_live.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(
            crate::stats::batch_stream_request_counter_values(target, connection_index, false),
            (0, 2, 1, 0)
        );
    }

    #[test]
    fn source_test_inspect_pending_batch_requests() {
        let pending = BatchPendingResponses::new();
        let now = Instant::now();
        let confirmed = Arc::new(BatchStreamProgress::default());
        confirmed.observe_response_ids(&[5]);
        let unconfirmed = Arc::new(BatchStreamProgress::default());
        let mut receivers = Vec::new();

        let mut register = |id: u64, wait: Duration, progress: Arc<BatchStreamProgress>| {
            let arrived_at = now - wait;
            let telemetry = Arc::new(BatchRequestTelemetry::new(0, arrived_at));
            telemetry.mark_selected(arrived_at);
            telemetry.mark_send_started_for_test(1, arrived_at);
            let (sender, receiver) = oneshot::channel();
            let mut metrics = BatchStreamMetricLabels::new("diagnostic".to_owned(), 0, false);
            metrics.progress = progress;
            pending.register_sender_with_telemetry(id, "", sender, telemetry, Some(metrics));
            receivers.push(receiver);
        };

        register(1, Duration::from_secs(7 * 60 + 30), unconfirmed.clone());
        register(2, Duration::from_secs(5 * 60), confirmed.clone());
        register(3, Duration::from_secs(30), unconfirmed.clone());
        register(4, Duration::from_secs(4 * 60), confirmed);
        register(5, Duration::from_secs(6 * 60), unconfirmed);

        let mut inspected = pending.inspect(now);
        assert_eq!(inspected.len(), 1);
        let mut stats = inspected.remove(&0).unwrap();
        assert!(
            stats.oldest_progress.starts_with("EntryProgress{batch:"),
            "{}",
            stats.oldest_progress
        );
        stats.oldest_progress.clear();
        assert_eq!(
            stats,
            super::super::command::PendingBatchRequestStats {
                oldest_id: Some(1),
                oldest_wait: Some(Duration::from_secs(7 * 60 + 30)),
                oldest_received_by_tikv: false,
                oldest_canceled: false,
                oldest_progress: String::new(),
                slow_count: 5,
                slow_unconfirmed_count: 3,
                hanging_count: 4,
                hanging_unconfirmed_count: 2,
            }
        );
        assert_eq!(receivers.len(), 5);
    }

    #[tokio::test]
    async fn source_test_cancel_timeout_ret_err() {
        let target = "source-test-cancelled-entry-tail";
        let connection_index = 37;
        let pending = BatchPendingResponses::new();
        let telemetry = Arc::new(BatchRequestTelemetry::new(0, Instant::now()));
        telemetry.mark_selected(Instant::now());
        let (sender, receiver) = oneshot::channel();
        drop(receiver);
        pending.register_sender_with_telemetry(
            1,
            "",
            sender,
            telemetry,
            Some(BatchStreamMetricLabels::new(
                target.to_owned(),
                connection_index,
                false,
            )),
        );

        let summary = receive_batch_response(
            &pending,
            tikvpb::BatchCommandsResponse {
                request_ids: vec![1],
                responses: vec![tikvpb::batch_commands_response::Response {
                    cmd: Some(tikvpb::batch_commands_response::response::Cmd::Empty(
                        tikvpb::BatchCommandsEmptyResponse { test_id: 1 },
                    )),
                }],
                ..Default::default()
            },
            "",
        )
        .unwrap();
        assert_eq!(summary.cancelled, 1);
        assert_eq!(
            crate::stats::batch_stream_cancelled_entry_tail_samples(
                target,
                connection_index,
                false,
            ),
            1
        );
    }

    #[derive(Default)]
    struct RecordedHealthFeedback(Mutex<Vec<(u64, u64, i32)>>);

    impl ClientEventListener for RecordedHealthFeedback {
        fn on_health_feedback(&self, feedback: &kvrpcpb::HealthFeedback) {
            self.0.lock().unwrap().push((
                feedback.feedback_seq_no,
                feedback.store_id,
                feedback.slow_score,
            ));
        }
    }

    struct PanickingHealthFeedback;

    impl ClientEventListener for PanickingHealthFeedback {
        fn on_health_feedback(&self, _feedback: &kvrpcpb::HealthFeedback) {
            panic!("source receive-loop panic injection");
        }
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_request_TestBatchClientSendLoopPanic() {
        let pending = Arc::new(BatchPendingResponses::new());
        let (sender, receiver) = oneshot::channel();
        pending.register_sender_with_telemetry(
            9,
            "",
            sender,
            Arc::new(BatchRequestTelemetry::new(0, Instant::now())),
            None,
        );
        let listener: Arc<dyn ClientEventListener> = Arc::new(PanickingHealthFeedback);
        let exit = run_batch_receive_loop_recovering_panics(
            futures::stream::iter([
                Ok(tikvpb::BatchCommandsResponse {
                    request_ids: vec![9],
                    responses: vec![tikvpb::batch_commands_response::Response {
                        cmd: Some(tikvpb::batch_commands_response::response::Cmd::Empty(
                            tikvpb::BatchCommandsEmptyResponse { test_id: 1 },
                        )),
                    }],
                    health_feedback: Some(kvrpcpb::HealthFeedback::default()),
                    ..Default::default()
                }),
                Ok(tikvpb::BatchCommandsResponse {
                    request_ids: vec![9],
                    responses: vec![tikvpb::batch_commands_response::Response {
                        cmd: Some(tikvpb::batch_commands_response::response::Cmd::Empty(
                            tikvpb::BatchCommandsEmptyResponse { test_id: 2 },
                        )),
                    }],
                    ..Default::default()
                }),
            ]),
            pending.clone(),
            String::new(),
            "panic-recovery",
            0,
            Arc::new(BatchStreamProgress::default()),
            Cancellation::default(),
            Arc::new(AtomicU64::new(0)),
            Arc::new(std::sync::RwLock::new(Some(listener))),
        )
        .await;

        assert!(matches!(exit, BatchReceiveLoopExit::Failed(_)));
        assert!(matches!(
            receiver.await,
            Ok(Ok(response)) if empty_response_id(response.as_ref()) == 2
        ));
        assert_eq!(pending.len(), 0);
    }

    #[tokio::test]
    async fn source_test_panic_in_recv_loop() {
        let pending = Arc::new(BatchPendingResponses::new());
        let failed_before_recovery = pending.register(41, "");
        let completed_after_recovery = pending.register(42, "");
        let listener: Arc<dyn ClientEventListener> = Arc::new(PanickingHealthFeedback);

        let exit = run_batch_receive_loop_recovering_panics(
            futures::stream::iter([
                Ok(tikvpb::BatchCommandsResponse {
                    request_ids: vec![41],
                    responses: vec![tikvpb::batch_commands_response::Response {
                        cmd: Some(tikvpb::batch_commands_response::response::Cmd::Empty(
                            tikvpb::BatchCommandsEmptyResponse { test_id: 41 },
                        )),
                    }],
                    health_feedback: Some(kvrpcpb::HealthFeedback::default()),
                    ..Default::default()
                }),
                Ok(tikvpb::BatchCommandsResponse {
                    request_ids: vec![42],
                    responses: vec![tikvpb::batch_commands_response::Response {
                        cmd: Some(tikvpb::batch_commands_response::response::Cmd::Empty(
                            tikvpb::BatchCommandsEmptyResponse { test_id: 42 },
                        )),
                    }],
                    ..Default::default()
                }),
            ]),
            pending.clone(),
            String::new(),
            "source-test-panic-in-recv-loop",
            0,
            Arc::new(BatchStreamProgress::default()),
            Cancellation::default(),
            Arc::new(AtomicU64::new(0)),
            Arc::new(std::sync::RwLock::new(Some(listener))),
        )
        .await;

        assert!(matches!(exit, BatchReceiveLoopExit::Failed(_)));
        pending.fail_for_host("", || {
            Error::StringError("BatchCommands stream request channel closed".to_owned())
        });
        assert!(matches!(
            failed_before_recovery.await,
            Ok(Err(Error::StringError(message)))
                if message == "BatchCommands stream request channel closed"
        ));
        assert!(matches!(
            completed_after_recovery.await,
            Ok(Ok(response)) if empty_response_id(response.as_ref()) == 42
        ));
        assert_eq!(pending.len(), 0);
    }

    #[tokio::test]
    async fn source_short_response_recovers_without_retiring_the_missing_suffix() {
        let pending = Arc::new(BatchPendingResponses::new());
        let first = pending.register(1, "");
        let second = pending.register(2, "");

        let exit = run_batch_receive_loop_recovering_panics(
            futures::stream::iter([
                Ok(tikvpb::BatchCommandsResponse {
                    request_ids: vec![1, 2],
                    responses: vec![tikvpb::batch_commands_response::Response {
                        cmd: Some(tikvpb::batch_commands_response::response::Cmd::Empty(
                            tikvpb::BatchCommandsEmptyResponse { test_id: 1 },
                        )),
                    }],
                    ..Default::default()
                }),
                Ok(tikvpb::BatchCommandsResponse {
                    request_ids: vec![2],
                    responses: vec![tikvpb::batch_commands_response::Response {
                        cmd: Some(tikvpb::batch_commands_response::response::Cmd::Empty(
                            tikvpb::BatchCommandsEmptyResponse { test_id: 2 },
                        )),
                    }],
                    ..Default::default()
                }),
            ]),
            pending.clone(),
            String::new(),
            "malformed-recovery",
            0,
            Arc::new(BatchStreamProgress::default()),
            Cancellation::default(),
            Arc::new(AtomicU64::new(0)),
            Arc::new(std::sync::RwLock::new(None)),
        )
        .await;

        assert!(matches!(exit, BatchReceiveLoopExit::Failed(_)));
        assert!(matches!(
            first.await,
            Ok(Ok(response)) if empty_response_id(response.as_ref()) == 1
        ));
        assert!(matches!(
            second.await,
            Ok(Ok(response)) if empty_response_id(response.as_ref()) == 2
        ));
        assert_eq!(pending.len(), 0);
    }

    #[tokio::test]
    async fn source_send_loop_recovers_panics_and_keeps_collecting() {
        let client = KvRpcClient::new(
            vec![TikvClient::new(
                Channel::from_static("http://127.0.0.1:1").connect_lazy().into(),
            )],
            Duration::from_secs(1),
        );
        let dispatcher = Arc::new(BatchCommandsDispatcher::new(client, 2));
        dispatcher
            .panic_next_send_loop
            .store(true, Ordering::Release);
        let mut config = crate::config::TiKvClient::default();
        config.max_batch_size = 2;
        let worker = dispatcher.spawn_worker(&config);

        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        assert!(
            !worker.task.is_finished(),
            "the recovered send loop must restart and wait for work"
        );
        worker.close();
    }

    static LOCAL_SPAWNS: AtomicUsize = AtomicUsize::new(0);

    /// On the embedder's goroutines, a stream's receive loop is a goroutine
    /// kept on the dialing thread (beside its connection), not a tokio task
    /// the thread polls behind its other tasks: a response readies its caller
    /// there, as client-go's `batchRecvLoop` readies it on its P.
    /// (Installs the process-wide spawner: nextest runs it alone.)
    #[tokio::test]
    async fn a_streams_receive_loop_is_a_local_goroutine() {
        crate::go::set_spawner(crate::go::Spawner {
            applies: || true,
            spawn: |job| drop(tokio::spawn(job)),
            spawn_local: |job| {
                LOCAL_SPAWNS.fetch_add(1, Ordering::SeqCst);
                drop(tokio::spawn(job));
            },
            gosched: || {},
            sleep: |wait| Box::pin(tokio::time::sleep(wait)),
        });
        let (mut server, _) = crate::store::mockserver::start_mock_tikv_service()
            .await
            .unwrap();
        let address = server.addr().unwrap();
        let channel = Channel::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let dispatcher = Arc::new(BatchCommandsDispatcher::new(
            KvRpcClient::new(vec![TikvClient::new(channel.into())], Duration::from_secs(1)),
            4,
        ));
        let worker = dispatcher.clone().spawn_worker(&crate::config::TiKvClient::default());
        let before = LOCAL_SPAWNS.load(Ordering::SeqCst);
        let mut submission = worker.submit(empty(1), 0, "").await;
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), submission.recv()).await,
            Ok(Ok(Ok(response))) if response.is::<tikvpb::BatchCommandsEmptyResponse>()
        ));
        assert_eq!(LOCAL_SPAWNS.load(Ordering::SeqCst) - before, 1, "the receive loop");
        dispatcher.close().await;
        drop(worker);
        server.stop().await.unwrap();
    }

    #[tokio::test]
    async fn source_send_loop_panic_preserves_entries_collected_before_recovery() {
        let (mut server, _) = crate::store::mockserver::start_mock_tikv_service()
            .await
            .unwrap();
        let address = server.addr().unwrap();
        let channel = Channel::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let dispatcher = Arc::new(BatchCommandsDispatcher::new(
            KvRpcClient::new(vec![TikvClient::new(channel.into())], Duration::from_secs(1)),
            4,
        ));
        dispatcher
            .panic_after_collect
            .store(true, Ordering::Release);
        let mut config = crate::config::TiKvClient::default();
        config.max_batch_size = 4;
        let worker = dispatcher.clone().spawn_worker(&config);

        let mut collected_before_panic = worker.submit(empty(1), 0, "").await;
        tokio::task::yield_now().await;
        let mut wake_recovered_loop = worker.submit(empty(2), 0, "").await;
        for submission in [&mut collected_before_panic, &mut wake_recovered_loop] {
            assert!(matches!(
                tokio::time::timeout(Duration::from_secs(1), submission.recv()).await,
                Ok(Ok(Ok(response))) if response.is::<tikvpb::BatchCommandsEmptyResponse>()
            ));
        }

        dispatcher.close().await;
        drop(worker);
        server.stop().await.unwrap();
    }

    #[tokio::test]
    async fn source_test_fast_fail_when_no_available_conn() {
        let pending = Arc::new(BatchPendingResponses::new());
        let cancellation = Cancellation::default();
        let stream = BatchCommandsStream {
            forwarded_host: String::new(),
            target: "fast-fail".to_owned(),
            stream_labels: Arc::new(BatchStreamMetricLabels::new(
                "fast-fail".to_owned(),
                0,
                false,
            )),
            pending,
            state: Arc::new(AsyncMutex::new(BatchStreamState { outbound: None })),
            outbound_ready: Arc::new(AtomicBool::new(false)),
            ready: Arc::new(tokio::sync::Notify::new()),
            cancellation,
            supervisor: LoopTask::Spawned(crate::go::spawn(futures::future::pending())),
        };
        let mut builder = BatchCommandsBuilder::new();
        let mut submission = builder.push(empty(1), 0, "");
        let (group, forwarded) = builder.build_with_limit(1);
        assert!(forwarded.is_empty());

        let error = stream
            .publish(group.expect("one direct group"), true)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "no available connections");
        assert!(matches!(
            submission.recv().await,
            Ok(Err(Error::StringError(message))) if message == "no available connections"
        ));
    }

    #[cfg(not(feature = "nextgen"))]
    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_integration_tests_health_feedback_test_TestGetHealthFeedback() {
        let client = KvRpcClient::new(
            vec![TikvClient::new(
                Channel::from_static("http://127.0.0.1:1").connect_lazy().into(),
            )],
            Duration::from_secs(1),
        );
        let replaced = Arc::new(RecordedHealthFeedback::default());
        let active = Arc::new(RecordedHealthFeedback::default());
        client.set_event_listener(replaced.clone());
        client.set_event_listener(active.clone());

        let responses = (1..=3).map(|feedback_seq_no| {
            Ok(tikvpb::BatchCommandsResponse {
                health_feedback: Some(kvrpcpb::HealthFeedback {
                    feedback_seq_no,
                    store_id: 41,
                    slow_score: 1,
                    ..Default::default()
                }),
                ..Default::default()
            })
        });
        let _ = run_batch_receive_loop(
            futures::stream::iter(responses),
            Arc::new(BatchPendingResponses::new()),
            String::new(),
            "test",
            0,
            Arc::new(BatchStreamProgress::default()),
            Cancellation::default(),
            Arc::new(AtomicU64::new(0)),
            client.event_listener(),
        )
        .await;

        assert!(replaced.0.lock().unwrap().is_empty());
        assert_eq!(
            *active.0.lock().unwrap(),
            [(1, 41, 1), (2, 41, 1), (3, 41, 1)]
        );
    }

    #[tokio::test]
    async fn source_receive_loop_records_slow_and_tikv_send_tail_metrics() {
        let target = "source-tail-metrics";
        let connection_index = 17;
        let tikv_send_time_ns = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .saturating_sub(Duration::from_millis(30))
            .as_nanos()
            .try_into()
            .unwrap();
        let responses = Box::pin(futures::stream::once(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            Ok(tikvpb::BatchCommandsResponse {
                tikv_send_time_ns,
                ..Default::default()
            })
        }));

        let _ = run_batch_receive_loop(
            responses,
            Arc::new(BatchPendingResponses::new()),
            String::new(),
            target,
            connection_index,
            Arc::new(BatchStreamProgress::default()),
            Cancellation::default(),
            Arc::new(AtomicU64::new(0)),
            Arc::new(std::sync::RwLock::new(None)),
        )
        .await;

        let (receive, receive_tail, tikv_send_tail) =
            crate::stats::batch_stream_metric_sample_counts(target, connection_index, false);
        assert!(receive >= 1);
        assert!(receive_tail >= 1);
        assert!(tikv_send_tail >= 1);
    }

    /// client-go `recreateStreamingClient`: the stream that did not win the
    /// connection's epoch is recreated too, and sends again.
    #[tokio::test]
    async fn a_sibling_stream_sends_again_after_another_stream_won_the_recovery() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind test server port");
        let address = listener.local_addr().expect("test server address");
        drop(listener);
        let (_shutdown, shutdown_requested) = oneshot::channel::<()>();
        tokio::spawn(async move {
            Server::builder()
                .add_service(BatchOnlyServer {
                    service: BatchOnlyService {
                        metadata: Arc::default(),
                        client_send_times: Arc::default(),
                        core: Arc::new(super::super::mockserver::MockServerCore::default()),
                        close_after_first_stream: true,
                        served_streams: Arc::new(AtomicUsize::new(0)),
                    },
                })
                .serve_with_shutdown(address, async move {
                    let _ = shutdown_requested.await;
                })
                .await
        });
        let endpoint = Endpoint::from_shared(format!("http://{address}")).expect("valid test endpoint");
        let channel = loop {
            match endpoint.connect().await {
                Ok(channel) => break channel,
                Err(_) => tokio::time::sleep(Duration::from_millis(5)).await,
            }
        };
        let dispatcher = Arc::new(BatchCommandsDispatcher::new(
            KvRpcClient::new(vec![TikvClient::new(channel.into())], Duration::from_secs(1)),
            8,
        ));
        let mut config = crate::config::TiKvClient::default();
        config.max_batch_size = 8;
        let worker = dispatcher.clone().spawn_worker(&config);
        // The server closes this stream after its answer. The epoch keeps
        // moving meanwhile, so another stream always won the recovery.
        let epoch = dispatcher.connection_epoch(0);
        let winner = tokio::spawn(async move {
            loop {
                epoch.fetch_add(1, Ordering::AcqRel);
                tokio::task::yield_now().await;
            }
        });
        let mut first = worker.submit(empty(11), 0, "").await;
        let _ = tokio::time::timeout(Duration::from_secs(5), first.recv()).await.expect("answered");
        tokio::time::sleep(Duration::from_millis(100)).await;
        winner.abort();
        for id in 12..15 {
            let mut again = worker.submit(empty(id), 0, "").await;
            assert!(
                matches!(tokio::time::timeout(Duration::from_secs(5), again.recv()).await, Ok(Ok(Ok(_)))),
                "request {id} is answered on the recreated stream"
            );
        }
    }

    /// Requests that wait for a stream's opening when it fails never reached
    /// the store: they fail with the stream instead of waiting for an answer.
    #[tokio::test]
    async fn a_failed_opening_hands_back_the_requests_waiting_for_it() {
        let waiting = [vec![5, 6], vec![7]]
            .map(|request_ids| EncodedBatchCommandsRequest { request_ids, ..Default::default() });
        let state = AsyncMutex::new(BatchStreamState {
            outbound: Some(BatchOutbound::Opening(waiting.into())),
        });
        let (_guard, unsent) = begin_batch_recovery(
            Arc::new(AsyncMutex::new(())),
            &state,
            &AtomicBool::new(true),
            &tokio::sync::Notify::new(),
        )
        .await;
        assert_eq!(unsent, [5, 6, 7]);
        assert!(state.lock().await.outbound.is_none());
    }

    #[tokio::test]
    async fn source_test_batch_client_recover_after_server_restart() {
        crate::logutil::test_capture::install();
        let metadata = Arc::new(Mutex::new(Vec::new()));
        let client_send_times = Arc::new(Mutex::new(Vec::new()));
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind test server port");
        let address = listener.local_addr().expect("test server address");
        drop(listener);

        let (shutdown, shutdown_requested) = oneshot::channel();
        let server_metadata = metadata.clone();
        let server_client_send_times = client_send_times.clone();
        let server = tokio::spawn(async move {
            Server::builder()
                .add_service(BatchOnlyServer {
                    service: BatchOnlyService {
                        metadata: server_metadata,
                        client_send_times: server_client_send_times,
                        core: Arc::new(super::super::mockserver::MockServerCore::default()),
                        close_after_first_stream: true,
                        served_streams: Arc::new(AtomicUsize::new(0)),
                    },
                })
                .serve_with_shutdown(address, async move {
                    let _ = shutdown_requested.await;
                })
                .await
        });

        let endpoint = format!("http://{address}");
        let channel = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let endpoint = Endpoint::from_shared(endpoint.clone())
                    .expect("valid test endpoint")
                    .connect_timeout(Duration::from_millis(20));
                match endpoint.connect().await {
                    Ok(channel) => break channel,
                    Err(_) => tokio::time::sleep(Duration::from_millis(5)).await,
                }
            }
        })
        .await
        .expect("test server starts promptly");

        let client = KvRpcClient::new(
            vec![
                TikvClient::new(channel.clone().into()),
                TikvClient::new(channel.clone().into()),
            ],
            Duration::from_secs(1),
        );
        let dispatcher = Arc::new(BatchCommandsDispatcher::new(client, 8));
        let mut config = crate::config::TiKvClient::default();
        config.max_batch_size = 8;
        let worker = dispatcher.clone().spawn_worker(&config);
        let mut direct = worker.submit(empty(11), 0, "").await;
        let mut forwarded = worker.submit(empty(22), 0, "store-2").await;
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), direct.recv()).await,
            Ok(Ok(Ok(response))) if empty_response_id(response.as_ref()) == 0
        ));
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), forwarded.recv()).await,
            Ok(Ok(Ok(response))) if empty_response_id(response.as_ref()) == 0
        ));

        // The first server-side stream closes after responding. A later
        // direct request must use the supervisor's recreated stream.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut reopened = worker.submit(empty(33), 0, "").await;
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), reopened.recv()).await,
            Ok(Ok(Ok(response))) if empty_response_id(response.as_ref()) == 0
        ));
        // client-go `recreateStreamingClientOnce`'s success line. The
        // recreated stream opens once a request reaches it (the test server
        // answers headers with its first response), so send a few more.
        for id in 34..38 {
            let mut more = worker.submit(empty(id), 0, "").await;
            let _ = tokio::time::timeout(Duration::from_secs(1), more.recv()).await;
        }
        let target = dispatcher.client.batch_metric_target();
        let recreated = format!(
            "INFO batchRecvLoop re-create streaming success target={target} forwardedHost="
        );
        for _ in 0..700 {
            if crate::logutil::test_capture::any(|line| line.starts_with(&recreated)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            crate::logutil::test_capture::any(|line| line.starts_with(&recreated)),
            "{:?}",
            crate::logutil::test_capture::lines()
        );

        let direct_client = KvRpcClient::new(
            vec![TikvClient::new(channel.clone().into())],
            Duration::from_secs(1),
        )
        .with_batch_worker(&config);
        let response = KvClient::dispatch(
            &direct_client,
            &crate::proto::kvrpcpb::GetRequest {
                key: b"normal-dispatch".to_vec(),
                ..Default::default()
            },
        )
        .await
        .expect("normal batchable dispatch");
        assert_eq!(
            response
                .downcast::<crate::proto::kvrpcpb::GetResponse>()
                .expect("typed normal dispatch response")
                .value,
            b"normal-dispatch"
        );

        dispatcher.close().await;
        drop(worker);
        drop(direct_client);
        let metadata = metadata.lock().unwrap().clone();
        assert!(metadata.len() >= 3);
        assert!(metadata.contains(&(None, Some("1".to_owned()))));
        assert!(metadata.contains(&(Some("store-2".to_owned()), Some("1".to_owned()))));
        assert!(
            metadata
                .iter()
                .filter(|(forwarded_host, connection_index)| {
                    forwarded_host.is_none() && connection_index.as_deref() == Some("1")
                })
                .count()
                >= 2,
            "the direct stream must have been recreated"
        );
        assert!(
            client_send_times
                .lock()
                .unwrap()
                .iter()
                .all(|timestamp| *timestamp > 0),
            "every published BatchCommands envelope carries client_send_time_ns"
        );

        shutdown.send(()).expect("test server is still running");
        server
            .await
            .expect("test server task completes")
            .expect("test server stops cleanly");
    }
    #[tokio::test]
    async fn register_batch_after_fail_all_rejects_and_fails_entries() {
        let pending = BatchPendingResponses::with_connections(2);
        let (tx, rx) = oneshot::channel();
        let telemetry = Arc::new(BatchRequestTelemetry::new(0, Instant::now()));
        let labels = Arc::new(BatchStreamMetricLabels::new("127.0.0.1:20160".to_owned(), 0, false));

        assert_eq!(
            pending.fail_all(|| Error::StringError("batch client closed".to_owned())),
            0
        );
        let registered = pending.register_batch_for_connection(
            0,
            "",
            &labels,
            std::iter::once((1, tx, telemetry)),
        );
        assert!(!registered);
        assert_eq!(pending.len(), 0);
        let err = rx.await.expect("sender must deliver error").unwrap_err();
        assert!(err.to_string().contains("batch client closed"), "got {err}");
    }

}
