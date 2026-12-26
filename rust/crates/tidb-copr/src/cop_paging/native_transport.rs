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

//! Go `pkg/store/copr`'s read path over the node's client-rust store.
//!
//! The coprocessor keeps what Go's keeps: building region tasks over the
//! store's region cache (`buildCopTasks` over `SplitKeyRangesByLocations`),
//! paging, the coprocessor cache, rebuilding a task's ranges when the sender
//! returns a region error (`handleCopResponse`), and resolving the locks a
//! read meets (`handleLockErr`). Sending is the store's: client-go's
//! `RegionRequestSender.SendReq`, which picks the replica and retries the
//! failures and region errors it owns, charging the task's `Backoffer`. The
//! `Backoffer` carries the request's ctx interceptors, so TopSQL's KV-exec
//! counter sees every RPC, retries included (Go
//! `distsql.WithSQLKvExecCounterInterceptor`).
//!
//! Tasks split at the cached region's buckets (Go `SplitKeyRangesByBuckets`),
//! a newer bucket version reported by TiKV refreshes them in the background
//! (`UpdateBucketsIfNeeded`), and "Request range exceeds bound" rebuilds a
//! task without buckets. A request that `checkStoreBatchCopr` admits batches
//! tasks by store; the children's responses are served through the parent's
//! channel and the children it did not serve run as tasks of their own
//! (`handleBatchCopResponse`).

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::query_transport::{QueryOperation, QueryTransport};
use tidb_kv::QueryResponseError;
use tidb_kv::QueryResultSubset;
use tidb_kv::CancelHandle;
use crate::copr_cache::CoprCache;
use crate::region_task::RegionTaskEpoch;
use crate::region_task::RegionTaskPeer;
use crate::region_task::RegionTaskTopology;
use crate::read_bytes_ema::ReadBytesEma;
use crate::region_task::RegionTaskEnvelope;
use tidb_kv::TransportRequest;
use crate::cop_store::{CopBackoffer, NativeCopStore};
use tidb_kv::lock::SnapshotLockSet;

use super::cop_request::{adjust_closest_replica_read, build_cop_iterator_request, validate_request};
use super::cop_iterator::DeliverError;
use super::cop_worker::{build_cop_tasks, BuildCopTaskOpt, CopResponse};
use super::{CopRuntimeConfig, ReadEngineGeneration};

/// Why a read stopped, as the statement reports it.
#[derive(Debug)]
pub(crate) enum NativeCopError {
    /// client-go's error, `CheckVisibility`'s included.
    Client(tikv_client::Error),
    /// A TiDB error raised on the request path (the runaway checker's).
    Terror(tidb_terror::TerrorError),
    /// Go's `Consume` panic of a response the statement's quota refuses.
    Killed(tidb_memory::KillStop),
    /// Go `ErrMaxKeysReadExceeded`.
    MaxKeysRead,
    /// Go `kv.ErrWriteConflict.FastGen("%s", otherErr)`.
    WriteConflict(String),
    /// Go `ctx.Err()` of a closed read.
    Cancelled,
    Other(String),
}

impl NativeCopError {
    /// Go `ErrMaxExecTimeExceeded.GenWithStackByArgs()`.
    pub(super) fn max_execution_time() -> Self {
        Self::Terror(tidb_exeerrors::ERR_MAX_EXEC_TIME_EXCEEDED.gen_with_stack_by_args(&[]))
    }
}

impl std::fmt::Display for NativeCopError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Client(error) => error.fmt(formatter),
            Self::Terror(error) => error.fmt(formatter),
            Self::Killed(stop) => QueryResponseError::from(stop.clone()).fmt(formatter),
            Self::MaxKeysRead => formatter.write_str(MAX_KEYS_READ_EXCEEDED),
            Self::WriteConflict(message) | Self::Other(message) => formatter.write_str(message),
            Self::Cancelled => formatter.write_str("context canceled"),
        }
    }
}

const MAX_KEYS_READ_EXCEEDED: &str = "tidb_max_keys_read limit exceeded";

impl From<tikv_client::Error> for NativeCopError {
    fn from(error: tikv_client::Error) -> Self {
        Self::Client(error)
    }
}

impl From<String> for NativeCopError {
    fn from(error: String) -> Self {
        Self::Other(error)
    }
}

/// client-go `ErrQueryInterruptedWithSignal` of a pending kill.
pub(crate) fn killed_error(signal: u32) -> NativeCopError {
    tikv_client::Error::QueryInterruptedWithSignal(tikv_client::error::QueryInterruptedWithSignalError { signal }).into()
}

impl From<NativeCopError> for QueryResponseError {
    fn from(error: NativeCopError) -> Self {
        match error {
            NativeCopError::MaxKeysRead => Self::Sql {
                code: tidb_errno::errcode::ErrMaxKeysReadExceeded,
                message: MAX_KEYS_READ_EXCEEDED.to_owned(),
            },
            NativeCopError::WriteConflict(message) => {
                Self::Sql { code: tidb_errno::errcode::ErrWriteConflict, message }
            }
            NativeCopError::Cancelled => Self::Cancelled,
            NativeCopError::Killed(stop) => stop.into(),
            // Go `handleTaskOnce`: `derr.ToTiDBErr(err)` of every send error.
            NativeCopError::Client(error) => {
                match tidb_store_driver_error::driver_error::to_tidb_err(&error) {
                    tidb_store_driver_error::driver_error::ConvertedDriverError::Terror(converted) => Self::Sql {
                        code: u16::try_from(converted.code().value())
                            .expect("registered storage error fits the MySQL protocol"),
                        // The client reads Go's `terror.ToSQLError`
                        // message (`GetMsg()`), not `Error()`'s
                        // `[class:code]` form.
                        message: converted.message().to_owned(),
                    },
                    _ => Self::Source(error.to_string()),
                }
            }
            // Go `kvStore.CheckVisibility` -> `ToTiDBErr`: `ErrTxnAbortedByGC`
            // (9006) or `ErrPDServerTimeout`.
            NativeCopError::Terror(error) => Self::Sql {
                code: u16::try_from(error.code().value()).expect("registered TiDB error fits the MySQL protocol"),
                message: error.message().to_owned(),
            },
            NativeCopError::Other(message) => Self::Source(message),
        }
    }
}


/// Go `buildCopTasks`' view of one located region: its epoch, bounds and the
/// leader peer the first send goes to.
pub(super) fn region_topology(region: &tikv_client::RegionWithLeader) -> RegionTaskTopology<'_> {
    let epoch = region.region.region_epoch.clone().unwrap_or_default();
    let peer = region
        .leader
        .as_ref()
        .or_else(|| region.region.peers.first())
        .map(|peer| RegionTaskPeer {
            id: peer.id,
            store_id: peer.store_id,
            role: peer.role,
            is_witness: peer.is_witness,
        });
    // Go `SplitKeyRangesByBuckets` over the cached region's buckets
    // (`loc.Buckets`, whose keys include the region's own bounds).
    let bucket_keys = region.bucket_keys_inside().map(Into::into).collect();
    let buckets_version = region.buckets.as_ref().map_or(0, |buckets| buckets.version);
    RegionTaskTopology {
        region_id: region.region.id,
        region_epoch: Some(RegionTaskEpoch {
            conf_ver: epoch.conf_ver,
            version: epoch.version,
        }),
        store_batch_eligible: region.leader.is_some(),
        peer,
        start_key: region.region.start_key.as_slice().into(),
        end_key: region.region.end_key.as_slice().into(),
        bucket_keys,
        buckets_version,
    }
}

/// Go `copr.CopClient` over the node's client-rust store.
pub struct NativeCopTransport<S: ?Sized> {
    store: Arc<S>,
    config: CopRuntimeConfig,
    event_callback: Option<tidb_trxevents::EventCallback>,
}

impl<S: NativeCopStore + ?Sized> NativeCopTransport<S> {
    /// A transport over `store` with `config`'s timeout, cache and paging
    /// policy.
    #[must_use]
    pub fn new(store: Arc<S>, config: CopRuntimeConfig) -> Self {
        Self {
            store,
            config,
            event_callback: None,
        }
    }

    /// Go `CopClient.BuildCopIterator`: the read's tasks and what its workers
    /// share. The inner error is the read's own, which its response reports.
    pub(super) fn build_cop_iterator(
        &self,
        request: &TransportRequest,
        mut metadata: tidb_kv::KvRequestMetadata,
    ) -> Result<Result<NativeCopResponse<S>, NativeCopError>, String> {
        let cancellation = Arc::clone(
            request
                .request_cancellation()
                .map_err(|e| format!("{e:?}"))?,
        );
        build_cop_iterator_request(&mut metadata);
        validate_request(&metadata)?;
        // Go `CopClient.Send`: `ctx = context.WithValue(ctx,
        // tikv.TxnStartKey(), req.StartTs)` for the whole iterator, its task
        // building, sends, backoffers and lock resolution.
        let kv_context = request.kv_context().with_txn_start_ts(metadata.start_ts);
        let cache = match self.config.shared_cache.clone() {
            Some(cache) => Some(cache),
            None => CoprCache::from_optional_config(self.config.cache.as_ref())
                .map_err(|error| error.to_string())?,
        };
        let bound_at = request.bound_at().map_err(|e| format!("{e:?}"))?;
        // Go copr's `ctx`: the request scope, bounded by the query deadline
        // when the statement has one.
        let call = if metadata.max_execution_time_ms > 0 {
            let deadline = bound_at + Duration::from_millis(metadata.max_execution_time_ms);
            tidb_gocontext::Context::with_deadline(&cancellation.context(), deadline).0
        } else {
            cancellation.context()
        };
        let build_cop_tasks_region = tidb_tracing::start_thread_region("copr.buildCopTasks");
        let build_started = std::time::Instant::now();
        let tasks = {
            let key_ranges = metadata
                .key_ranges
                .as_ref()
                .ok_or_else(|| "a coprocessor request without ranges".to_owned())?;
            let hints = opt_row_hint(metadata.request_source.internal).then(|| key_ranges.row_count_hints());
            // Here we build the task by partition, not directly by region:
            // several small partitions may share one region.
            let mut tasks = Ok(Vec::new());
            for (index, ranges) in key_ranges.partitions().iter().enumerate() {
                let built = build_cop_tasks(
                    self.store.as_ref(),
                    &metadata,
                    &kv_context,
                    &call,
                    ranges,
                    hints.and_then(|hints| hints.get(index)).map(Vec::as_slice),
                    (key_ranges.partitions().len() == 1).then_some(key_ranges),
                    BuildCopTaskOpt::default(),
                );
                match (&mut tasks, built) {
                    (Ok(tasks), Ok(built)) if tasks.is_empty() => *tasks = built,
                    (Ok(tasks), Ok(built)) => tasks.extend(built),
                    (_, Err(error)) => {
                        tasks = Err(error);
                        break;
                    }
                    (Err(_), Ok(_)) => unreachable!("the first error ends the build"),
                }
            }
            tasks
        };
        build_cop_tasks_region.end();
        let build_task_elapsed = build_started.elapsed();
        // Go `BuildCopIterator`: retries stay flat.
        metadata.store_batch_size = 0;
        adjust_closest_replica_read(&mut metadata, tasks.as_ref().map_or(0, Vec::len));
        let tasks = match tasks {
            Ok(tasks) => tasks,
            Err(error) => return Ok(Err(error)),
        };
        // Go `pickKeysReadCounter`: a request without the statement's shared
        // counter still enforces its cap, over a counter of its own.
        if metadata.max_keys_read > 0 && metadata.max_keys_read_counter.is_none() {
            metadata.max_keys_read_counter = Some(Arc::default());
        }
        let keep_order = metadata.keep_order;
        // Go `CoprReqTimeout`; a task carrying `tikvClientReadTimeout` waits
        // that instead (`handleTaskOnce`).
        let timeout = self.config.default_timeout;
        let mut snapshot_locks = SnapshotLockSet::default();
        if !metadata.is_staleness {
            // A read passes over its own transaction's locks.
            snapshot_locks.ignore_lock(metadata.start_ts);
        }
        // Go's copr workers inherit `distsql.Select`'s ctx and its span.
        let trace_parent = tidb_tracing::current_span();
        let shared = Arc::new(NativeCopShared {
            store: Arc::clone(&self.store),
            cluster_id: self.store.cluster_id(),
            trace_parent,
            event_callback: self.event_callback.clone(),
            cancellation,
            call,
            rpc_interceptor: request.rpc_interceptor(),
            kv_context,
            variables: request.variables(),
            timeout,
            metadata: Arc::new(metadata),
            keep_order,
            snapshot_locks: tidb_goruntime::sync::Mutex::new(snapshot_locks),
            build_task_elapsed,
            cache,
            ema: ReadBytesEma::new(self.config.seed_read_bytes),
            generation: self.config.read_engine_generation,
            paging_task_idx: AtomicU32::new(0),
            store_batched_num: AtomicU64::new(0),
            store_batched_fallback_num: AtomicU64::new(0),
            // Go `copIterator.stats`, made under `EnableCollectExecutionInfo`.
            collect_execution_info: tidb_config::config_tree::config::get_global_config()
                .instance
                .enable_collect_execution_info
                .load(),
            unconsumed_stats: Default::default(),
        });
        Ok(Ok(NativeCopResponse::new(shared, tasks.into())))
    }
}

impl<S: NativeCopStore + ?Sized> QueryTransport for NativeCopTransport<S> {
    type Response = super::CopIterator<NativeCopResponse<S>>;

    fn set_event_callback(&mut self, callback: Option<tidb_trxevents::EventCallback>) {
        self.event_callback = callback;
    }

    fn send(
        &mut self,
        request: &TransportRequest,
        operation: QueryOperation,
    ) -> Result<Option<Self::Response>, String> {
        let metadata = request.metadata_for_send().map_err(|e| format!("{e:?}"))?;
        let supported = match operation {
            QueryOperation::Select | QueryOperation::SelectWithRuntimeStats => {
                metadata.request_type == tidb_kv::RequestType::Dag
            }
            QueryOperation::Analyze => metadata.request_type == tidb_kv::RequestType::Analyze,
            QueryOperation::Checksum => metadata.request_type == tidb_kv::RequestType::Checksum,
        };
        if !supported {
            return Err(format!(
                "unsupported coprocessor operation {:?}",
                operation
            ));
        }
        let source = match self.build_cop_iterator(request, metadata.clone())? {
            Ok(source) => source,
            Err(error) => return Ok(Some(super::CopIterator::failed(error.into()))),
        };
        Ok(Some(super::CopIterator::new(
            source,
            Some(super::cop_iterator::start_concurrent::<NativeCopResponse<S>>),
            request.cop_lite_worker(),
            request.session_mem_tracker(),
        )))
    }
}

/// Go `copIteratorWorker.setRequestAttemptLimiter`'s callback: the query's
/// limiter of the store an attempt goes to, or else the limiter its requests
/// share.
pub(super) struct CopRequestAttemptLimiter {
    metadata: Arc<tidb_kv::KvRequestMetadata>,
    /// Go `worker.finishCh`.
    finish: tidb_gocontext::Context,
    /// Go `worker.stats.recordLimiterWait`.
    wait_stats: tidb_goruntime::sync::Mutex<tidb_kv::LimiterWaitStats>,
    /// The request, for the failpoints of its attempts.
    request: Option<tidb_proto::CoprocessorRequest>,
}

impl CopRequestAttemptLimiter {
    pub(super) fn new(
        metadata: Arc<tidb_kv::KvRequestMetadata>,
        finish: tidb_gocontext::Context,
        request: Option<tidb_proto::CoprocessorRequest>,
    ) -> Self {
        Self {
            metadata,
            finish,
            wait_stats: Default::default(),
            request,
        }
    }

    /// What the send's attempts waited.
    pub(super) fn waited(&self) -> tidb_kv::LimiterWaitStats {
        *self.wait_stats.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// `failpoint.InjectCall("onBeforeSendReqCtx", req)`, once admitted.
    fn admitted(&self, limiter: Arc<tidb_kv::CoprRequestLimiter>) -> tikv_client::AttemptToken {
        if let Some(mut request) = self.request.clone() {
            tidb_failpoint::inject_call(ON_BEFORE_SEND_REQ_CTX, &mut request);
        }
        tikv_client::AttemptToken::new(limiter)
    }
}

impl tikv_client::RequestAttemptLimiter for CopRequestAttemptLimiter {
    fn acquire(&self, store_id: u64) -> tikv_client::AttemptAdmission<'_> {
        use tikv_client::AttemptAdmission::{Now, Wait};
        if let Some(request) = self.request.clone() {
            tidb_failpoint::inject_call(ON_BEFORE_ACQUIRE_COPR_REQUEST_LIMITER, &mut (request, store_id));
        }
        let limiter = match &self.metadata.query_cop_store_limiter {
            Some(query) => query.get_store_limiter(store_id),
            None => self.metadata.copr_request_limiter.clone(),
        };
        let Some(limiter) = limiter else {
            return Now(Ok(None));
        };
        // Go `errCoprRequestLimiterFinished`: the iterator closed, and
        // nothing reads what its task ends with.
        let finished = || tikv_client::Error::ContextCanceled;
        if self.finish.err().is_some() {
            return Now(Err(finished()));
        }
        if limiter.try_acquire() {
            return Now(Ok(Some(self.admitted(limiter))));
        }
        Wait(Box::pin(async move {
            let started = std::time::Instant::now();
            if limiter.acquire_with_context(std::future::pending(), self.finish.done_async()).await {
                return Err(finished());
            }
            self.wait_stats
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .record(u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX));
            Ok(Some(self.admitted(limiter)))
        }))
    }
}

pub(super) const ON_BEFORE_SEND_REQ_CTX: &str = "github.com/pingcap/tidb/pkg/store/copr/onBeforeSendReqCtx";
pub(super) const ON_BEFORE_ACQUIRE_COPR_REQUEST_LIMITER: &str =
    "github.com/pingcap/tidb/pkg/store/copr/onBeforeAcquireCoprRequestLimiter";

/// What the workers of one read share (Go `copIterator`).
pub(super) struct NativeCopShared<S: ?Sized> {
    pub(super) store: Arc<S>,
    pub(super) cluster_id: u64,
    /// A traced statement's `distsql.Select` span: Go's copr workers run
    /// with its ctx, and each task's backoffer takes it as its `bo.ctx`, so
    /// the client spans of the request's sends report under it.
    pub(super) trace_parent: Option<tidb_tracing::Span>,
    pub(super) event_callback: Option<tidb_trxevents::EventCallback>,
    pub(super) cancellation: Arc<CancelHandle>,
    pub(super) call: tidb_gocontext::Context,
    pub(super) rpc_interceptor: tidb_kv::RpcInterceptorOption,
    /// Go `bo.GetCtx()`'s statement values: the `RUDetails` and
    /// `ExecDetails` charged for every send and lock resolution of the read.
    pub(super) kv_context: tidb_kv::StatementKvContext,
    pub(super) variables: Option<Arc<tikv_client::Variables>>,
    pub(super) timeout: Duration,
    pub(super) metadata: Arc<tidb_kv::KvRequestMetadata>,
    pub(super) keep_order: bool,
    /// Go `ClientHelper`'s resolved and committed locks for this snapshot,
    /// shared by its tasks.
    pub(super) snapshot_locks: tidb_goruntime::sync::Mutex<SnapshotLockSet>,
    /// Go `copIterator.buildTaskElapsed`.
    pub(super) build_task_elapsed: Duration,
    /// Go `worker.store.coprCache`.
    pub(super) cache: Option<CoprCache>,
    /// Go `copIterator.ema`: the read's byte prediction, over all its tasks.
    pub(super) ema: ReadBytesEma,
    pub(super) generation: ReadEngineGeneration,
    /// Go `copIterator.pagingTaskIdx`.
    pub(super) paging_task_idx: AtomicU32,
    pub(super) store_batched_num: AtomicU64,
    pub(super) store_batched_fallback_num: AtomicU64,
    /// Go `copIterator.stats != nil`.
    pub(super) collect_execution_info: bool,
    /// Go `copIteratorRuntimeStats.stats`: the runtime stats no response
    /// carries to the reader, which takes them when it closes.
    unconsumed_stats: tidb_goruntime::sync::Mutex<Vec<Box<tidb_kv::ResponseRuntimeStats>>>,
}

impl<S: ?Sized> NativeCopShared<S> {
    /// Go `copIteratorRuntimeStats.append`.
    pub(super) fn append_unconsumed_stats(&self, stats: Option<Box<tidb_kv::ResponseRuntimeStats>>) {
        if let Some(stats) = stats {
            self.unconsumed_stats
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(stats);
        }
    }

    /// Takes back what `checkRespOOM` charged for responses no reader takes.
    pub(super) fn release_charge(&self, charge: i64) {
        if charge != 0 {
            if let Some(tracker) = &self.metadata.mem_tracker {
                let _ = tracker.consume(-charge);
            }
        }
    }
}

impl<S: NativeCopStore + ?Sized> super::cop_iterator::ReadState for NativeCopShared<S> {
    fn deliver(&self, keys_read: u64) -> Result<(), DeliverError> {
        let max = self.metadata.max_keys_read;
        if let Some(counter) = &self.metadata.max_keys_read_counter {
            let total = counter.fetch_add(keys_read, Ordering::Relaxed).wrapping_add(keys_read);
            if max > 0 && total > max {
                return Err(DeliverError::MaxKeysRead(NativeCopError::MaxKeysRead.into()));
            }
        }
        // Checking after the read is what makes it sound.
        self.store
            .check_visibility(self.metadata.start_ts)
            .map_err(|error| DeliverError::Visibility(NativeCopError::Client(error).into()))
    }

    fn store_batch_info(&self) -> (u64, u64) {
        (
            self.store_batched_num.load(Ordering::Relaxed),
            self.store_batched_fallback_num.load(Ordering::Relaxed),
        )
    }

    fn take_unconsumed_stats(&self) -> Vec<Box<tidb_kv::ResponseRuntimeStats>> {
        std::mem::take(
            &mut *self
                .unconsumed_stats
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }
}

/// Go `copIteratorWorker` over the tasks it was handed: the whole read inline
/// (Go's `liteWorker`), or one task on a worker of its own.
pub struct NativeCopResponse<S: ?Sized> {
    pub(super) shared: Arc<NativeCopShared<S>>,
    /// Go `remainTasks`, or `copIterator.tasks` inline.
    remain_tasks: VecDeque<RegionTaskEnvelope>,
    /// What the last send brought and the reader has not taken: Go's
    /// `result.resp`, then `result.batchRespList`.
    ready: VecDeque<CopResponse>,
    /// What `checkRespOOM` charged for the responses this source returned
    /// and its consumer has not yet released.
    response_charge: i64,
    /// Go `copResponse.keysRead` of the last response returned.
    response_keys: u64,
    /// Go `backoffermap`: a region's retries share its backoffer.
    backoffers: Vec<(u64, CopBackoffer)>,
    /// Whether a worker of its own runs this source, whose backoffers last as
    /// long as its task; inline, each `next` starts afresh.
    in_worker: bool,
    closed: bool,
    /// Go `worker.kvclient.Stats`: made for a send when absent and taken
    /// only when a response is collected, so a task's region-error and lock
    /// retries add their RPCs to the stats of the response that answers it.
    pub(super) kv_client_stats: Option<Arc<tikv_client::RegionRequestRuntimeStats>>,
    /// Go `copIteratorRuntimeStats.limiterWait`: what this source's sends
    /// waited for a request limiter.
    pub(super) limiter_wait: tidb_kv::LimiterWaitStats,
}

impl<S: NativeCopStore + ?Sized> NativeCopResponse<S> {
    pub(super) fn new(shared: Arc<NativeCopShared<S>>, remain_tasks: VecDeque<RegionTaskEnvelope>) -> Self {
        Self {
            shared,
            remain_tasks,
            ready: VecDeque::new(),
            response_charge: 0,
            response_keys: 0,
            backoffers: Vec::new(),
            in_worker: false,
            closed: false,
            kv_client_stats: None,
            limiter_wait: Default::default(),
        }
    }

    #[cfg(test)]
    pub(super) fn remain_tasks_for_test(&mut self) -> &mut VecDeque<RegionTaskEnvelope> {
        &mut self.remain_tasks
    }

    /// Ends the read with the error a closed or killed scope reports, or its
    /// own.
    fn fail(&mut self, error: NativeCopError) -> QueryResponseError {
        self.closed = true;
        if self.shared.cancellation.is_cancelled() {
            return crate::cop_client::cancelled_error(self.shared.variables.as_deref());
        }
        error.into()
    }

    fn check_active(&self) -> Result<(), NativeCopError> {
        // Go `copIteratorWorker.finished`: a worker sends nothing more once
        // the statement is killed, and its reader answers the kill's error.
        let signal = self.shared.variables.as_ref().map_or(0, |vars| vars.killed.load(std::sync::atomic::Ordering::Acquire));
        if signal != 0 {
            tidb_logutil::bg_logger().info(
                "a killed signal is received in copIteratorWorker",
                &[super::log_fields::uint("signal", u64::from(signal))],
            );
            return Err(killed_error(signal));
        }
        if self.closed || self.shared.cancellation.is_cancelled() {
            return Err(NativeCopError::Cancelled);
        }
        if tidb_kv::rpc::time_until_deadline(&self.shared.call).is_zero() {
            return Err(NativeCopError::max_execution_time());
        }
        Ok(())
    }

    /// Go `chooseBackoffer`: each region has an independent backoffer, so a
    /// read goes on quickly while several regions are unavailable.
    fn choose_backoffer(&mut self, region_id: u64) -> CopBackoffer {
        if let Some((_, backoffer)) = self.backoffers.iter().find(|(id, _)| *id == region_id) {
            return Arc::clone(backoffer);
        }
        let shared = &self.shared;
        let max_execution_time_ms = shared.metadata.max_execution_time_ms;
        let mut max_sleep = crate::cop_client::COP_NEXT_MAX_BACKOFF;
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/ReduceCopNextMaxBackoff")
            .is_some_and(|value| value.bool())
        {
            max_sleep = 2;
        }
        let backoffer = {
            let interceptor = shared.rpc_interceptor.handle().cloned();
            let trace_parent = shared.trace_parent.clone();
            let statement_ctx = shared.kv_context.trace_context();
            let variables = shared.variables.clone();
            // The request's scope: closing the iterator, or a kill of the
            // statement, ends the sends still waiting for a store (Go's
            // `it.rpcCancel.CancelAll()` and the worker's ctx).
            let client_scope = shared.cancellation.client().clone();
            // Go `distsql.WithSQLKvExecCounterInterceptor` on the request's
            // ctx: TopSQL's counter sees every RPC the task's sends issue,
            // the sender's retries and lock resolution included.
            // The statement ctx's own interceptor runs first, as Go's
            // `WithSQLKvExecCounterInterceptor` chains onto the ctx's.
            let mut interceptors = statement_ctx
                .as_ref()
                .and_then(tikv_client::get_rpc_interceptor_from_ctx)
                .unwrap_or_default();
            if let Some(interceptor) = interceptor {
                interceptors.link(interceptor);
            }
            // Go `backoff.NewBackofferWithVars(ctx, ...)` on the worker's
            // ctx: the backoffer's `bo.ctx` is `distsql.Select`'s span and
            // the statement ctx, whose `ExecDetails` its sleeps charge and
            // whose `TxnStartKey` its `retry later` lines report.
            let mut backoffer =
                tidb_kv::rpc::trace::build_in_ctx(trace_parent, statement_ctx, || {
                    crate::cop_client::new_backoffer_with_vars(client_scope, max_sleep, variables)
                    .with_rpc_interceptor(interceptors)
                });
            // Go `copIteratorWorker.handleTaskOnce`'s backoffer: with a
            // `MaxExecutionTime`, `boCtx` is `context.WithTimeoutCause(ctx,
            // MaxExecutionTime, ErrMaxExecTimeExceeded)`, and every send and
            // backoff of the task runs under it.
            if max_execution_time_ms > 0 {
                let deadline = std::time::Instant::now() + Duration::from_millis(max_execution_time_ms);
                let scope = backoffer.cancellation().with_deadline(deadline);
                backoffer.set_cancellation(scope);
            }
            Arc::new(tokio::sync::Mutex::new(backoffer))
        };
        self.backoffers.push((region_id, Arc::clone(&backoffer)));
        backoffer
    }

    fn take_ready(&mut self) -> Option<Result<Option<QueryResultSubset>, QueryResponseError>> {
        if self.closed {
            return Some(Ok(None));
        }
        if let Some(response) = self.ready.pop_front() {
            self.response_charge += response.charge;
            self.response_keys = response.keys_read;
            return Some(Ok(Some(QueryResultSubset {
                data: response.data,
                runtime: response.detail,
            })));
        }
        if self.remain_tasks.is_empty() {
            self.closed = true;
            return Some(Ok(None));
        }
        None
    }

    /// Go `handleTask`'s loop body: sends the next task and queues what it
    /// brings.
    fn send_next_task(&mut self) -> Result<(), NativeCopError> {
        self.check_active()?;
        let Some(task) = self.remain_tasks.pop_front() else {
            return Ok(());
        };
        let backoffer = self.choose_backoffer(task.region_id);
        let result = self.handle_task_once(&backoffer, task)?;
        self.ready.extend(result.response);
        self.ready.extend(result.batch_responses);
        for remain in result.remains.into_iter().rev() {
            self.remain_tasks.push_front(remain);
        }
        Ok(())
    }
}

impl<S: NativeCopStore + ?Sized> tidb_kv::Response for NativeCopResponse<S> {
    fn next(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError> {
        if !self.in_worker {
            // Go `liteSendReq` makes its `backoffermap` for each response.
            self.backoffers.clear();
        }
        loop {
            if let Some(ready) = self.take_ready() {
                return ready;
            }
            if let Err(error) = self.send_next_task() {
                return Err(self.fail(error));
            }
        }
    }

    fn close(&mut self) -> Result<(), QueryResponseError> {
        self.closed = true;
        // Go: the runaway checker counts every task's processed keys of one
        // read; the next read starts from zero.
        if let Some(checker) = &self.shared.metadata.runaway_checker {
            checker.reset_total_processed_keys();
        }
        Ok(())
    }

    /// Go `copIteratorRuntimeStats.limiterWait`.
    fn limiter_wait_stats(&self) -> tidb_kv::LimiterWaitStats {
        self.limiter_wait
    }

    /// Go `copClient.Send`'s concurrency: the request's, capped by the task
    /// count and by the tasks that are not small, with the extra workers the
    /// small tasks get (`smallTaskConcurrency`).
    fn cop_info(&self) -> Option<tidb_kv::CopInfo> {
        let tasks = self.remain_tasks.len();
        let use_row_hints = opt_row_hint(self.shared.metadata.request_source.internal);
        let small = if use_row_hints {
            self.remain_tasks.iter().filter(|task| task.is_small()).count()
        } else {
            0
        };
        let mut extra = crate::region_task::RegionTaskEnvelope::small_concurrency(
            small,
            tidb_kv::rpc::go_max_procs(),
        );
        let mut concurrency = usize::try_from(self.shared.metadata.concurrency)
            .unwrap_or(1)
            .min(tasks);
        if tasks - small.min(tasks) < concurrency {
            concurrency = tasks - small.min(tasks);
        }
        concurrency = concurrency.max(1);
        // issue56916 is about the cooldown of the runaway checker may block
        // the SQL execution. A read the runaway checker cooled down runs
        // slowly.
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/issue56916").is_some() || self.cooled_down() {
            concurrency = 1;
            extra = 0;
        }
        if self.shared.keep_order {
            extra = extra.min(20);
        }
        Some(tidb_kv::CopInfo {
            concurrency,
            extra_concurrency: extra,
            build_task_elapsed: self.shared.build_task_elapsed,
            ..tidb_kv::CopInfo::default()
        })
    }
}

impl<S: NativeCopStore + ?Sized> NativeCopResponse<S> {
    /// Go `copIterator`'s `RunawayChecker.CheckAction() == CoolDown`.
    fn cooled_down(&self) -> bool {
        self.shared.metadata
            .runaway_checker
            .as_ref()
            .is_some_and(|checker| checker.check_action() == tidb_proto::resource_manager::RunawayAction::CoolDown)
    }
}

impl<S: NativeCopStore + ?Sized> super::cop_iterator::CopTaskSource for NativeCopResponse<S> {
    fn try_next_ready(
        &mut self,
    ) -> Option<Result<Option<QueryResultSubset>, QueryResponseError>> {
        self.take_ready()
    }

    fn mem_tracker(&self) -> Option<Arc<tidb_memory::Tracker>> {
        self.shared.metadata.mem_tracker.clone()
    }

    fn take_response_charge(&mut self) -> i64 {
        std::mem::take(&mut self.response_charge)
    }

    fn take_response_keys(&mut self) -> u64 {
        std::mem::take(&mut self.response_keys)
    }

    fn read_state(&self) -> Option<Arc<dyn super::cop_iterator::ReadState>> {
        Some(Arc::clone(&self.shared) as Arc<dyn super::cop_iterator::ReadState>)
    }

    fn task_count(&self) -> usize {
        self.remain_tasks.len()
    }

    /// Go `len(it.tasks) > 0` after `liteSendReq`, whose batched answers go
    /// out first.
    fn has_remaining_work(&self) -> bool {
        !self.closed && self.ready.is_empty() && !self.remain_tasks.is_empty()
    }

    fn call(&self) -> tidb_gocontext::Context {
        self.shared.call.clone()
    }

    fn cancel_scope(&self) -> Arc<CancelHandle> {
        Arc::clone(&self.shared.cancellation)
    }

    fn variables(&self) -> Option<Arc<tikv_client::Variables>> {
        self.shared.variables.clone()
    }

    fn use_task_worker(&mut self) {}
}

impl<S: NativeCopStore + ?Sized> super::cop_iterator::CopWorkerSource for NativeCopResponse<S> {
    fn keep_order(&self) -> bool {
        self.shared.keep_order
    }

    fn request_source(&self) -> &tidb_kv::RequestSource {
        &self.shared.metadata.request_source
    }

    fn concurrency(&self) -> usize {
        if self.cooled_down() {
            return 1;
        }
        usize::try_from(self.shared.metadata.concurrency)
            .unwrap_or(1)
            .max(1)
    }

    fn task(&self) -> &crate::region_task::RegionTaskEnvelope {
        self.remain_tasks.front().expect("a worker's source owns a task")
    }

    fn use_row_hints(&self) -> bool {
        opt_row_hint(self.shared.metadata.request_source.internal)
    }

    fn start_worker(&mut self) {
        self.in_worker = true;
    }

    /// Go `copIterator.open`: one source per task for the worker pool, even
    /// for one worker -- each task retires on its own, which is where the
    /// rate-limit action destroys a send token (`destroyTokenIfNeeded`).
    fn into_tasks(mut self) -> Vec<Self> {
        std::mem::take(&mut self.remain_tasks)
            .into_iter()
            .map(|task| Self::new(Arc::clone(&self.shared), VecDeque::from([task])))
            .collect()
    }
}

impl<S: ?Sized> Drop for NativeCopResponse<S> {
    fn drop(&mut self) {
        let unread = self.ready.iter().map(|response| response.charge).sum::<i64>();
        self.shared.release_charge(unread + self.response_charge);
    }
}

/// Go `optRowHint`: an internal request takes no extra concurrency from row
/// count hints, nor does any request under `disableFixedRowCountHint`.
fn opt_row_hint(request_source_internal: bool) -> bool {
    if request_source_internal {
        return false;
    }
    tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/disableFixedRowCountHint").is_none()
}

#[cfg(test)]
mod request_attempt_limiter_tests {
    use super::*;
    use tidb_kv::{new_copr_request_limiter, new_query_cop_store_limiter, CoprRequestLimiter, KvRequestMetadata};
    use tikv_client::{AttemptAdmission, RequestAttemptLimiter as _};

    fn limiter(
        shared: Option<&Arc<CoprRequestLimiter>>,
        query: Option<&Arc<tidb_kv::QueryCopStoreLimiter>>,
        finish: tidb_gocontext::Context,
    ) -> CopRequestAttemptLimiter {
        let mut metadata = KvRequestMetadata::default();
        metadata.copr_request_limiter = shared.cloned();
        metadata.query_cop_store_limiter = query.cloned();
        CopRequestAttemptLimiter {
            metadata: Arc::new(metadata),
            finish,
            wait_stats: Default::default(),
            request: None,
        }
    }

    fn free(limiter: &CoprRequestLimiter) -> bool {
        let free = limiter.try_acquire();
        if free {
            limiter.release();
        }
        free
    }

    /// Go `testSetRequestAttemptLimiter`: the request's own limiter, unless
    /// the query limits each store.
    #[test]
    fn the_query_limiter_goes_before_the_request_limiter() {
        let shared = new_copr_request_limiter(1).unwrap();
        let attempts = limiter(Some(&shared), None, tidb_gocontext::Context::background());
        let AttemptAdmission::Now(Ok(Some(token))) = attempts.acquire(42) else {
            panic!("the request limiter admits");
        };
        assert!(!free(&shared));
        drop(token);
        assert!(free(&shared));

        let query = new_query_cop_store_limiter(1).unwrap();
        let attempts = limiter(Some(&shared), Some(&query), tidb_gocontext::Context::background());
        let AttemptAdmission::Now(Ok(Some(_token))) = attempts.acquire(42) else {
            panic!("the query limiter admits");
        };
        assert!(!free(&query.get_store_limiter(42).unwrap()));
        assert!(free(&query.get_store_limiter(43).unwrap()));
        assert!(free(&shared));
    }

    /// Go `testRequestAttemptLimiterFinished`: a closed iterator takes no
    /// capacity, and ends a wait for it.
    #[tokio::test]
    async fn a_closed_iterator_takes_no_capacity() {
        let shared = new_copr_request_limiter(1).unwrap();
        let (finish, close) = tidb_gocontext::Context::with_cancel(&tidb_gocontext::Context::background());
        let attempts = limiter(Some(&shared), None, finish);
        assert!(shared.try_acquire());
        let AttemptAdmission::Wait(waiting) = attempts.acquire(42) else {
            panic!("the only slot is taken");
        };
        close.cancel();
        assert!(waiting.await.is_err());
        shared.release();
        assert!(matches!(attempts.acquire(42), AttemptAdmission::Now(Err(_))));
        assert!(free(&shared));
        assert!(attempts.wait_stats.lock().unwrap().is_zero());
    }

    /// Go `recordLimiterWait`: an attempt that waited for its slot reports it.
    #[tokio::test]
    async fn a_wait_for_capacity_is_recorded() {
        let shared = new_copr_request_limiter(1).unwrap();
        let attempts = limiter(Some(&shared), None, tidb_gocontext::Context::background());
        assert!(shared.try_acquire());
        let AttemptAdmission::Wait(waiting) = attempts.acquire(42) else {
            panic!("the only slot is taken");
        };
        let release = async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            shared.release();
        };
        let (token, ()) = tokio::join!(waiting, release);
        assert!(!free(&shared));
        drop(token);
        assert!(free(&shared));
        assert!(attempts.wait_stats.lock().unwrap().total_ns > 0);
    }
}
