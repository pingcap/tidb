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
//!
//! # Narrowings, by name
//!
//! * Go's `copIterator.GetStoreBatchInfo` counters (batched and fallback
//!   task counts) are not kept: nothing in this node reports them.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};


use crate::query_transport::{QueryOperation, QueryTransport};
use tidb_kv::QueryResponseError;
use tidb_kv::QueryResultSubset;
use tidb_kv::CancelHandle;
use crate::copr_cache::CoprCache;
use crate::region_task::RegionTaskEpoch;
use crate::region_task::RegionTaskPeer;
use crate::region_task::RegionTaskTopology;
use crate::response_channel::ResponseChannelEvent;
use tidb_kv::TransportRequest;
use crate::cop_store::{CopBackoffer, NativeCopSend, NativeCopStore};
use tidb_kv::lock::SnapshotLockSet;

use super::tikv_rpc_contract::{build_tikv_unary_context, classify_tikv_unary_response};
use super::{
    BatchedRemain, BatchedRemainCause, CopPagingState, CopReadTaskError, CopReadTaskResponse,
    CopReadTaskRuntime, CopRuntimeConfig,
};

/// Why a read stopped: the task state machine's own errors keep their type,
/// so the statement sees Go's error for them (`ErrMaxKeysReadExceeded`).
#[derive(Debug)]
pub(crate) enum NativeCopError {
    Task(CopReadTaskError),
    /// client-go's error, `CheckVisibility`'s included.
    Client(tikv_client::Error),
    /// A TiDB error raised on the request path (the runaway checker's).
    Terror(tidb_terror::TerrorError),
    Other(String),
}

impl From<tikv_client::Error> for NativeCopError {
    fn from(error: tikv_client::Error) -> Self {
        Self::Client(error)
    }
}

impl From<CopReadTaskError> for NativeCopError {
    fn from(error: CopReadTaskError) -> Self {
        Self::Task(error)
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
            NativeCopError::Task(CopReadTaskError::MaxKeysRead) => Self::Sql {
                code: tidb_errno::errcode::ErrMaxKeysReadExceeded,
                message: "tidb_max_keys_read limit exceeded".to_owned(),
            },
            // Go `handleCopOtherError`: one that reports a write conflict (an
            // `RCCheckTS` read meeting newer data) is
            // `kv.ErrWriteConflict.FastGen("%s", otherErr)`.
            NativeCopError::Task(CopReadTaskError::OtherError(other)) => {
                if other.contains("write conflict") {
                    Self::Sql { code: tidb_errno::errcode::ErrWriteConflict, message: other }
                } else {
                    Self::Source(format!("other error: {other}"))
                }
            }
            NativeCopError::Task(error @ CopReadTaskError::BatchedTaskNotFound(_)) => Self::Source(error.to_string()),
            NativeCopError::Task(error) => Self::Source(format!("cop read task failed: {error}")),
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


/// Go `maxExceedsBoundRetries`: rebuilds without buckets after a
/// bucket-less task still met "Request range exceeds bound".
const MAX_EXCEEDS_BOUND_RETRIES: u32 = 3;

/// Go `buildCopTasks`' locations: the regions covering `ranges`.
fn locate<'a, S: NativeCopStore + ?Sized>(
    store: &S,
    ranges: impl Iterator<Item = &'a tidb_kv::KeyRange> + Send,
    kv_context: &tidb_kv::StatementKvContext,
) -> Result<Vec<tikv_client::RegionWithLeader>, tikv_client::Error> {
    let mut bounds = ranges.map(|range| (range.start_key.as_slice(), range.end_key.as_slice()));
    store.locate(&mut bounds, kv_context)
}

/// Located regions as [`region_topology`] sees each.
fn topology(regions: &[tikv_client::RegionWithLeader]) -> Vec<RegionTaskTopology<'_>> {
    regions.iter().map(region_topology).collect()
}

/// Go `buildCopTasks`' view of one located region: its epoch, bounds and the
/// leader peer the first send goes to.
fn region_topology(region: &tikv_client::RegionWithLeader) -> RegionTaskTopology<'_> {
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

fn observation_time() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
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
        let cancellation = Arc::clone(
            request
                .request_cancellation()
                .map_err(|e| format!("{e:?}"))?,
        );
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
        // Each task source answers its own tasks in order; the worker pool
        // above it keeps or relaxes the order across tasks.
        let mut coordinator_metadata = metadata.clone();
        // Go `BuildCopIterator`, over the request's own order, before the
        // tasks are built.
        super::cop_read_task_runtime::build_cop_iterator_request(&mut coordinator_metadata);
        coordinator_metadata.keep_order = true;
        CopPagingState::validate_read_request(&coordinator_metadata)
            .map_err(|e| format!("{e:?}"))?;
        let ranges = request_ranges(metadata)?;
        // Go `CopClient.Send`: `ctx = context.WithValue(ctx,
        // tikv.TxnStartKey(), req.StartTs)` for the whole iterator, its task
        // building, sends, backoffers and lock resolution.
        let kv_context = request.kv_context().with_txn_start_ts(metadata.start_ts);
        let build_cop_tasks = tidb_tracing::start_thread_region("copr.buildCopTasks");
        let build_started = std::time::Instant::now();
        let regions =
            locate(self.store.as_ref(), ranges.iter(), &kv_context).map_err(|error| error.to_string())?;
        let cache = match self.config.shared_cache.clone() {
            Some(cache) => Some(cache),
            None => CoprCache::from_optional_config(self.config.cache.as_ref())
                .map_err(|error| error.to_string())?,
        };
        let keep_order = metadata.keep_order;
        let runtime = CopReadTaskRuntime::prepare_for_transport_owned(
            coordinator_metadata,
            &topology(&regions),
            cache,
            self.config.read_engine_generation,
            self.config.seed_read_bytes,
        )
        .map_err(|error| error.to_string())?;
        build_cop_tasks.end();
        let build_task_elapsed = build_started.elapsed();
        let shared_metadata = runtime.request_metadata_arc();
        let mut logical_order = Vec::new();
        let mut active_attempts = BTreeMap::new();
        for (attempt_id, task) in runtime.initial_tasks() {
            if !active_attempts.contains_key(&task.task_id) {
                logical_order.push(task.task_id);
            }
            active_attempts.insert(task.task_id, attempt_id);
        }
        // Go `CoprReqTimeout`; a task carrying `tikvClientReadTimeout` waits
        // that instead (`handleTaskOnce`).
        let timeout = self.config.default_timeout;
        let bound_at = request.bound_at().map_err(|e| format!("{e:?}"))?;
        let query_deadline = (shared_metadata.max_execution_time_ms > 0)
            .then(|| bound_at + Duration::from_millis(shared_metadata.max_execution_time_ms));
        // Go copr's `ctx`: the request scope, bounded by the query deadline
        // when the statement has one.
        let call = match query_deadline {
            Some(deadline) => tidb_gocontext::Context::with_deadline(&cancellation.context(), deadline).0,
            None => cancellation.context(),
        };
        // Go's copr workers inherit `distsql.Select`'s ctx and its span.
        let trace_parent = tidb_tracing::current_span();
        let shared = Arc::new(NativeCopShared {
            store: Arc::clone(&self.store),
            cluster_id: self.store.cluster_id(),
            trace: self.config.trace.clone(),
            trace_parent,
            event_callback: self.event_callback.clone(),
            cancellation,
            call,
            rpc_interceptor: request.rpc_interceptor(),
            kv_context,
            variables: request.variables(),
            timeout,
            metadata: shared_metadata,
            keep_order,
            snapshot_locks: Arc::default(),
            build_task_elapsed,
        });
        let source = NativeCopResponse {
            shared,
            runtime,
            response_charge: 0,
            logical_order,
            active_attempts,
            logical_index: 0,
            closed: false,
            backoffers: BTreeMap::new(),
            exceeds_bound: BTreeMap::new(),
            kv_client_stats: None,
            limiter_wait: Default::default(),
        };
        Ok(Some(super::CopIterator::new(
            source,
            Some(super::cop_iterator::start_concurrent::<NativeCopResponse<S>>),
            request.cop_lite_worker(),
            request.session_mem_tracker(),
        )))
    }
}

/// The request's key ranges, one partition (Go's coprocessor does not
/// accept partitioned ranges on this path either).
fn request_ranges(metadata: &tidb_kv::KvRequestMetadata) -> Result<&[tidb_kv::KeyRange], String> {
    let ranges = metadata
        .key_ranges
        .as_ref()
        .ok_or_else(|| "missing_ranges".to_owned())?;
    if !ranges.is_non_partitioned() || ranges.partitions().len() != 1 {
        return Err("partitioned_ranges".to_owned());
    }
    Ok(ranges.first_partition_ranges())
}

/// Go `requestLockHints`: the lock hints carried by the RPC that produced a
/// response. The main response and its batched children share the
/// ignored-hint backoff state.
struct PreparedDispatch {
    logical_task_id: u64,
    attempt_id: u64,
    prepared: Arc<super::PreparedCopReadTask>,
    context: tidb_proto::KvrpcContext,
    region: (u64, u64, u64),
    rpc_timeout: Duration,
    predicted_read_bytes: u64,
    backoffer: CopBackoffer,
    req_stats: Arc<tikv_client::RegionRequestRuntimeStats>,
    send_started: std::time::Instant,
    limiter: Option<Arc<CopRequestAttemptLimiter>>,
}

/// Go `copIteratorWorker.setRequestAttemptLimiter`'s callback: the query's
/// limiter of the store an attempt goes to, or else the limiter its requests
/// share.
struct CopRequestAttemptLimiter {
    metadata: Arc<tidb_kv::KvRequestMetadata>,
    /// Go `worker.finishCh`.
    finish: tidb_gocontext::Context,
    /// Go `worker.stats.recordLimiterWait`.
    wait_stats: tidb_goruntime::sync::Mutex<tidb_kv::LimiterWaitStats>,
    /// The request, for the failpoints of its attempts.
    request: Option<tidb_proto::CoprocessorRequest>,
}

impl CopRequestAttemptLimiter {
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

const ON_BEFORE_SEND_REQ_CTX: &str = "github.com/pingcap/tidb/pkg/store/copr/onBeforeSendReqCtx";
const ON_BEFORE_ACQUIRE_COPR_REQUEST_LIMITER: &str =
    "github.com/pingcap/tidb/pkg/store/copr/onBeforeAcquireCoprRequestLimiter";

struct RequestLockHints {
    resolved: Vec<u64>,
    committed: Vec<u64>,
    backed_off_for_ignored_lock_hint: bool,
}

struct NativeCopShared<S: ?Sized> {
    store: Arc<S>,
    cluster_id: u64,
    trace: Option<tidb_kv::TraceInfo>,
    /// A traced statement's `distsql.Select` span: Go's copr workers run
    /// with its ctx, and each task's backoffer takes it as its `bo.ctx`, so
    /// the client spans of the request's sends report under it.
    trace_parent: Option<tidb_tracing::Span>,
    event_callback: Option<tidb_trxevents::EventCallback>,
    cancellation: Arc<CancelHandle>,
    call: tidb_gocontext::Context,
    rpc_interceptor: tidb_kv::RpcInterceptorOption,
    /// Go `bo.GetCtx()`'s statement values: the `RUDetails` and
    /// `ExecDetails` charged for every send and lock resolution of the read.
    kv_context: tidb_kv::StatementKvContext,
    variables: Option<Arc<tikv_client::Variables>>,
    timeout: Duration,
    metadata: Arc<tidb_kv::KvRequestMetadata>,
    keep_order: bool,
    /// Go `ClientHelper`'s resolved and committed locks for this snapshot,
    /// shared by its tasks.
    snapshot_locks: Arc<tidb_goruntime::sync::Mutex<SnapshotLockSet>>,
    /// Go `copIterator.buildTaskElapsed`.
    build_task_elapsed: Duration,
}

/// One coprocessor read's response owner (Go `copIterator`).
pub struct NativeCopResponse<S: ?Sized> {
    shared: Arc<NativeCopShared<S>>,
    runtime: CopReadTaskRuntime,
    /// What `checkRespOOM` charged for the responses this source returned
    /// and its consumer has not yet released.
    response_charge: i64,
    logical_order: Vec<u64>,
    active_attempts: BTreeMap<u64, u64>,
    logical_index: usize,
    closed: bool,
    /// Go's per-task `bo`, by logical task.
    backoffers: BTreeMap<u64, CopBackoffer>,
    /// Go `copTask.skipBuckets` and `exceedsBoundRetry`, by logical task: a
    /// task present here was rebuilt without bucket splitting that many
    /// times.
    exceeds_bound: BTreeMap<u64, u32>,
    /// Go `worker.kvclient.Stats`: made for a send when absent and taken
    /// only when a response is collected, so a task's region-error and lock
    /// retries add their RPCs to the stats of the response that answers it.
    kv_client_stats: Option<Arc<tikv_client::RegionRequestRuntimeStats>>,
    /// Go `copIteratorRuntimeStats.limiterWait`: what this source's sends
    /// waited for a request limiter.
    limiter_wait: tidb_kv::LimiterWaitStats,
}

impl<S: NativeCopStore + ?Sized> NativeCopResponse<S> {
    fn fail(&mut self, message: String) -> Result<Option<QueryResultSubset>, QueryResponseError> {
        self.closed = true;
        Err(QueryResponseError::Source(message))
    }

    /// Go `copIterator.Next`: every response is handed back only after
    /// `it.store.CheckVisibility(it.req.StartTs)` proves GC has not passed the
    /// read's timestamp; checking after the read is what makes it sound.
    fn check_visibility(&mut self) -> Result<(), QueryResponseError> {
        match self.shared.store.check_visibility(self.shared.metadata.start_ts) {
            Ok(()) => Ok(()),
            Err(error) => {
                self.closed = true;
                // Go `copIterator.Next`: `derr.ToTiDBErr` of the check's error.
                Err(NativeCopError::Client(error).into())
            }
        }
    }

    fn check_active(&self) -> Result<(), NativeCopError> {
        // Go `copIteratorWorker.finished`: a worker sends nothing more once
        // the statement is killed, and its reader answers the kill's error.
        let signal = self.shared.variables.as_ref().map_or(0, |vars| vars.killed.load(std::sync::atomic::Ordering::Acquire));
        if signal != 0 {
            return Err(killed_error(signal));
        }
        if self.closed || self.shared.cancellation.is_cancelled() {
            return Err("query cancelled by caller".to_owned().into());
        }
        if tidb_kv::rpc::time_until_deadline(&self.shared.call).is_zero() {
            return Err("query deadline exceeded".to_owned().into());
        }
        Ok(())
    }

    fn backoffer(&mut self, logical_task_id: u64) -> CopBackoffer {
        let shared = &self.shared;
        let max_execution_time_ms = shared.metadata.max_execution_time_ms;
        Arc::clone(self.backoffers.entry(logical_task_id).or_insert_with(|| {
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
                    crate::cop_client::new_backoffer_with_vars(client_scope, crate::cop_client::COP_NEXT_MAX_BACKOFF, variables)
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
        }))
    }

    /// Go `handleTaskOnce` up to the send.
    fn prepare_dispatch(
        &mut self,
        logical_task_id: u64,
        attempt_id: u64,
    ) -> Result<PreparedDispatch, NativeCopError> {
        // The worker runs the task with `distsql.Select`'s ctx, whichever
        // thread it is on: the store calls below report their client spans
        // under that span (or the backoffer's ctx) and bring back execution
        // details.
        let _ctx = self
            .shared.trace_parent
            .clone()
            .map(|span| tidb_tracing::with_thread_span(Some(span)));
        self.check_active()?;
        let prepared = self.runtime.activate_attempt(attempt_id)?;
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/handleTaskOnceError").is_some_and(|value| value.bool()) {
            return Err(NativeCopError::Other("mock handleTaskOnce error".to_owned()));
        }
        let task = prepared.task();
        // Go `handleTaskOnce`: `CoprReqTimeout`, or the task's
        // `tikvClientReadTimeout`.
        let timeout = if task.tikv_client_read_timeout_ms > 0 {
            Duration::from_millis(task.tikv_client_read_timeout_ms)
        } else {
            self.shared.timeout
        };
        // TiKV runs a serial store batch as one unit under the top task's
        // deadline, which the client derives from this timeout: each task of
        // the RPC keeps the budget a standalone request gets.
        let batched = task.batch_task_list.len();
        let timeout = if self.shared.metadata.execute_batch_tasks_serially && batched > 0 {
            timeout.saturating_mul(u32::try_from(batched + 1).unwrap_or(u32::MAX))
        } else {
            timeout
        };
        let epoch = task
            .region_epoch
            .ok_or_else(|| "prepared task has no region epoch".to_owned())?;
        let region = (task.region_id, epoch.conf_ver, epoch.version);
        // Go `handleTaskOnce`: `req.PredictedReadBytes =
        // worker.predictedReadBytes()`, the resource-control pre-charge hint.
        let predicted_read_bytes = self
            .runtime
            .task_predicted_read_bytes(logical_task_id)
            .ok_or_else(|| "active task has no read-byte prediction".to_owned())?;
        let mut context = build_tikv_unary_context(
            &prepared,
            &self.shared.metadata,
            self.shared.trace.as_ref(),
            self.shared.cluster_id,
        );
        if let Some(millis) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/sleepCoprRequest") {
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(millis.int().max(0) as u64));
        }
        // Go `handleTaskOnce`: `RunawayChecker.BeforeCopRequest(req)`.
        if let Some(checker) = &self.shared.metadata.runaway_checker {
            checker
                .before_cop_request(&mut context)
                .map_err(NativeCopError::Terror)?;
        }
        // Go `ClientHelper.SendReqCtx` stamps both lock sets on every send.
        self.shared.snapshot_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .stamp(&mut context);
        let observed = (tidb_failpoint::eval(ON_BEFORE_SEND_REQ_CTX).is_some()
            || tidb_failpoint::eval(ON_BEFORE_ACQUIRE_COPR_REQUEST_LIMITER).is_some())
        .then(|| {
            let mut req = prepared.request().to_proto();
            req.context = Some(context.clone());
            req
        });
        // Go `setRequestAttemptLimiter`: only TiKV's requests are limited.
        let metadata = &self.shared.metadata;
        let limited = metadata.store_type == tidb_kv::StoreType::TiKv
            && (metadata.query_cop_store_limiter.is_some() || metadata.copr_request_limiter.is_some());
        let limiter = if limited {
            Some(Arc::new(CopRequestAttemptLimiter {
                metadata: Arc::clone(metadata),
                finish: self.shared.call.clone(),
                wait_stats: Default::default(),
                request: observed,
            }))
        } else {
            // Go `handleTaskOnce` without a `RequestAttemptLimiter`:
            // `failpoint.InjectCall("onBeforeSendReqCtx", req)`.
            if let Some(mut request) = observed {
                tidb_failpoint::inject_call(ON_BEFORE_SEND_REQ_CTX, &mut request);
            }
            None
        };
        let backoffer = self.backoffer(logical_task_id);
        // Go `handleTaskOnce`: `worker.kvclient.Stats` collects the task's
        // physical RPCs and `costTime` is the send's wall time.
        let req_stats = Arc::clone(
            self.kv_client_stats
                .get_or_insert_with(|| Arc::new(tikv_client::RegionRequestRuntimeStats::new())),
        );
        let rpc_timeout = timeout.min(tidb_kv::rpc::time_until_deadline(&self.shared.call));
        let send_started = std::time::Instant::now();
        Ok(PreparedDispatch {
            logical_task_id,
            attempt_id,
            prepared,
            context,
            region,
            rpc_timeout,
            predicted_read_bytes,
            backoffer,
            req_stats,
            send_started,
            limiter,
        })
    }

    fn finish_dispatch(
        &mut self,
        state: PreparedDispatch,
        sent: Result<NativeCopSend, tikv_client::Error>,
    ) -> Result<(), NativeCopError> {
        let _ctx = self
            .shared.trace_parent
            .clone()
            .map(|span| tidb_tracing::with_thread_span(Some(span)));
        let PreparedDispatch {
            logical_task_id,
            attempt_id,
            prepared: _,
            context,
            region,
            rpc_timeout: _,
            predicted_read_bytes: _,
            backoffer,
            req_stats,
            send_started,
            limiter,
        } = state;
        if let Some(mut limiter) = limiter {
            // The send has ended, so nothing else holds the limiter.
            let waited = match Arc::get_mut(&mut limiter) {
                Some(limiter) => *limiter.wait_stats.get_mut().unwrap_or_else(std::sync::PoisonError::into_inner),
                None => *limiter.wait_stats.lock().unwrap_or_else(std::sync::PoisonError::into_inner),
            };
            self.limiter_wait.merge(waited);
        }
        // Go `context.Cause(bo.GetCtx()) == exeerrors.ErrMaxExecTimeExceeded`:
        // a send that ended because the backoffer's `MaxExecutionTime` scope
        // passed its deadline answers the statement timeout.
        if sent.is_err()
            && backoffer.try_lock().is_ok_and(|backoffer| {
                matches!(
                    backoffer.cancellation().err(),
                    Some(tikv_client::Error::ContextDeadlineExceeded)
                )
            })
        {
            return Err(NativeCopError::Terror(
                tidb_exeerrors::ERR_MAX_EXEC_TIME_EXCEEDED.gen_with_stack_by_args(&[]),
            ));
        }
        // Go `err = worker.req.RunawayChecker.CheckThresholds(nil, 0, err)`.
        let sent = match (sent, &self.shared.metadata.runaway_checker) {
            (Err(error), Some(checker)) => match checker.check_thresholds(None, 0, Some(&error.to_string())) {
                Some(runaway) => return Err(NativeCopError::Terror(runaway)),
                None => return Err(error.into()),
            },
            (sent, _) => sent?,
        };
        let cost_time = send_started.elapsed();
        let mut lock_hints = RequestLockHints {
            resolved: context.resolved_locks.clone(),
            committed: context.committed_locks.clone(),
            backed_off_for_ignored_lock_hint: false,
        };
        let (response, address) = match sent {
            NativeCopSend::Response(response, address) => (response, address.unwrap_or_default()),
            NativeCopSend::RegionError(error) => {
                // No response reached the store: every batched child remains
                // (Go `handleBatchRemainsOnErr` with an empty response).
                let remains = self.runtime.accept_batch_responses(
                    attempt_id,
                    &tidb_proto::CoprocessorResponse::default(),
                    "",
                )?;
                self.rebuild_after_region_error(logical_task_id, attempt_id, &backoffer, error)?;
                return self.schedule_batched_remains(
                    logical_task_id,
                    &backoffer,
                    &mut lock_hints,
                    &context,
                    remains,
                );
            }
        };
        let mut response = classify_tikv_unary_response(response);
        // Go `copStats.ScanDetail.ProcessedKeys` of this response.
        let processed_keys = response
            .response_ref()
            .exec_details_v2
            .as_ref()
            .and_then(|details| details.scan_detail_v2.as_ref())
            .map_or(0, |scan| scan.processed_versions as i64);
        // Go `handleBatchCopResponse` / `handleBatchRemainsOnErr`: the batched
        // children are served, or remain, whatever the parent's own outcome.
        let remains =
            self.runtime
                .accept_batch_responses_owned(attempt_id, response.response_mut(), &address)?;
        self.handle_parent_response(
            logical_task_id,
            attempt_id,
            &backoffer,
            &mut lock_hints,
            &context,
            region,
            address,
            response,
            (cost_time, req_stats),
        )?;
        // Go `handleCopResponse`'s last step: the statement's RU details and
        // this response's processed keys against the thresholds.
        if let Some(checker) = &self.shared.metadata.runaway_checker {
            if let Some(runaway) =
                checker.check_thresholds(self.shared.kv_context.ru_details.as_deref(), processed_keys, None)
            {
                return Err(NativeCopError::Terror(runaway));
            }
        }
        self.schedule_batched_remains(logical_task_id, &backoffer, &mut lock_hints, &context, remains)
    }

    /// Go `copIteratorWorker.handleTaskOnce` for the task's active attempt.
    fn dispatch(&mut self, logical_task_id: u64, attempt_id: u64) -> Result<(), NativeCopError> {
        let state = self.prepare_dispatch(logical_task_id, attempt_id)?;
        let sent = {
            let _ctx = self
                .shared.trace_parent
                .clone()
                .map(|span| tidb_tracing::with_thread_span(Some(span)));
            self.shared.store.send_prepared(
                &state.backoffer,
                state.prepared.request(),
                &state.context,
                state.region,
                state.rpc_timeout,
                &self.shared.kv_context,
                Some(Arc::clone(&state.req_stats)),
                state.predicted_read_bytes,
                state.limiter.clone().map(|limiter| limiter as Arc<dyn tikv_client::RequestAttemptLimiter>),
            )
        };
        self.finish_dispatch(state, sent)
    }

    fn try_next_ready_inner(
        &mut self,
    ) -> Option<Result<Option<QueryResultSubset>, QueryResponseError>> {
        loop {
            if self.closed {
                return Some(Ok(None));
            }
            let Some(&logical_task_id) = self.logical_order.get(self.logical_index) else {
                self.closed = true;
                return Some(Ok(None));
            };
            let event = self.runtime.next_response(logical_task_id).map(|(event, charge)| {
                self.response_charge += charge;
                event
            });
            match event {
                Some(ResponseChannelEvent::Result(data)) => {
                    if let Err(err) = self.check_visibility() {
                        return Some(Err(err));
                    }
                    return Some(Ok(Some(QueryResultSubset {
                        data,
                        runtime: None,
                    })));
                }
                Some(ResponseChannelEvent::ResultWithRuntime {
                    result,
                    runtime_stats,
                }) => {
                    if let Err(err) = self.check_visibility() {
                        return Some(Err(err));
                    }
                    return Some(Ok(Some(QueryResultSubset {
                        data: result,
                        runtime: Some(runtime_stats),
                    })));
                }
                Some(ResponseChannelEvent::Closed) => {
                    self.active_attempts.remove(&logical_task_id);
                    self.backoffers.remove(&logical_task_id);
                    self.logical_index += 1;
                    continue;
                }
                Some(ResponseChannelEvent::Error(message)) => return Some(self.fail(message)),
                Some(ResponseChannelEvent::Warning(_)) => {
                    return Some(self.fail("unexpected warning event".to_owned()));
                }
                None => return None,
            }
        }
    }

    /// Go `handleCopResponse` for the task's own response.
    #[allow(clippy::too_many_arguments)]
    fn handle_parent_response(
        &mut self,
        logical_task_id: u64,
        attempt_id: u64,
        backoffer: &CopBackoffer,
        lock_hints: &mut RequestLockHints,
        context: &tidb_proto::KvrpcContext,
        region: (u64, u64, u64),
        address: tikv_client::StoreAddr,
        response: CopReadTaskResponse,
        (cost_time, req_stats): (std::time::Duration, Arc<tikv_client::RegionRequestRuntimeStats>),
    ) -> Result<(), NativeCopError> {
        if let Some(region_error) = response.region_error_ref() {
            let error = format!("{region_error:?}");
            return self.rebuild_after_region_error(logical_task_id, attempt_id, backoffer, error);
        }
        if let Some(lock) = response.locked_ref().cloned() {
            return self.retry_after_lock(
                logical_task_id,
                attempt_id,
                backoffer,
                lock_hints,
                context,
                &lock,
            );
        }
        // Go `handleCopResponse`: stale bucket metadata can send ranges past
        // the region's bounds; TiKV answers this other error, and the task
        // is rebuilt without bucket splitting.
        if let Some(message) = response
            .other_error_ref()
            .filter(|message| message.contains("Request range exceeds bound"))
            .map(str::to_owned)
        {
            return self.rebuild_after_exceeds_bound(
                logical_task_id,
                attempt_id,
                backoffer,
                region,
                message,
            );
        }
        let process_time_nanos = response.process_time_nanos();
        // Go `collectKVClientRuntimeStats`: `worker.kvclient.Stats = nil`.
        self.kv_client_stats = None;
        // Go `handleCollectExecutionInfo`: only an iterator built under
        // `EnableCollectExecutionInfo` (`it.stats`) collects.
        let collect_cop_runtime_stats = tidb_config::config_tree::config::get_global_config()
            .instance
            .enable_collect_execution_info
            .load()
            .then(|| {
                if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/disable-collect-execution")
                    .is_some_and(|val| val.bool())
                {
                    panic!("shouldn't reachable");
                }
                let mut collect_cop_runtime_stats = response.collect_cop_runtime_stats(&address);
                collect_cop_runtime_stats.resp_time = cost_time;
                collect_cop_runtime_stats.request_rpc_stats_present = req_stats.rpc_type_count() > 0;
                collect_cop_runtime_stats.req_stats = Some(tidb_kv::RequestStatsSample(req_stats));
                // Go `collectKVClientRuntimeStats`: the task's backoffs, when
                // it made any.
                let backoffer = backoffer.try_lock().expect("the task's backoffer is free between sends");
                if !backoffer.times_by_type().is_empty() {
                    collect_cop_runtime_stats.collect_backoff(&backoffer);
                }
                collect_cop_runtime_stats
            });
        let accepted = self.runtime.accept_response_with_runtime(
            attempt_id,
            response,
            process_time_nanos,
            collect_cop_runtime_stats,
            observation_time(),
        )?;
        if let Some(update) = accepted.buckets_update {
            self.shared.store.update_buckets_if_needed(
                (update.region_id, update.conf_ver, update.version),
                update.request_version,
                update.latest_version,
            );
        }
        match accepted.next_attempt_id {
            Some(next_attempt_id) => {
                self.active_attempts
                    .insert(logical_task_id, next_attempt_id);
            }
            None => {
                self.active_attempts.remove(&logical_task_id);
            }
        }
        Ok(())
    }

    /// Go `handleCopResponse`'s region-error arm: back off `BoRegionMiss`,
    /// locate the task's remaining ranges again and rebuild its tasks.
    fn rebuild_after_region_error(
        &mut self,
        logical_task_id: u64,
        attempt_id: u64,
        backoffer: &CopBackoffer,
        error: String,
    ) -> Result<(), NativeCopError> {
        let failed = self.runtime.consume_region_error(attempt_id)?;
        self.shared.store.backoff_region_miss(backoffer, error)?;
        self.check_active()?;
        let ranges = self.runtime.retry_ranges_from(&failed)?;
        let regions = locate(self.shared.store.as_ref(), ranges.iter(), &self.shared.kv_context)?;
        let replacement = self.runtime.rebuild_region_attempts(failed, &topology(&regions))?;
        if replacement.logical_task_ids.len() != replacement.active_attempt_ids.len()
            || replacement.logical_task_ids.first() != Some(&logical_task_id)
        {
            return Err("region rebuild produced an invalid active tail"
                .to_owned()
                .into());
        }
        // The rebuilt tasks share the failed task's backoffer (Go keeps one
        // `bo` across `handleTaskOnce`'s remaining tasks).
        let backoffer = self.backoffers.remove(&logical_task_id);
        self.active_attempts.remove(&logical_task_id);
        self.logical_order.splice(
            self.logical_index..=self.logical_index,
            replacement.logical_task_ids.iter().copied(),
        );
        for (logical_task_id, attempt_id) in replacement
            .logical_task_ids
            .into_iter()
            .zip(replacement.active_attempt_ids)
        {
            if let Some(backoffer) = &backoffer {
                self.backoffers
                    .insert(logical_task_id, Arc::clone(backoffer));
            }
            self.active_attempts.insert(logical_task_id, attempt_id);
        }
        Ok(())
    }

    /// Go `handleCopResponse`'s "Request range exceeds bound" arm: invalidate
    /// the region, back off `BoRegionMiss` and rebuild the task's ranges
    /// without bucket splitting -- at most [`MAX_EXCEEDS_BOUND_RETRIES`] times
    /// once a bucket-less task still meets it.
    fn rebuild_after_exceeds_bound(
        &mut self,
        logical_task_id: u64,
        attempt_id: u64,
        backoffer: &CopBackoffer,
        region: (u64, u64, u64),
        message: String,
    ) -> Result<(), NativeCopError> {
        let retry = match self.exceeds_bound.get(&logical_task_id) {
            Some(&retry) if retry >= MAX_EXCEEDS_BOUND_RETRIES => {
                return Err(format!(
                    "request range exceeds bound persists after bucket-less retry and exceeded \
                     retry budget, region_id:{}, region_ver:{}, retry:{retry}/{}, error:{message}",
                    region.0, region.2, MAX_EXCEEDS_BOUND_RETRIES
                )
                .into());
            }
            Some(&retry) => retry + 1,
            None => 1,
        };
        self.shared.store.invalidate_region(region);
        let failed = self.runtime.consume_region_error(attempt_id)?;
        self.shared.store.backoff_region_miss(
            backoffer,
            format!(
                "Request range exceeds bound: region_id:{}, region_ver:{}, error:{message}",
                region.0, region.2
            ),
        )?;
        self.check_active()?;
        let ranges = self.runtime.retry_ranges_from(&failed)?;
        // Go `buildCopTasks` with `skipBuckets`: split by region only.
        let regions = locate(self.shared.store.as_ref(), ranges.iter(), &self.shared.kv_context)?;
        let mut topology = topology(&regions);
        for region in &mut topology {
            region.bucket_keys.clear();
        }
        let replacement = self.runtime.rebuild_region_attempts(failed, &topology)?;
        if replacement.logical_task_ids.len() != replacement.active_attempt_ids.len()
            || replacement.logical_task_ids.first() != Some(&logical_task_id)
        {
            return Err("region rebuild produced an invalid active tail"
                .to_owned()
                .into());
        }
        let backoffer = self.backoffers.remove(&logical_task_id);
        self.active_attempts.remove(&logical_task_id);
        self.logical_order.splice(
            self.logical_index..=self.logical_index,
            replacement.logical_task_ids.iter().copied(),
        );
        for (logical_task_id, attempt_id) in replacement
            .logical_task_ids
            .into_iter()
            .zip(replacement.active_attempt_ids)
        {
            if let Some(backoffer) = &backoffer {
                self.backoffers
                    .insert(logical_task_id, Arc::clone(backoffer));
            }
            self.exceeds_bound.insert(logical_task_id, retry);
            self.active_attempts.insert(logical_task_id, attempt_id);
        }
        Ok(())
    }

    /// Go `handleLockErr`: resolve the lock, remember what was resolved for
    /// this snapshot's later sends, back off while its owner is alive, and
    /// send the same task again.
    fn retry_after_lock(
        &mut self,
        logical_task_id: u64,
        attempt_id: u64,
        backoffer: &CopBackoffer,
        lock_hints: &mut RequestLockHints,
        context: &tidb_proto::KvrpcContext,
        lock: &tidb_proto::KvrpcLockInfo,
    ) -> Result<(), NativeCopError> {
        self.handle_lock_err(backoffer, lock_hints, context, lock)?;
        let failed = self.runtime.consume_failed_attempt(attempt_id)?;
        let replacement = self.runtime.retry_transport_attempt(failed)?;
        match (
            replacement.logical_task_ids.as_slice(),
            replacement.active_attempt_ids.as_slice(),
        ) {
            ([logical], [attempt]) if *logical == logical_task_id => {
                self.active_attempts.insert(*logical, *attempt);
                Ok(())
            }
            _ => Err("lock retry did not produce one attempt".to_owned().into()),
        }
    }
}

impl<S: NativeCopStore + ?Sized> NativeCopResponse<S> {
    /// Go `handleLockErr`'s resolution: resolve the lock, remember what was
    /// resolved for this snapshot's later sends, and back off while its
    /// owner is alive.
    fn handle_lock_err(
        &mut self,
        backoffer: &CopBackoffer,
        lock_hints: &mut RequestLockHints,
        context: &tidb_proto::KvrpcContext,
        lock: &tidb_proto::KvrpcLockInfo,
    ) -> Result<(), NativeCopError> {
        if let Some(callback) = &self.shared.event_callback {
            callback(tidb_trxevents::wrap_cop_meet_lock(Some(Arc::new(
                tidb_trxevents::CopMeetLock {
                    lock_info: Some(Arc::new(lock.clone())),
                },
            ))));
        }
        let locks = if lock.shared_lock_infos.is_empty() {
            vec![lock.clone()]
        } else {
            lock.shared_lock_infos.clone()
        };
        // Cop workers share lock sets that may have changed after this RPC
        // was sent. Pass this request's hints only until the first
        // ignored-hint backoff, so children from one response cannot exhaust
        // the budget before a retry.
        let lock_hints_in_request = if lock_hints.backed_off_for_ignored_lock_hint {
            tikv_client::txnkv::txnlock::LockHintsInRequest::default()
        } else {
            tikv_client::txnkv::txnlock::LockHintsInRequest::new(
                &lock_hints.resolved,
                &lock_hints.committed,
            )
        };
        let recovered = self.shared.store.resolve_lock(
            backoffer,
            context,
            locks.clone(),
            lock_hints_in_request.clone(),
            self.shared.metadata.start_ts,
            &self.shared.kv_context,
        )?;
        // A successful resolver call has backed off if any lock matched its
        // hints. Unhinted locks must leave that backoff available for later
        // children.
        if locks.iter().any(|lock| {
            lock_hints_in_request.resolved.contains(&lock.lock_version)
                || lock_hints_in_request.committed.contains(&lock.lock_version)
        }) {
            lock_hints.backed_off_for_ignored_lock_hint = true;
        }
        self.shared.snapshot_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .absorb(&recovered);
        if !recovered.ttl.is_zero() {
            let max_sleep_ms = u64::try_from(recovered.ttl.as_millis()).unwrap_or(u64::MAX);
            self.shared.store
                .backoff_lock_fast(backoffer, max_sleep_ms, format!("{lock:?}"))?;
        }
        self.check_active()?;
        Ok(())
    }

    /// Go `handleBatchCopResponse`'s remains: a child whose region moved is
    /// located again, a locked child waits for its lock, and each runs as a
    /// task of its own after its parent, on the parent's `bo`.
    fn schedule_batched_remains(
        &mut self,
        parent_logical_task_id: u64,
        backoffer: &CopBackoffer,
        lock_hints: &mut RequestLockHints,
        context: &tidb_proto::KvrpcContext,
        remains: Vec<BatchedRemain>,
    ) -> Result<(), NativeCopError> {
        if remains.is_empty() {
            return Ok(());
        }
        let mut tasks = Vec::new();
        for remain in remains {
            match remain.cause {
                BatchedRemainCause::RegionError(error) => {
                    self.shared.store.backoff_region_miss(backoffer, error)?;
                    let regions = locate(self.shared.store.as_ref(), remain.task.ranges.iter(), &self.shared.kv_context)?;
                    tasks.extend(self.runtime.child_retry_tasks(&remain.task, &topology(&regions))?);
                }
                BatchedRemainCause::Locked(lock) => {
                    self.handle_lock_err(backoffer, lock_hints, context, &lock)?;
                    tasks.push(remain.task);
                }
                BatchedRemainCause::Unanswered => tasks.push(remain.task),
            }
        }
        self.check_active()?;
        let added = self
            .runtime
            .add_tasks_after(parent_logical_task_id, tasks)?;
        let position = self
            .logical_order
            .iter()
            .position(|id| *id == parent_logical_task_id)
            .map_or(self.logical_order.len(), |position| position + 1);
        self.logical_order
            .splice(position..position, added.logical_task_ids.iter().copied());
        for (logical_task_id, attempt_id) in added
            .logical_task_ids
            .into_iter()
            .zip(added.active_attempt_ids)
        {
            self.backoffers
                .insert(logical_task_id, Arc::clone(backoffer));
            self.active_attempts.insert(logical_task_id, attempt_id);
        }
        Ok(())
    }
}

impl<S: NativeCopStore + ?Sized> tidb_kv::Response for NativeCopResponse<S> {
    fn next(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError> {
        loop {
            if let Some(ready) = self.try_next_ready_inner() {
                return ready;
            }
            let logical_task_id = self.logical_order[self.logical_index];
            let Some(&attempt_id) = self.active_attempts.get(&logical_task_id) else {
                return self.fail("open logical task has no active attempt".to_owned());
            };
            if let Err(error) = self.dispatch(logical_task_id, attempt_id) {
                self.closed = true;
                if self.shared.cancellation.is_cancelled() {
                    return Err(crate::cop_client::cancelled_error(self.shared.variables.as_deref()));
                }
                return Err(error.into());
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
        let tasks = self.logical_order.len();
        let use_row_hints = opt_row_hint(self.shared.metadata.request_source.internal);
        let small = if use_row_hints {
            self.runtime.small_task_count()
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

    fn store_batch_counts(&self) -> Option<Arc<tidb_kv::StoreBatchCounts>> {
        Some(self.runtime.store_batch_counts())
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
        self.try_next_ready_inner()
    }

    fn mem_tracker(&self) -> Option<Arc<tidb_memory::Tracker>> {
        self.shared.metadata.mem_tracker.clone()
    }

    fn take_response_charge(&mut self) -> i64 {
        std::mem::take(&mut self.response_charge)
    }

    fn task_count(&self) -> usize {
        self.logical_order.len()
    }

    /// Go `len(it.tasks) > 0` after `liteSendReq`: a task whose last page
    /// was accepted is done, though its queued responses and close event are
    /// still to be read.
    fn has_remaining_work(&self) -> bool {
        !self.closed
            && self.logical_order[self.logical_index.min(self.logical_order.len())..]
                .iter()
                .any(|&logical_task_id| !self.runtime.task_complete(logical_task_id))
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
        self.runtime.first_task()
    }

    fn use_row_hints(&self) -> bool {
        opt_row_hint(self.shared.metadata.request_source.internal)
    }

    fn start_worker(&mut self) {}

    /// Go `copIterator.open`: one source per task for the worker pool, even
    /// for one worker -- each task retires on its own, which is where the
    /// rate-limit action destroys a send token (`destroyTokenIfNeeded`).
    fn into_tasks(mut self) -> Vec<Self> {
        // Go's copIterator over no task has no worker to feed.
        if self.logical_order.is_empty() {
            return Vec::new();
        }
        self.runtime
            .take_tasks()
            .into_iter()
            .map(|(logical_task_id, runtime)| Self {
                shared: Arc::clone(&self.shared),
                runtime,
                response_charge: 0,
                logical_order: vec![logical_task_id],
                active_attempts: self
                    .active_attempts
                    .remove(&logical_task_id)
                    .map(|attempt_id| (logical_task_id, attempt_id))
                    .into_iter()
                    .collect(),
                logical_index: 0,
                closed: false,
                backoffers: BTreeMap::new(),
                exceeds_bound: self
                    .exceeds_bound
                    .remove(&logical_task_id)
                    .map(|retry| (logical_task_id, retry))
                    .into_iter()
                    .collect(),
                kv_client_stats: None,
                limiter_wait: Default::default(),
            })
            .collect()
    }
}

impl<S: ?Sized> Drop for NativeCopResponse<S> {
    fn drop(&mut self) {
        let charge = std::mem::take(&mut self.response_charge);
        if charge != 0 {
            if let Some(tracker) = &self.shared.metadata.mem_tracker {
                let _ = tracker.consume(-charge);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{CopReadTaskError, NativeCopError};
    use tidb_kv::QueryResponseError;

    /// Go `handleCopOtherError` and `handleBatchCopResponse`.
    #[test]
    fn a_task_other_error_keeps_gos_text() {
        let message = |error| match QueryResponseError::from(NativeCopError::Task(error)) {
            QueryResponseError::Source(message) => message,
            other => panic!("{other:?}"),
        };
        assert_eq!(message(CopReadTaskError::OtherError("boom".to_owned())), "other error: boom");
        assert_eq!(message(CopReadTaskError::BatchedTaskNotFound(7)), "task id 7 not found");
        let conflict = "write conflict, txnStartTS=1".to_owned();
        assert!(matches!(
            QueryResponseError::from(NativeCopError::Task(CopReadTaskError::OtherError(conflict.clone()))),
            QueryResponseError::Sql { code: tidb_errno::errcode::ErrWriteConflict, message } if message == conflict
        ));
    }

    /// Go `ToTiDBErr`: a read whose region-miss budget ran out fails with
    /// `ErrRegionUnavailable` (9005), and the task state machine's
    /// `ErrMaxKeysReadExceeded` keeps its code.
    #[test]
    fn exhausted_backoffs_and_task_errors_keep_gos_codes() {
        let region_unavailable = QueryResponseError::from(NativeCopError::Client(
            tikv_client::Error::Static(tikv_client::error::StaticError::RegionUnavailable),
        ));
        assert!(
            matches!(
                region_unavailable,
                QueryResponseError::Sql { code: 9005, .. }
            ),
            "{region_unavailable:?}"
        );
        // Not a backoff sentinel: Go's `handleTaskOnce` still converts it
        // (`ErrLockAcquireFailAndNoWaitSet`, 3572).
        let no_wait = QueryResponseError::from(NativeCopError::Client(tikv_client::Error::Static(
            tikv_client::error::StaticError::LockAcquireFailedNoWait,
        )));
        assert!(matches!(no_wait, QueryResponseError::Sql { code: 3572, .. }), "{no_wait:?}");
        let max_keys_read =
            QueryResponseError::from(NativeCopError::Task(super::CopReadTaskError::MaxKeysRead));
        assert!(
            matches!(max_keys_read, QueryResponseError::Sql { code: 8274, .. }),
            "{max_keys_read:?}"
        );
    }

    /// Go `copIterator.Next`'s `CheckVisibility` goes through `ToTiDBErr`:
    /// a read GC has overtaken is `ErrTxnAbortedByGC` (9006) with client-go's
    /// text, a stale safe-point cache `ErrPDServerTimeout` (9001).
    #[test]
    fn visibility_failures_keep_gos_codes() {
        let cache = tikv_client::tikv::TxnSafePointCache::new(450, std::time::Instant::now());
        let aborted = cache.check_visibility(449).unwrap_err();
        let expected = aborted.to_string();
        let converted = QueryResponseError::from(NativeCopError::Client(aborted));
        assert!(
            matches!(
                &converted,
                QueryResponseError::Sql { code: 9006, message } if *message == expected
            ),
            "{converted:?}"
        );
        let stale = cache
            .check_visibility_at(u64::MAX, std::time::Instant::now() + std::time::Duration::from_secs(100))
            .unwrap_err();
        let stale = QueryResponseError::from(NativeCopError::Client(stale));
        assert!(
            matches!(stale, QueryResponseError::Sql { code: 9001, .. }),
            "{stale:?}"
        );
    }
}

#[cfg(test)]
mod checksum_variables_tests {
    /// Go `ingestctrl.TestDoChecksumWithTikv` through `checksum.Executor.Execute`:
    /// the worker backoffer must receive the executor's per-request variables.
    #[test]
    fn test_do_checksum_with_tikv() {
        let mut variables = tikv_client::Variables::default();
        variables.backoff_weight = 30;
        let variables = std::sync::Arc::new(variables);
        let request = tidb_kv::TransportRequest::new(
            Default::default(),
            std::sync::Arc::new(tidb_kv::CancelHandle::default()),
        )
        .with_variables(variables.clone());
        let request = request.bind(tidb_kv::TransportBinding::new()).unwrap();
        let backoffer = crate::cop_client::new_backoffer_with_vars(Default::default(), crate::cop_client::COP_NEXT_MAX_BACKOFF, request.variables());
        assert!(std::sync::Arc::ptr_eq(backoffer.variables(), &variables));
        assert_eq!(backoffer.variables().backoff_weight, 30);
        assert_eq!(
            crate::cop_client::new_backoffer_with_vars(Default::default(), crate::cop_client::COP_NEXT_MAX_BACKOFF, None).variables().backoff_weight,
            tikv_client::Variables::default().backoff_weight
        );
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

/// Go `pkg/store/copr/coprocessor_test.go`'s ignored-lock-hint cases (Go
/// master ead9d38239a), over a store that answers like Go's
/// `ignoredLockHintCopClient` and resolves like client-go's
/// `ResolveLocksWithOpts` for a read: a lock named in the request's hints
/// costs one `txnLockFast` backoff (`backoffOnLockHintsInRequest`).
#[cfg(test)]
mod lock_hint_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tidb_goruntime::sync::Mutex;
    use tidb_proto::{CoprocessorRequest, CoprocessorResponse, KvrpcLockInfo, StoreBatchTaskResponse};
    use tidb_kv::lock::LockRecoveryResult;
    use tidb_kv::{KeyRange, KvRequestMetadata, PartitionedKeyRanges, RequestType, StoreType};

    /// Go `ignoredLockHintCopClient` plus client-go's lock resolver.
    struct IgnoredLockHintCopStore {
        committed_hint: bool,
        parent_lock: Option<KvrpcLockInfo>,
        child_locks: Vec<KvrpcLockInfo>,
        /// Go `bo.GetBackoffTimes()["txnLockFast"]`.
        lock_fast_backoffs: AtomicUsize,
        /// Go `cleanedKeys`: the keys every resolve cleaned.
        cleaned_keys: AtomicUsize,
        sent: Mutex<Vec<CoprocessorRequest>>,
    }

    impl NativeCopStore for IgnoredLockHintCopStore {
        fn cluster_id(&self) -> u64 {
            0
        }

        fn locate<'a>(
            &self,
            _ranges: &mut (dyn Iterator<Item = (&'a [u8], &'a [u8])> + Send),
            _kv_context: &tidb_kv::StatementKvContext,
        ) -> Result<Vec<tikv_client::RegionWithLeader>, tikv_client::Error> {
            unreachable!("the worker's tasks are built from a fixed topology")
        }

        fn send(
            &self,
            _backoffer: &CopBackoffer,
            request: CoprocessorRequest,
            _region: (u64, u64, u64),
            _timeout: Duration,
            _kv_context: &tidb_kv::StatementKvContext,
            _stats: Option<Arc<tikv_client::RegionRequestRuntimeStats>>,
        ) -> Result<NativeCopSend, tikv_client::Error> {
            let response = CoprocessorResponse {
                locked: self.parent_lock.clone(),
                batch_responses: request
                    .tasks
                    .iter()
                    .zip(&self.child_locks)
                    .map(|(task, lock)| StoreBatchTaskResponse {
                        task_id: task.task_id,
                        locked: Some(lock.clone()),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            };
            self.sent.lock().unwrap().push(request);
            Ok(NativeCopSend::Response(response, None))
        }

        fn resolve_lock(
            &self,
            _backoffer: &CopBackoffer,
            _context: &tidb_proto::KvrpcContext,
            locks: Vec<KvrpcLockInfo>,
            lock_hints_in_request: tikv_client::txnkv::txnlock::LockHintsInRequest,
            _caller_start_ts: u64,
            _kv_context: &tidb_kv::StatementKvContext,
        ) -> Result<LockRecoveryResult, tikv_client::Error> {
            // client-go `backoffOnLockHintsInRequest` (`ForRead`).
            if locks.iter().any(|lock| {
                lock_hints_in_request.resolved.contains(&lock.lock_version)
                    || lock_hints_in_request.committed.contains(&lock.lock_version)
            }) {
                self.lock_fast_backoffs.fetch_add(1, Ordering::SeqCst);
            }
            self.cleaned_keys.fetch_add(locks.len(), Ordering::SeqCst);
            let txn_ids = locks.iter().map(|lock| lock.lock_version).collect();
            // CheckTxnStatus answers committed (`LockTs + 1`) or rolled back.
            Ok(if self.committed_hint {
                LockRecoveryResult {
                    access_locks: txn_ids,
                    ..Default::default()
                }
            } else {
                LockRecoveryResult {
                    ignore_locks: txn_ids,
                    ..Default::default()
                }
            })
        }

        fn backoff_region_miss(
            &self,
            _backoffer: &CopBackoffer,
            reason: String,
        ) -> Result<(), tikv_client::Error> {
            panic!("unexpected region miss: {reason}")
        }

        fn backoff_lock_fast(
            &self,
            _backoffer: &CopBackoffer,
            _max_sleep_ms: u64,
            _reason: String,
        ) -> Result<(), tikv_client::Error> {
            self.lock_fast_backoffs.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn update_buckets_if_needed(&self, _region: (u64, u64, u64), _request: u64, _latest: u64) {}

        fn invalidate_region(&self, _region: (u64, u64, u64)) {}

        fn check_visibility(&self, _start_ts: u64) -> Result<(), tikv_client::Error> {
            Ok(())
        }
    }

    /// Go `newIgnoredLockHintCopWorker`: one parent task on store 1 carrying
    /// `children` batched tasks, its snapshot's lock set already holding the
    /// hinted transactions (`it.resolvedLocks.Put` / `it.committedLocks.Put`).
    fn new_ignored_lock_hint_cop_worker(
        store: Arc<IgnoredLockHintCopStore>,
        children: usize,
        hints: &[u64],
    ) -> NativeCopResponse<IgnoredLockHintCopStore> {
        let key = |i: usize| format!("{i:08}").into_bytes();
        let topology: Vec<_> = (0..=children)
            .map(|i| RegionTaskTopology {
                region_id: u64::try_from(i + 1).unwrap(),
                region_epoch: Some(RegionTaskEpoch::default()),
                peer: Some(RegionTaskPeer {
                    id: u64::try_from(i + 1).unwrap(),
                    store_id: 1,
                    ..Default::default()
                }),
                start_key: key(i).into(),
                end_key: key(i + 1).into(),
                store_batch_eligible: true,
                ..Default::default()
            })
            .collect();
        let mut metadata = KvRequestMetadata::default();
        metadata.request_type = RequestType::Dag;
        metadata.store_type = StoreType::TiKv;
        metadata.data = Some(vec![42; 16].into());
        metadata.start_ts = 100;
        metadata.store_batch_size = isize::try_from(children).unwrap();
        metadata.allow_batch_task_data_merge = true;
        // `NativeCopTransport::send`'s coordinator metadata.
        metadata.keep_order = true;
        metadata.key_ranges = Some(
            PartitionedKeyRanges::new_non_partitioned(vec![KeyRange {
                start_key: key(0).into(),
                end_key: key(children + 1).into(),
            }])
            .into(),
        );
        let runtime = CopReadTaskRuntime::prepare_for_transport(
            &metadata,
            &topology,
            None,
            super::super::ReadEngineGeneration::Classic,
            0,
        )
        .unwrap();
        let mut logical_order = Vec::new();
        let mut active_attempts = BTreeMap::new();
        for (attempt_id, task) in runtime.initial_tasks() {
            logical_order.push(task.task_id);
            active_attempts.insert(task.task_id, attempt_id);
        }
        assert_eq!(logical_order.len(), 1, "every child rides the parent's RPC");
        let mut locks = SnapshotLockSet::default();
        let classified = LockRecoveryResult {
            ignore_locks: if store.committed_hint { Vec::new() } else { hints.to_vec() },
            access_locks: if store.committed_hint { hints.to_vec() } else { Vec::new() },
            ..Default::default()
        };
        locks.absorb(&classified);
        let cancellation = Arc::new(CancelHandle::default());
        let call = cancellation.context();
        let keep_order = runtime.request_metadata().keep_order;
        let shared = Arc::new(NativeCopShared {
            store,
            cluster_id: 0,
            trace: None,
            trace_parent: None,
            event_callback: None,
            cancellation,
            call,
            rpc_interceptor: Default::default(),
            kv_context: tidb_kv::StatementKvContext::default(),
            variables: None,
            timeout: Duration::from_secs(60),
            metadata: runtime.request_metadata_arc(),
            keep_order,
            snapshot_locks: Arc::new(tidb_goruntime::sync::Mutex::new(locks)),
            build_task_elapsed: Duration::ZERO,
        });
        NativeCopResponse {
            shared,
            runtime,
            response_charge: 0,
            logical_order,
            active_attempts,
            logical_index: 0,
            closed: false,
            backoffers: BTreeMap::new(),
            exceeds_bound: BTreeMap::new(),
            kv_client_stats: None,
            limiter_wait: Default::default(),
        }
    }

    /// Go `testCoprocessorBacksOffOncePerResponseForIgnoredLockHints`.
    #[test]
    fn test_coprocessor_backs_off_once_per_response_for_ignored_lock_hints() {
        for (hint_name, committed) in [("resolved", false), ("committed", true)] {
            for (name, children, parent_txn_id, first_child_txn_id, shared_lock) in [
                ("four children", 4, 0, 42, false),
                ("many children", 64, 0, 42, false),
                ("parent and children", 4, 42, 42, false),
                ("unhinted parent", 4, 41, 42, false),
                ("unhinted first child", 4, 0, 41, false),
                ("different hinted transactions", 4, 0, 43, false),
                ("shared child lock", 4, 0, 42, true),
            ] {
                let new_lock = |txn_id: u64, key: u8| KvrpcLockInfo {
                    key: vec![b'k', key],
                    primary_lock: vec![b'p', u8::try_from(txn_id).unwrap()],
                    lock_version: txn_id,
                    lock_ttl: 1,
                    txn_size: u64::try_from(children + 1).unwrap(),
                    lock_type: tidb_proto::KvrpcOp::Put as i32,
                    ..Default::default()
                };
                let (mut expected_retries, mut expected_cleaned_keys) = (children, children);
                let parent_lock = (parent_txn_id != 0).then(|| {
                    expected_retries += 1;
                    expected_cleaned_keys += 1;
                    new_lock(parent_txn_id, 0)
                });
                let child_locks = (0..children)
                    .map(|i| {
                        let id = u8::try_from(i + 1).unwrap();
                        if i != 0 {
                            return new_lock(42, id);
                        }
                        let lock = new_lock(first_child_txn_id, id);
                        if shared_lock {
                            expected_cleaned_keys += 1;
                            return KvrpcLockInfo {
                                shared_lock_infos: vec![new_lock(41, id), lock],
                                ..Default::default()
                            };
                        }
                        lock
                    })
                    .collect();
                let store = Arc::new(IgnoredLockHintCopStore {
                    committed_hint: committed,
                    parent_lock,
                    child_locks,
                    lock_fast_backoffs: AtomicUsize::new(0),
                    cleaned_keys: AtomicUsize::new(0),
                    sent: Mutex::new(Vec::new()),
                });
                let mut worker =
                    new_ignored_lock_hint_cop_worker(Arc::clone(&store), children, &[42, 43]);
                let logical_task_id = worker.logical_order[0];
                let attempt_id = worker.active_attempts[&logical_task_id];
                worker.dispatch(logical_task_id, attempt_id).unwrap();

                let case = format!("{hint_name}/{name}");
                let sent = store.sent.lock().unwrap();
                assert_eq!(sent.len(), 1, "{case}");
                assert_eq!(sent[0].tasks.len(), children, "{case}");
                let context = sent[0].context.as_ref().unwrap();
                let hinted = if committed { &context.committed_locks } else { &context.resolved_locks };
                assert_eq!(hinted, &[42, 43], "{case}");
                // Go `result.remains`: each locked child runs again as a task
                // of its own, and a locked parent sends its task again.
                let parent_retried = worker
                    .active_attempts
                    .get(&logical_task_id)
                    .is_some_and(|attempt| *attempt != attempt_id);
                assert_eq!(
                    worker.logical_order.len() - 1 + usize::from(parent_retried),
                    expected_retries,
                    "{case}"
                );
                assert_eq!(store.lock_fast_backoffs.load(Ordering::SeqCst), 1, "{case}");
                // Suppressing duplicate hint backoffs must still resolve every lock.
                assert_eq!(store.cleaned_keys.load(Ordering::SeqCst), expected_cleaned_keys, "{case}");
            }
        }
    }
}

/// Go `handleTaskOnce`'s `req.PredictedReadBytes = worker.predictedReadBytes()`
/// (ab7d93b603b): the transport hands the shared EMA's prediction to the
/// store with every RPC once the request has a byte budget.
#[cfg(test)]
mod pre_charge_hint_tests {
    use super::*;
    use tidb_goruntime::sync::Mutex;
    use tidb_proto::{
        CoprocessorExecDetailsV2, CoprocessorKeyRange, CoprocessorRequest, CoprocessorResponse,
        CoprocessorScanDetailV2, KvrpcLockInfo,
    };
    use tidb_kv::lock::LockRecoveryResult;
    use tidb_kv::{KeyRange, KvRequestMetadata, PartitionedKeyRanges, RequestType, StoreType};

    /// Answers the first page with 4096 read bytes and a remaining range,
    /// the second as the last page; records each send's hint.
    #[derive(Default)]
    struct PagingStore {
        hints: Mutex<Vec<u64>>,
    }

    impl NativeCopStore for PagingStore {
        fn cluster_id(&self) -> u64 {
            0
        }

        fn locate<'a>(
            &self,
            _ranges: &mut (dyn Iterator<Item = (&'a [u8], &'a [u8])> + Send),
            _kv_context: &tidb_kv::StatementKvContext,
        ) -> Result<Vec<tikv_client::RegionWithLeader>, tikv_client::Error> {
            unreachable!("the worker's tasks are built from a fixed topology")
        }

        fn send(
            &self,
            _backoffer: &CopBackoffer,
            _request: CoprocessorRequest,
            _region: (u64, u64, u64),
            _timeout: Duration,
            _kv_context: &tidb_kv::StatementKvContext,
            _stats: Option<Arc<tikv_client::RegionRequestRuntimeStats>>,
        ) -> Result<NativeCopSend, tikv_client::Error> {
            unreachable!("the transport sends prepared envelopes")
        }

        fn send_prepared(
            &self,
            _backoffer: &CopBackoffer,
            _request: &crate::coprocessor_request::CoprocessorRequestEnvelope,
            _context: &tidb_proto::KvrpcContext,
            _region: (u64, u64, u64),
            _timeout: Duration,
            _kv_context: &tidb_kv::StatementKvContext,
            _stats: Option<Arc<tikv_client::RegionRequestRuntimeStats>>,
            predicted_read_bytes: u64,
            _limiter: Option<Arc<dyn tikv_client::RequestAttemptLimiter>>,
        ) -> Result<NativeCopSend, tikv_client::Error> {
            let mut hints = self.hints.lock().unwrap();
            hints.push(predicted_read_bytes);
            let first = hints.len() == 1;
            Ok(NativeCopSend::Response(
                CoprocessorResponse {
                    data: b"page".to_vec().into(),
                    range: first.then(|| CoprocessorKeyRange { start: b"a".to_vec().into(), end: b"b".to_vec().into() }),
                    exec_details_v2: Some(Box::new(CoprocessorExecDetailsV2 {
                        scan_detail_v2: Some(CoprocessorScanDetailV2 {
                            processed_versions_size: 4096,
                            total_versions_size: 4096,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                },
                None,
            ))
        }

        fn resolve_lock(
            &self,
            _backoffer: &CopBackoffer,
            _context: &tidb_proto::KvrpcContext,
            _locks: Vec<KvrpcLockInfo>,
            _lock_hints_in_request: tikv_client::txnkv::txnlock::LockHintsInRequest,
            _caller_start_ts: u64,
            _kv_context: &tidb_kv::StatementKvContext,
        ) -> Result<LockRecoveryResult, tikv_client::Error> {
            unreachable!("no lock")
        }

        fn backoff_region_miss(&self, _backoffer: &CopBackoffer, reason: String) -> Result<(), tikv_client::Error> {
            panic!("unexpected region miss: {reason}")
        }

        fn backoff_lock_fast(
            &self,
            _backoffer: &CopBackoffer,
            _max_sleep_ms: u64,
            _reason: String,
        ) -> Result<(), tikv_client::Error> {
            Ok(())
        }

        fn update_buckets_if_needed(&self, _region: (u64, u64, u64), _request: u64, _latest: u64) {}

        fn invalidate_region(&self, _region: (u64, u64, u64)) {}

        fn check_visibility(&self, _start_ts: u64) -> Result<(), tikv_client::Error> {
            Ok(())
        }
    }

    fn hints_for(size_bytes: u64) -> Vec<u64> {
        let store = Arc::new(PagingStore::default());
        let topology = vec![RegionTaskTopology {
            region_id: 1,
            region_epoch: Some(RegionTaskEpoch::default()),
            peer: Some(RegionTaskPeer { id: 1, store_id: 1, ..Default::default() }),
            start_key: b"a".into(),
            end_key: b"z".into(),
            ..Default::default()
        }];
        let mut metadata = KvRequestMetadata::default();
        metadata.request_type = RequestType::Dag;
        metadata.store_type = StoreType::TiKv;
        metadata.data = Some(vec![42; 16].into());
        metadata.start_ts = 100;
        metadata.keep_order = true;
        metadata.paging.enabled = true;
        metadata.paging.min_size = 2;
        metadata.paging.max_size = 8;
        metadata.paging.size_bytes = size_bytes;
        metadata.key_ranges = Some(
            PartitionedKeyRanges::new_non_partitioned(vec![KeyRange {
                start_key: b"a".to_vec().into(),
                end_key: b"z".to_vec().into(),
            }])
            .into(),
        );
        let mut worker = worker_for(&store, &metadata, &topology);
        let logical_task_id = worker.logical_order[0];
        for _ in 0..2 {
            let attempt_id = worker.active_attempts[&logical_task_id];
            worker.dispatch(logical_task_id, attempt_id).unwrap();
        }
        let hints = store.hints.lock().unwrap().clone();
        hints
    }

    fn worker_for(
        store: &Arc<PagingStore>,
        metadata: &KvRequestMetadata,
        topology: &[RegionTaskTopology],
    ) -> NativeCopResponse<PagingStore> {
        let runtime = CopReadTaskRuntime::prepare_for_transport(
            metadata,
            topology,
            None,
            super::super::ReadEngineGeneration::Classic,
            0,
        )
        .unwrap();
        let mut logical_order = Vec::new();
        let mut active_attempts = BTreeMap::new();
        for (attempt_id, task) in runtime.initial_tasks() {
            logical_order.push(task.task_id);
            active_attempts.insert(task.task_id, attempt_id);
        }
        let cancellation = Arc::new(CancelHandle::default());
        let call = cancellation.context();
        let shared = Arc::new(NativeCopShared {
            store: Arc::clone(store),
            cluster_id: 0,
            trace: None,
            trace_parent: None,
            event_callback: None,
            cancellation,
            call,
            rpc_interceptor: Default::default(),
            kv_context: tidb_kv::StatementKvContext::default(),
            variables: None,
            timeout: Duration::from_secs(60),
            metadata: runtime.request_metadata_arc(),
            keep_order: metadata.keep_order,
            snapshot_locks: Arc::default(),
            build_task_elapsed: Duration::ZERO,
        });
        NativeCopResponse {
            shared,
            runtime,
            response_charge: 0,
            logical_order,
            active_attempts,
            logical_index: 0,
            closed: false,
            backoffers: BTreeMap::new(),
            exceeds_bound: BTreeMap::new(),
            kv_client_stats: None,
            limiter_wait: Default::default(),
        }
    }

    /// Go `testStoreBatchCopRPCTimeout`: four regions on one store build one
    /// primary task carrying three batched children.
    #[test]
    fn a_serial_store_batch_gets_every_tasks_rpc_timeout() {
        let topology: Vec<_> = (1..=4_u8)
            .map(|i| RegionTaskTopology {
                region_id: u64::from(i),
                region_epoch: Some(RegionTaskEpoch::default()),
                peer: Some(RegionTaskPeer { id: u64::from(i), store_id: 1, ..Default::default() }),
                start_key: vec![i].into(),
                end_key: vec![i + 1].into(),
                store_batch_eligible: true,
                ..Default::default()
            })
            .collect();
        let timeout_for = |serial: bool, read_timeout_ms: u64| {
            let store = Arc::new(PagingStore::default());
            let mut metadata = KvRequestMetadata::default();
            metadata.request_type = RequestType::Analyze;
            metadata.paging.enabled = false;
            metadata.store_type = StoreType::TiKv;
            metadata.data = Some(vec![42; 16].into());
            metadata.start_ts = 100;
            metadata.store_batch_size = 3;
            metadata.allow_batch_task_data_merge = true;
            metadata.allow_unordered_response = true;
            metadata.execute_batch_tasks_serially = serial;
            metadata.tikv_client_read_timeout_ms = read_timeout_ms;
            metadata.key_ranges = Some(
                PartitionedKeyRanges::new_non_partitioned(vec![KeyRange {
                    start_key: vec![1].into(),
                    end_key: vec![5].into(),
                }])
                .into(),
            );
            let mut worker = worker_for(&store, &metadata, &topology);
            assert_eq!(worker.logical_order.len(), 1);
            let logical_task_id = worker.logical_order[0];
            let attempt_id = worker.active_attempts[&logical_task_id];
            let prepared = worker.prepare_dispatch(logical_task_id, attempt_id).unwrap();
            prepared.rpc_timeout
        };
        // TiKV runs a serial store batch under the top task's deadline.
        assert_eq!(timeout_for(true, 0), Duration::from_secs(240));
        assert_eq!(timeout_for(true, 500), Duration::from_secs(2));
        // Concurrently executed children each get their own deadline.
        assert_eq!(timeout_for(false, 0), Duration::from_secs(60));
    }

    #[test]
    fn every_rpc_carries_the_shared_ema_prediction_under_a_byte_budget() {
        // The first page is sent before any observation: zero (b8214940378).
        assert_eq!(hints_for(4 * 1024 * 1024), [0, 4096]);
        // Row-count paging alone sends no hint.
        assert_eq!(hints_for(0), [0, 0]);
    }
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
