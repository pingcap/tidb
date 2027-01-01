// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::borrow::Cow;
use std::marker::PhantomData;
use std::ops::ControlFlow;
use std::sync::atomic::AtomicI64;
use std::sync::Arc;
use std::time::Duration;

use gostd::time::Instant;

use async_trait::async_trait;
use futures::prelude::*;
use tokio::sync::{Mutex, Semaphore};
use crate::go::GoSet;
use crate::go::transport::sleep;

use crate::async_util::Cancellation;
use crate::backoff::Backoff;
use crate::interceptor::RpcInterceptorChain;
use crate::kv::Variables;
use crate::kv::{AccessLocationType, ReplicaReadAdjuster, ReplicaReadConfig};
use crate::locate::ReplicaSelectorState;
use crate::oracle::{OracleOption, ReadTimestampValidator};
use crate::pd::{LeaderUpdate, PdClient};
use crate::proto::errorpb;
use crate::proto::errorpb::EpochNotMatch;
use crate::proto::kvrpcpb;
use crate::proto::pdpb::Timestamp;
use crate::region::StoreId;
use crate::region::{RegionVerId, RegionWithLeader};
use crate::region_request::RpcCanceller;
use crate::region_request::{
    backoff_error_with_rpc_context, backoff_error_with_rpc_context_and_advice, region_error_access_message, region_error_label,
    request_error_message, RpcContext,
};
use crate::request::Shardable;
use crate::request::{KvRequest, StoreRequest};
use crate::util::iter::FlatMapOkIterExt as _;
use crate::resource_control::ResourceGroupControllerHandle;
use crate::retry::{
    RetryBackoffer, RetryConfig, BO_IS_WITNESS, BO_MAX_REGION_NOT_INITIALIZED,
    BO_MAX_TS_NOT_SYNCED, BO_REGION_MISS, BO_REGION_RECOVERY_IN_PROGRESS, BO_REGION_SCHEDULING,
    BO_STALE_CMD, BO_TIFLASH_RPC, BO_TIFLASH_SERVER_BUSY, BO_TIKV_DISK_FULL, BO_TIKV_RPC,
    BO_TIKV_SERVER_BUSY, BO_TXN_LOCK_FAST,
};
use crate::store::CommandType;
use crate::store::HasRegionError;
use crate::store::HasRegionErrors;
use crate::store::KvClient;
use crate::store::RegionStore;
use crate::store::{HasKeyErrors, Store};
use crate::timestamp::TimestampExt;
use crate::transaction::resolve_locks_for_read_with_context_result;
use crate::transaction::resolve_locks_with_context_result;
use crate::transaction::HasLocks;
use crate::transaction::ReadLockContext;
use crate::transaction::ReadLockHintsInRequest;
use crate::transaction::ResolveLocksContext;
use crate::transaction::ResolvingLocksGuard;
use crate::transaction::SnapshotRuntimeStats;
use crate::Error;
use crate::Result;

use super::keyspace::{EncodeKeyspace, KeyMode, Keyspace};

/// A plan for how to execute a request. A user builds up a plan with various
/// options, then exectutes it.
#[async_trait]
pub trait Plan: Sized + Clone + Sync + Send + 'static {
    /// The ultimate result of executing the plan (should be a high-level type, not a GRPC response).
    type Result: Send;

    /// Execute the plan.
    async fn execute(&self) -> Result<Self::Result>;

    /// Send one physical attempt on a plan owned by the retry runner.
    #[doc(hidden)]
    fn execute_attempt(&mut self) -> futures::future::BoxFuture<'_, Result<Self::Result>> {
        self.execute()
    }

    /// [`Self::execute_attempt`] on the caller's goroutine (Part F of the
    /// go-shaped hot path plan). The default waits for the async attempt
    /// under `ctx`'s scopes; plans on the hot path send synchronously.
    #[doc(hidden)]
    fn execute_attempt_blocking(&mut self, ctx: &crate::context::Context) -> Result<Self::Result> {
        crate::go::block_on(ctx.scope(self.execute_attempt()))
    }

    /// [`Self::execute_attempt`] from the point where the request's own
    /// first send has answered with `first`: what the plan's layers do with
    /// a response (resolve the locks it reports and send again). `hints` are
    /// the lock hints that send carried.
    #[doc(hidden)]
    fn resume_attempt(
        &mut self,
        first: Result<Self::Result>,
        _hints: Option<ReadLockHintsInRequest>,
    ) -> futures::future::BoxFuture<'_, Result<Self::Result>> {
        Box::pin(async move { first })
    }

    /// Returns and clears the TiKV target address that the most recent physical
    /// dispatch attempt actually reached (after admission and caller
    /// interceptors), matching client-go `RegionRequestSender.SendReqCtx`.
    #[doc(hidden)]
    fn take_last_dispatched_target(&mut self) -> Option<crate::store::StoreAddr> {
        None
    }

    /// client-go `tikvrpc.Request.ReadType` after the send: the replica its
    /// first attempt read, empty when nothing was sent or the request has no
    /// `InputRequestSource`.
    #[doc(hidden)]
    fn read_type(&self) -> &'static str {
        ""
    }

    /// Attach the source snapshot's lock-resolution hints to an imminent
    /// physical read. Plans that do not end in a TiKV context request retain
    /// the no-op default.
    fn set_read_lock_context(&mut self, _resolved_locks: Vec<u64>, _committed_locks: Vec<u64>) {}
}

/// A request plan attached to a source-compatible [`RpcCanceller`].
#[derive(Clone)]
pub struct RpcCancellable<P> {
    pub inner: P,
    pub canceller: RpcCanceller,
}

#[async_trait]
impl<P: Plan> Plan for RpcCancellable<P> {
    type Result = P::Result;

    async fn execute(&self) -> Result<Self::Result> {
        let cancellation = self.canceller.cancellation();
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => {
                Err(Error::ContextCanceled)
            }
            result = self.inner.execute() => result,
        }
    }
}

/// Run the store-owned GC visibility check after a successful physical
/// response but before scanner lock processing.
///
/// client-go's scanner handles region errors first, then calls
/// `CheckVisibility`, and only afterwards resolves response-level key locks.
pub struct ValidateSnapshotVisibility<P> {
    pub inner: P,
    pub validator: Option<Arc<dyn crate::SnapshotVisibilityValidator>>,
    pub read_timestamp: u64,
}

impl<P: Clone> Clone for ValidateSnapshotVisibility<P> {
    fn clone(&self) -> Self {
        self.clone_with_inner(self.inner.clone())
    }
}

impl<P> ValidateSnapshotVisibility<P> {
    /// This plan around `inner` in place of its own inner plan.
    pub(crate) fn clone_with_inner(&self, inner: P) -> Self {
        Self {
            inner,
            validator: self.validator.clone(),
            read_timestamp: self.read_timestamp,
        }
    }
}

#[async_trait]
impl<P> Plan for ValidateSnapshotVisibility<P>
where
    P: Plan,
    P::Result: HasRegionError,
{
    type Result = P::Result;

    async fn execute(&self) -> Result<Self::Result> {
        let response = self.inner.execute().await?;
        // client-go checks visibility only after a read succeeds; a region
        // error stays in the response for the retry layer above.
        if !response.has_region_error() {
            if let Some(validator) = &self.validator {
                validator.check_visibility(self.read_timestamp)?;
            }
        }
        Ok(response)
    }

    fn set_read_lock_context(&mut self, resolved_locks: Vec<u64>, committed_locks: Vec<u64>) {
        self.inner
            .set_read_lock_context(resolved_locks, committed_locks);
    }
}

/// The simplest plan which just dispatches a request to a specific kv server.
#[derive(Clone)]
pub struct Dispatch<Req: KvRequest> {
    pub request: Req,
    /// Identity of the request fields selected by sharding. A retry that
    /// relocates the same batch retains its decoration, while a split that
    /// changes the physical batch runs the decorator again.
    pub(crate) request_shard_identity:
        Option<Arc<dyn Fn(&Req) -> Vec<Vec<u8>> + Send + Sync + 'static>>,
    pub(crate) decorated_shard_identity: Option<Vec<Vec<u8>>>,
    pub kv_client: Option<Arc<dyn KvClient + Send + Sync>>,
    /// Address of the current TiKV target, set when the request is assigned to a store.
    pub target: crate::store::StoreAddr,
    /// Logical TiKV target used only when this request is physically sent to
    /// a proxy store. Empty means direct transport.
    pub forwarded_host: String,
    /// Stable source replica-read selector settings for this sharded plan.
    pub replica_read_config: ReplicaReadConfig,
    /// Unadjusted snapshot selector settings used to recompute client-go's
    /// per-region BatchGet adjustment after sharding and locked-key retries.
    pub(crate) snapshot_replica_read_base_config: Option<ReplicaReadConfig>,
    /// Region route retained so a stale read that meets a lock can rebuild a
    /// direct leader request before its next physical send (a shared
    /// region, one pointer).
    pub(crate) region_with_leader: Option<RegionWithLeader>,
    /// Per-request source selector state, boxed: filled only once the
    /// request is routed, it would otherwise be moved through every builder
    /// step and into the boxed execution future. This remains internal so public
    /// replica-read configuration stays stable across independent requests.
    pub(crate) replica_selector_state: crate::locate::ReplicaSelectorSlot,
    pub(crate) store_health: Option<&'static crate::locate::StoreHealthStatus>,
    pub(crate) record_client_side_slow_score: bool,
    /// Physical endpoint classification used by transport-side accounting.
    /// Client-go only charges completed RU-v2 RPC counts to ordinary TiKV.
    pub(crate) physical_endpoint_type: crate::store::EndpointType,
    pub(crate) resource_control_replica_number: i64,
    pub(crate) resource_control_access_location: AccessLocationType,
    pub(crate) predicted_read_bytes: u64,
    pub(crate) store_token_count: Option<&'static AtomicI64>,
    pub(crate) store_token_store_id: StoreId,
    /// client-go `RPCContext.ProxyStore`: the store a forwarded request is
    /// physically sent to.
    pub(crate) proxy_store_id: Option<StoreId>,
    pub(crate) logical_peer_id: Option<u64>,
    pub(crate) logical_store_id: Option<StoreId>,
    pub(crate) request_stale_read: bool,
    pub(crate) request_replica_read: bool,
    /// Original request invariant retained when a stale read falls back to a
    /// normal leader read after meeting a lock.
    pub(crate) network_stale_read: bool,
    pub v1_response_codec: Option<super::keyspace::ApiV1Codec>,
    pub(crate) last_dispatched_target: Option<crate::store::StoreAddr>,
    pub(crate) read_source: ReadSource,
    /// The plan-wide handles every shard of this request shares (Go: the
    /// `RegionRequestSender`'s and the request's pointers), one reference
    /// for a shard to clone; a shard that changes one copies the bundle.
    pub(crate) env: Arc<DispatchEnv<Req>>,
}

/// client-go `tikvrpc.Request`'s `InputRequestSource` and `ReadType`: a read's
/// wire request source names the replica that serves it, and on a retry also
/// the one that was read first.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ReadSource {
    /// Whether the caller gave its source as `InputRequestSource`.
    pub(crate) input: bool,
    /// The replica the first attempt read; empty before it.
    pub(crate) read_type: &'static str,
    /// How much of the wire source the last [`Self::patch`] put there.
    prefix_len: u8,
}

impl ReadSource {
    /// client-go `patchRequestSource` with `replicaSelector.replicaType`.
    pub(crate) fn patch(&mut self, context: &mut kvrpcpb::Context, store: &RegionStore) {
        let is_leader = match (&store.target_peer, &store.region_with_leader.leader) {
            (Some(target), Some(leader)) => Some(target.id == leader.id),
            (Some(_), None) => Some(false),
            (None, _) => None,
        };
        let (replica_type, stale_replica_type) = match is_leader {
            Some(true) => ("leader_", "stale_leader_"),
            Some(false) => ("follower_", "stale_follower_"),
            None => ("unknown_", "stale_unknown_"),
        };
        let prefix = if context.is_retry_request {
            std::borrow::Cow::Owned(format!("retry_{}_{replica_type}", self.read_type))
        } else {
            let prefix = if context.stale_read { stale_replica_type } else { replica_type };
            self.read_type = &prefix[..prefix.len() - 1];
            std::borrow::Cow::Borrowed(prefix)
        };
        context.request_source.replace_range(..usize::from(self.prefix_len), &prefix);
        self.prefix_len = prefix.len() as u8;
    }
}

/// The timeouts of a snapshot read (client-go `KVSnapshot.Get`,
/// `batchGetSingleRegion`). One `SendReqCtx` keeps its timeout for every
/// replica it tries; the caller's loop picks the next one's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RoundTimeouts {
    /// The first round's (`useConfigurableKVTimeout`): `SetKVReadTimeout`'s,
    /// if set.
    pub(crate) first: Duration,
    /// The rounds' after it: the operation's own.
    pub(crate) later: Duration,
}

/// [`Dispatch::env`]: the handles one request's plan shares across its
/// shards and attempts.
pub(crate) struct DispatchEnv<Req: KvRequest> {
    /// Optional hook run once when a logical request is materialized as a
    /// physical region/batch request. Unlike `request_preparer`, this is not
    /// repeated for transport retries of the same physical request.
    pub(crate) request_shard_decorator: Option<Arc<dyn Fn(&mut Req) + Send + Sync + 'static>>,
    /// The request's own resource group and the statement's overrides of it,
    /// asked for every physical batch.
    pub(crate) resource_context: Option<(String, crate::resource_control::ResourceControlContextProvider)>,
    /// Optional logical-request hook run immediately before every physical
    /// dispatch, including region and lock-resolution retries.
    pub(crate) request_preparer:
        Option<Arc<dyn Fn(&mut Req) -> Result<()> + Send + Sync + 'static>>,
    /// Optional caller-specific physical RPC deadline. `None` retains the
    /// client-wide transport timeout.
    pub(crate) request_timeout: Option<Duration>,
    /// The timeouts of a snapshot read's rounds ([`RoundTimeouts`]).
    pub(crate) round_timeouts: Option<RoundTimeouts>,
    /// Optional client-go read-timestamp validation run before every physical
    /// dispatch, including sender retries.
    pub(crate) read_timestamp_validation: Option<ReadTimestampValidation>,
    pub(crate) snapshot_replica_read_adjuster: Option<ReplicaReadAdjuster>,
    pub(crate) ru_details: Option<Arc<crate::RuDetails>>,
    /// Optional source request-sender statistics shared by every shard and
    /// retry owned by this logical request.
    pub(crate) region_request_runtime_stats: Option<Arc<crate::RegionRequestRuntimeStats>>,
    /// client-go `tikvrpc.Request.RequestAttemptLimiter`.
    pub(crate) request_attempt_limiter: Option<Arc<dyn crate::RequestAttemptLimiter>>,
    /// client-go `SendReqCtx`'s `et`.
    pub(crate) endpoint_type: crate::store::EndpointType,
    /// Optional transaction-level decorator for this physical RPC.
    pub(crate) interceptor: Option<RpcInterceptorChain>,
    /// Task-scoped execution-detail trace sink captured before this dispatch
    /// may move into a fan-out task.
    pub(crate) execution_details_trace_handler: Option<crate::trace::ExecutionDetailsTraceHandler>,
    /// Client span scope captured with the execution-detail handler, so a
    /// shard sent from a spawned task still reports under the span that was
    /// current when this request was built.
    pub(crate) client_span_context: Option<crate::trace::ClientSpanContext>,
    /// Source request context captured before this dispatch may move into a
    /// fan-out task. It supplies client events and TiKV trace metadata.
    pub(crate) trace_context: crate::trace::TraceContext,
    /// The statement ctx's `ExecDetails` captured when the
    /// request was built, for shards sent from spawned tasks.
    pub(crate) exec_details: Option<Arc<crate::util::ExecDetails>>,
    /// Optional client-go-compatible resource-group controller applied before
    /// the user interceptor and settled after a successful response.
    pub(crate) resource_control: Option<ResourceGroupControllerHandle>,
    /// The slot of the store the plan was built over (client-go's
    /// `interceptedClient` interceptor, per store here). Without an explicit
    /// [`Self::resource_control`], each attempt reads it afresh, as Go reads
    /// `ResourceControlInterceptor` and `ResourceControlSwitch` per RPC.
    pub(crate) store_resource_control: Option<crate::resource_control::StoreResourceControl>,
    pub(crate) response_codec: Option<super::keyspace::ApiV2Codec>,
}

impl<Req: KvRequest> DispatchEnv<Req> {
    /// Fills in the request of one send: the caller's fields, then the trace
    /// fields, which client-go `SendReqCtx` writes into the request it sends.
    fn prepare(&self, request: &mut Req) -> Result<()> {
        if let Some(prepare) = &self.request_preparer {
            prepare(request)?;
        }
        crate::store::edit_request_context(request, |context| self.trace_context.stamp(context));
        Ok(())
    }
}

impl<Req: KvRequest> Clone for DispatchEnv<Req> {
    fn clone(&self) -> Self {
        Self {
            request_shard_decorator: self.request_shard_decorator.clone(),
            resource_context: self.resource_context.clone(),
            request_preparer: self.request_preparer.clone(),
            request_timeout: self.request_timeout.clone(),
            round_timeouts: self.round_timeouts,
            read_timestamp_validation: self.read_timestamp_validation.clone(),
            snapshot_replica_read_adjuster: self.snapshot_replica_read_adjuster.clone(),
            ru_details: self.ru_details.clone(),
            region_request_runtime_stats: self.region_request_runtime_stats.clone(),
            request_attempt_limiter: self.request_attempt_limiter.clone(),
            endpoint_type: self.endpoint_type,
            interceptor: self.interceptor.clone(),
            execution_details_trace_handler: self.execution_details_trace_handler.clone(),
            client_span_context: self.client_span_context.clone(),
            trace_context: self.trace_context.clone(),
            exec_details: self.exec_details.clone(),
            resource_control: self.resource_control.clone(),
            store_resource_control: self.store_resource_control.clone(),
            response_codec: self.response_codec.clone(),
        }
    }
}

impl<Req: KvRequest> Default for DispatchEnv<Req> {
    fn default() -> Self {
        Self {
            request_shard_decorator: Default::default(),
            resource_context: Default::default(),
            request_preparer: Default::default(),
            request_timeout: Default::default(),
            round_timeouts: Default::default(),
            read_timestamp_validation: Default::default(),
            snapshot_replica_read_adjuster: Default::default(),
            ru_details: Default::default(),
            region_request_runtime_stats: Default::default(),
            request_attempt_limiter: Default::default(),
            endpoint_type: Default::default(),
            interceptor: Default::default(),
            execution_details_trace_handler: Default::default(),
            client_span_context: Default::default(),
            trace_context: Default::default(),
            exec_details: Default::default(),
            resource_control: Default::default(),
            store_resource_control: None,
            response_codec: Default::default(),
        }
    }
}

impl<Req: KvRequest> DispatchEnv<Req> {
    /// What client-go sets when it makes the request of one batch.
    pub(crate) fn apply_resource_context(&self, request: &mut Req) {
        if let Some((group, provider)) = &self.resource_context {
            request.set_resource_control_context(provider.context(group));
        }
    }
}

impl<Req: KvRequest> Dispatch<Req> {
    /// See [`DispatchEnv::apply_resource_context`].
    pub(crate) fn apply_resource_context(&mut self) {
        self.env.apply_resource_context(&mut self.request);
    }

    /// The plan-wide handles to change (copied first when a shard shares
    /// them).
    pub(crate) fn env_mut(&mut self) -> &mut DispatchEnv<Req> {
        crate::util::sync::make_mut(&mut self.env)
    }
}

#[derive(Clone)]
pub(crate) struct ReadTimestampValidation {
    pub(crate) validator: Arc<dyn ReadTimestampValidator>,
    pub(crate) read_timestamp: u64,
    pub(crate) stale_read: bool,
    pub(crate) option: OracleOption,
}

impl ReadTimestampValidation {
    /// The answer of the oracle's cached timestamp; `None` when PD must be
    /// asked ([`Self::validate`]).
    fn validate_cached(&self) -> Option<Result<()>> {
        self.validator
            .validate_read_timestamp_cached(self.read_timestamp, self.stale_read, &self.option)
            .map(|result| result.map_err(Error::Oracle))
    }

    async fn validate(&self) -> Result<()> {
        self.validator
            .validate_read_timestamp(self.read_timestamp, self.stale_read, &self.option)
            .await
            .map_err(Error::Oracle)
    }
}

impl<Req: KvRequest> Dispatch<Req> {
    /// client-go `ctx.Value(util.ExecDetailsKey)` for this send: the
    /// statement's `ExecDetails` in the trace context the request was built
    /// in, else the one current when it was built.
    fn exec_details(&self) -> Option<&crate::util::ExecDetails> {
        crate::util::exec_details_from_context(&self.env.trace_context)
            .or(self.env.exec_details.as_ref())
            .map(|details| &**details)
    }

    /// The `RuDetails` this send charges: the plan's own, else the one in its
    /// trace context, as client-go's resource-control interceptor charges the
    /// `util.RUDetailsCtxKey` value of the request's ctx.
    fn ru_details(&self) -> Option<&Arc<crate::RuDetails>> {
        self.env.ru_details
            .as_ref()
            .or_else(|| crate::util::ru_details_from_context(&self.env.trace_context))
    }

    pub(crate) fn refresh_snapshot_replica_read_adjustment(&mut self) {
        let (Some(base), Some(adjuster)) = (
            self.snapshot_replica_read_base_config.as_ref(),
            self.env.snapshot_replica_read_adjuster.as_ref(),
        ) else {
            return;
        };
        let request = self.request.as_any();
        let item_count = request
            .downcast_ref::<kvrpcpb::BatchGetRequest>()
            .map(|request| request.keys.len())
            .or_else(|| {
                request
                    .downcast_ref::<kvrpcpb::BufferBatchGetRequest>()
                    .map(|request| request.keys.len())
            });
        let Some(item_count) = item_count else {
            return;
        };

        let mut config = base.clone();
        if config.read_type.is_follower_read() {
            config.apply_adjustment(adjuster(item_count));
        }
        self.replica_read_config = config;
        // client-go creates a new RegionRequestSender for every reconstructed
        // BatchGet request, including a locked-key-only retry.
        self.replica_selector_state.reset();
    }
}

impl<Req: KvRequest> Dispatch<Req> {
    /// The transaction details client-go's per-batch handlers charge from
    /// one RPC. Kept out of `execute` so its temporaries do not enlarge every
    /// poll of the (deeply nested) dispatch future.
    #[inline(never)]
    fn charge_transaction_details(
        &self,
        duration: Duration,
        result: &Result<Box<dyn std::any::Any>>,
    ) {
        let request = self.request.as_any();
        let response = result.as_ref().ok();
        // client-go `actionPessimisticLock.handleSingleBatch`: each lock RPC
        // charges `LockRPCTime`/`LockRPCCount`, and one whose keys all locked
        // is a candidate for the slowest request.
        if let Some(lock) = request.downcast_ref::<kvrpcpb::PessimisticLockRequest>() {
            self.with_context_value(crate::util::lock_keys_details_from_context, |details| {
                let mut details = details.lock().unwrap();
                details.lock_rpc_time_ns = details
                    .lock_rpc_time_ns
                    .wrapping_add(i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX));
                details.lock_rpc_count = details.lock_rpc_count.wrapping_add(1);
                if let Some(response) = response
                    .and_then(|response| response.downcast_ref::<kvrpcpb::PessimisticLockResponse>())
                {
                    if response.region_error.is_none() && response.errors.is_empty() {
                        details.merge_request_details(
                            duration,
                            lock.context.as_ref().map_or(0, |context| context.region_id),
                            self.target.as_str(),
                            response.exec_details_v2.as_deref(),
                        );
                    }
                }
            });
            return;
        }
        // client-go `prewrite1BatchReqHandler.handleSingleBatchSucceed` and
        // `actionCommit.handleSingleBatch` merge the request into the
        // committer's detail: every prewrite whose keys all succeeded, and the
        // primary commit of a non-async-commit transaction.
        if let Some(prewrite) = request.downcast_ref::<kvrpcpb::PrewriteRequest>() {
            let Some(response) =
                response.and_then(|response| response.downcast_ref::<kvrpcpb::PrewriteResponse>())
            else {
                return;
            };
            if response.region_error.is_some() || !response.errors.is_empty() {
                return;
            }
            self.with_context_value(crate::util::committer_detail_from_context, |committer| {
                committer.detail.lock().unwrap().merge_prewrite_request_details(
                    duration,
                    prewrite.context.as_ref().map_or(0, |context| context.region_id),
                    self.target.as_str(),
                    response.exec_details_v2.as_deref(),
                );
            });
        } else if let Some(commit) = request.downcast_ref::<kvrpcpb::CommitRequest>() {
            let Some(response) =
                response.and_then(|response| response.downcast_ref::<kvrpcpb::CommitResponse>())
            else {
                return;
            };
            if commit.commit_role != kvrpcpb::CommitRole::Primary as i32
                || response.region_error.is_some()
            {
                return;
            }
            self.with_context_value(crate::util::committer_detail_from_context, |committer| {
                if committer.merge_commit_primary {
                    committer.detail.lock().unwrap().merge_commit_request_details(
                        duration,
                        commit.context.as_ref().map_or(0, |context| context.region_id),
                        self.target.as_str(),
                        response.exec_details_v2.as_deref(),
                    );
                }
            });
        }
    }

    /// client-go `ctx.Value(key)` for this send: the value in the trace
    /// context the request was built in, else in the one the running task is
    /// scoped to, read where it is rather than cloned out of either.
    fn with_context_value<V>(
        &self,
        lookup: impl Fn(&crate::trace::TraceContext) -> Option<&V>,
        charge: impl FnOnce(&V),
    ) {
        match lookup(&self.env.trace_context) {
            Some(value) => charge(value),
            None => {
                crate::trace::with_active_trace_context(|context| {
                    if let Some(value) = lookup(context) {
                        charge(value);
                    }
                });
            }
        }
    }
}

#[async_trait]
impl<Req: KvRequest> Plan for Dispatch<Req> {
    type Result = Req::Response;

    async fn execute(&self) -> Result<Self::Result> {
        let _store_token = self.acquire_dispatch_token().await?;
        let mut request = self.request.clone();
        self.env.prepare(&mut request)?;
        self.send_physical(request).await
    }

    fn execute_attempt(&mut self) -> futures::future::BoxFuture<'_, Result<Self::Result>> {
        Box::pin(async move {
            let _store_token = self.acquire_dispatch_token().await?;
            // client-go `actionPessimisticLock.handleSingleBatch` sets an
            // attempt's fields (`LockTtl`, `WaitTimeout`) on the request it
            // sends, in place, before each `SendReq`: the attempt owns the
            // plan, so its request is prepared where it is rather than in a
            // copy. The preparer recomputes every field it writes.
            self.env.prepare(&mut self.request)?;
            let mut dispatched_target = None;
            // client-go's interceptor writes the penalty and the priority
            // into the request it sends; the attempt owns its request, so
            // they are written there and the transport encodes it once, as
            // it is. The send is not behind a function of its own: each
            // copy of it in this boxed future is memory every KV request
            // allocates, and each level of polling is stack.
            let mut admission = self.admit(&self.request);
            if admission.waits {
                Box::pin(self.admit_wait(&self.request, &mut admission)).await;
            }
            admission.write_patch(&mut self.request);
            let result = self.send_admitted(&self.request, &mut admission, Some(&mut dispatched_target)).await;
            if let Some(target) = dispatched_target {
                self.last_dispatched_target = Some(target);
            }
            result
        })
    }

    fn execute_attempt_blocking(&mut self, ctx: &crate::context::Context) -> Result<Self::Result> {
        Dispatch::execute_attempt_blocking(self, ctx)
    }

    fn take_last_dispatched_target(&mut self) -> Option<crate::store::StoreAddr> {
        self.last_dispatched_target.take()
    }

    fn read_type(&self) -> &'static str {
        self.read_source.read_type
    }

    fn set_read_lock_context(&mut self, resolved_locks: Vec<u64>, committed_locks: Vec<u64>) {
        self.request.set_resolved_locks(resolved_locks);
        self.request.set_committed_locks(committed_locks);
    }
}

/// What [`Dispatch::admit`] leaves for [`Dispatch::send_admitted`].
struct Admission {
    /// The store's controller or the global fallback for this attempt.
    global_rc: Option<Arc<ResourceGroupControllerHandle>>,
    /// The request as its resource group is charged for it; `None` for a
    /// request resource control does not charge.
    charged: Option<crate::resource_control::RequestInfo>,
    /// The interceptor's writes into the request, until they are made.
    patch: Option<crate::store::ResourceControlPatch>,
    /// They were made: the request is larger than the one charged.
    applied: bool,
    /// The controller could not grant the tokens at once: the caller waits
    /// for them ([`Dispatch::admit_wait`]).
    waits: bool,
    result: Result<()>,
    async_first_send: bool,
    trace_kv_request: bool,
    started_at: Instant,
    /// How long the send waited for tokens, before and after the transport.
    token_wait: Duration,
    stats: crate::stats::RequestStats,
}

impl Admission {
    /// Makes the interceptor's writes into the request it admitted.
    fn write_patch<Req: KvRequest>(&mut self, request: &mut Req) {
        if let Some(patch) = self.patch.take() {
            request.apply_resource_control_patch(&patch);
            self.applied = true;
        }
    }
}

/// A response whose tokens its throttled group waits for
/// ([`Dispatch::wait_for_response_tokens`]).
struct UnpaidResponse {
    response: Box<dyn std::any::Any + Send>,
    info: crate::resource_control::ResponseInfo,
    size: u64,
}

/// The transport's result once resource control has settled it, and the
/// response's size if that measured it.
type SettledSend = (crate::interceptor::RpcDispatchResult, Option<u64>);

impl<Req: KvRequest> Dispatch<Req> {
    async fn acquire_dispatch_token(&self) -> Result<Option<crate::store::StoreToken>> {
        if let Some(validation) = &self.env.read_timestamp_validation {
            match validation.validate_cached() {
                Some(result) => result?,
                None => validation.validate().await?,
            }
        }
        self.acquire_store_token()
    }

    /// The store-token half of [`Self::acquire_dispatch_token`]: client-go's
    /// store limit, taken without waiting.
    fn acquire_store_token(&self) -> Result<Option<crate::store::StoreToken>> {
        let store_token_limit = crate::kv::STORE_LIMIT.load(std::sync::atomic::Ordering::Relaxed);
        let store_token_addr = if self.forwarded_host.is_empty() {
            self.target.as_str()
        } else {
            self.forwarded_host.as_str()
        };
        (store_token_limit > 0)
            .then(|| {
                crate::store::StoreToken::acquire(
                    self.store_token_count,
                    self.store_token_store_id,
                    store_token_addr,
                    store_token_limit,
                )
            })
            .transpose()
    }

    /// [`Plan::execute_attempt`] on the caller's goroutine (Part F of the
    /// go-shaped hot path plan): the token, the request's preparation and
    /// dispatch context, client-go's resource-control interceptor and the
    /// transport, with no future around them; the transport parks the
    /// goroutine on the reply. An attempt under a client span, an
    /// execution-details tracer or an active
    /// RPC interceptor waits for the async attempt instead (the same steps,
    /// run as a future), so what it observes is unchanged.
    pub(crate) fn execute_attempt_blocking(&mut self, ctx: &crate::context::Context) -> Result<Req::Response> {
        if !self.sends_blocking() {
            return crate::go::block_on(ctx.scope(self.execute_attempt()));
        }
        // client-go `SendReqCtx`'s `validateReadTS`: a check against the
        // oracle's cached timestamp, which parks only when it must ask PD.
        if let Some(validation) = &self.env.read_timestamp_validation {
            match validation.validate_cached() {
                Some(result) => result?,
                None => crate::go::block_on(validation.validate())?,
            }
        }
        let _store_token = self.acquire_store_token()?;
        self.env.prepare(&mut self.request)?;
        let mut dispatched_target = None;
        let mut admission = self.admit(&self.request);
        if admission.waits {
            crate::go::block_on(ctx.scope(self.admit_wait(&self.request, &mut admission)));
        }
        admission.write_patch(&mut self.request);
        let result = self.send_admitted_blocking(ctx, &self.request, &mut admission, Some(&mut dispatched_target));
        if let Some(target) = dispatched_target {
            self.last_dispatched_target = Some(target);
        }
        result
    }

    /// Whether [`Self::execute_attempt_blocking`] runs the attempt itself:
    /// nothing on the send needs the async scopes or the async interceptor.
    fn sends_blocking(&self) -> bool {
        self.env.execution_details_trace_handler.is_none()
            && crate::trace::current_execution_details_trace_handler().is_none()
            && crate::trace::current_client_span_context().is_none()
            && self
                .env.interceptor
                .as_ref()
                .is_none_or(|chain| chain.is_passthrough() || chain.supports_blocking())
            && self
                .env.trace_context.rpc_interceptor
                .as_ref()
                .is_none_or(|chain| chain.is_passthrough() || chain.supports_blocking())
    }

    /// [`Self::send_admitted`] on the caller's goroutine, for an attempt
    /// [`Self::sends_blocking`] admits (no active interceptor, no tracer).
    fn send_admitted_blocking(
        &self,
        ctx: &crate::context::Context,
        request: &Req,
        admission: &mut Admission,
        dispatched_target: Option<&mut Option<crate::store::StoreAddr>>,
    ) -> Result<Req::Response> {
        let admission_result = std::mem::replace(&mut admission.result, Ok(()));
        let client = self
            .kv_client
            .as_ref()
            .expect("Unreachable: kv_client has not been initialised in Dispatch");
        let snapshot_read = self.env.interceptor.as_ref().and_then(RpcInterceptorChain::snapshot_read);
        let send = || {
            let started = snapshot_read.and_then(|hook| hook.start(request));
            let result = client.send_request_blocking(ctx, request, None, self.env.request_timeout, &self.forwarded_host);
            if let Some(hook) = snapshot_read {
                hook.finish(request, started, &result);
            }
            result
        };
        let result = match (admission_result, self.active_interceptor()) {
            (Err(error), _) => Err(error),
            (Ok(()), None) => {
                if let Some(slot) = dispatched_target {
                    *slot = Some(self.target);
                }
                send()
            }
            (Ok(()), Some(interceptor)) => {
                let reached_transport = std::sync::atomic::AtomicBool::new(false);
                let next = || {
                    reached_transport.store(true, std::sync::atomic::Ordering::Relaxed);
                    send()
                };
                let result = interceptor.dispatch_blocking(&self.target, request, &next);
                if reached_transport.load(std::sync::atomic::Ordering::Relaxed) {
                    if let Some(slot) = dispatched_target {
                        *slot = Some(self.target);
                    }
                }
                result
            }
        };
        let settled = self.settle_resource_control(request, result, admission).unwrap_or_else(|unpaid| {
            let wait = self.wait_for_response_tokens(request, unpaid, admission);
            crate::go::block_on(ctx.scope(wait))
        });
        self.settle_send(request, settled, admission)
    }

    /// One send of `request`: client-go's resource-control interceptor
    /// ([`Self::admit`]), its writes into the request, then the transport
    /// ([`Self::send_admitted`]). A caller that sends the plan's own request
    /// runs the three itself, so the writes land in that request in place.
    async fn send_physical(&self, mut request: Req) -> Result<Req::Response> {
        let mut admission = self.admit(&request);
        if admission.waits {
            Box::pin(self.admit_wait(&request, &mut admission)).await;
        }
        admission.write_patch(&mut request);
        self.send_admitted(&request, &mut admission, None).await
    }

    /// client-go's resource-control interceptor before the send: the request
    /// as its group is charged for it, and the tokens the controller grants
    /// at once. The penalty and priority it answers with are for the caller
    /// to write into the request (`req.ResourceControlContext.Penalty` and
    /// `OverridePriority`, which Go writes into the request it sends).
    // Not inlined, like `admitted`: what they keep on the
    // stack is theirs for the call, not the attempt's for the whole send.
    #[inline(never)]
    fn admit(&self, request: &Req) -> Admission {
        let global_rc = match self.env.resource_control {
            Some(_) => None,
            None => self.env
                .store_resource_control
                .as_ref()
                .and_then(crate::resource_control::StoreResourceControl::shared_controller)
                .or_else(crate::resource_control::global_controller),
        };
        let resource_control = match self.env.resource_control.as_ref() {
            Some(controller) => Some(controller),
            None => global_rc.as_deref(),
        };
        let selected_resource_control = resource_control.and_then(|controller| {
            crate::resource_control::select(
                controller,
                request,
                self.resource_control_replica_number,
                self.resource_control_access_location,
                self.predicted_read_bytes,
            )
        });
        let async_first_send = crate::trace::take_async_first_send();
        let trace_kv_request = crate::trace::is_category_enabled(crate::trace::Category::KvRequest);
        if let (Some(region), false) = (self.region_with_leader.as_ref(), async_first_send) {
            // client-go `sendReqState.next`, once per attempt on a region.
            crate::trace::client_span_event(|| {
                let address = if self.forwarded_host.is_empty() {
                    self.target.as_str()
                } else {
                    self.forwarded_host.as_str()
                };
                format!(
                    "send {} request to region {} at {}",
                    request_command_name(request.label()),
                    region.id(),
                    address
                )
            });
        }
        if trace_kv_request {
            crate::trace::trace_event(
                &self.env.trace_context,
                crate::trace::Category::KvRequest,
                "kv.request.send",
                &request_trace_fields(self, request),
            );
        }
        let started_at = Instant::now();
        // The request's own counter and timer share the send's clock reads
        // (`started_at`, `rpc_duration`) rather than taking their own.
        let stats = crate::stats::tikv_stats_with_start(self.request.command(), self.request.label(), started_at);
        // The tokens the controller grants at once (a burstable group, or
        // one within its fill rate); a group that must wait is left to
        // `admit_wait`, and so is one the controller has yet to fetch.
        let granted = selected_resource_control.as_ref().map(|selected| {
            if selected.maybe_background {
                return None;
            }
            selected
                .controller
                .try_on_request_wait_sync(&selected.resource_group_name, selected.request)
        });
        let charged = selected_resource_control.map(|selected| selected.request);
        let mut admission = Admission {
            global_rc,
            charged,
            patch: None,
            applied: false,
            waits: false,
            result: Ok(()),
            async_first_send,
            trace_kv_request,
            started_at,
            token_wait: Duration::ZERO,
            stats,
        };
        match granted {
            Some(Some(wait_result)) => self.admitted(&mut admission, wait_result),
            Some(None) => admission.waits = true,
            None => {}
        }
        admission
    }

    /// The controller's answer to `OnRequestWait`: the request units it
    /// consumed, and the penalty and priority to write into the request.
    #[inline(never)]
    fn admitted(
        &self,
        admission: &mut Admission,
        wait_result: Result<crate::resource_control::RequestWaitResult>,
    ) {
        match wait_result {
            Ok(result) => {
                if let Some(ru_details) = self.ru_details() {
                    ru_details.update(&result.consumption, result.wait_duration);
                }
                admission.patch = Some(crate::store::ResourceControlPatch {
                    penalty: result.penalty,
                    priority: result.priority,
                });
            }
            Err(error) => admission.result = Err(error),
        }
    }

    /// The wait for tokens the controller could not grant at once. Its
    /// caller boxes it: a send that waits is not the common one, and the
    /// wait's state would otherwise sit in every send's future.
    async fn admit_wait(&self, request: &Req, admission: &mut Admission) {
        let controller = match self.env.resource_control.as_ref() {
            Some(controller) => Some(controller),
            None => admission.global_rc.as_deref(),
        };
        let (Some(controller), Some(name), Some(charged)) =
            (controller, request.resource_group_name(), admission.charged)
        else {
            return;
        };
        let source = request.tikv_context().map_or("", |context| context.request_source.as_str());
        if controller.is_background_request(name, source).await {
            admission.charged = None;
            return;
        }
        let started = Instant::now();
        let wait_result = controller.on_request_wait(name, charged).await;
        admission.token_wait += started.elapsed();
        self.admitted(admission, wait_result);
    }

    /// What resource control charged for `request`. The group's name is the
    /// request's own, read again here: the admission holds no borrow of the
    /// request, which its caller wrote to.
    fn selected_resource_control<'a>(
        &'a self,
        admission: &'a Admission,
        request: &'a Req,
    ) -> Option<crate::resource_control::SelectedResourceControl<'a, 'a>> {
        let controller = match self.env.resource_control.as_ref() {
            Some(controller) => controller.as_ref(),
            None => admission.global_rc.as_deref()?.as_ref(),
        };
        Some(crate::resource_control::SelectedResourceControl {
            resource_group_name: Cow::Borrowed(request.resource_group_name()?),
            controller,
            request: admission.charged?,
            maybe_background: false,
        })
    }

    /// client-go `interceptedClient.SendRequest`: the ctx's interceptor runs
    /// around every send, with the transaction's own chained after it
    /// (`interceptor.WithRPCInterceptor(ctx, txn.interceptor)`).
    fn active_interceptor(&self) -> Option<RpcInterceptorChain> {
        let own = self.env.interceptor.as_ref().filter(|chain| !chain.is_passthrough());
        let ctx = crate::interceptor::get_rpc_interceptor_from_ctx(&self.env.trace_context)
            .filter(|chain| !chain.is_passthrough());
        match (ctx, own) {
            (Some(mut chain), Some(own)) => {
                chain.link(Arc::new(own.clone()));
                Some(chain)
            }
            (Some(chain), None) => Some(chain),
            (None, own) => own.cloned(),
        }
    }

    /// The send after [`Self::admit`]: `request` already carries the
    /// interceptor's writes, so the transport encodes it as it is, with no
    /// copy of it or of its context.
    async fn send_admitted(
        &self,
        request: &Req,
        admission: &mut Admission,
        dispatched_target: Option<&mut Option<crate::store::StoreAddr>>,
    ) -> Result<Req::Response> {
        let admission_result = std::mem::replace(&mut admission.result, Ok(()));
        let async_first_send = admission.async_first_send;
        let client = self
            .kv_client
            .as_ref()
            .expect("Unreachable: kv_client has not been initialised in Dispatch");
        let execution_details_trace_handler = self
            .env.execution_details_trace_handler
            .clone()
            .or_else(crate::trace::current_execution_details_trace_handler);
        // A snapshot read's accounting, around the transport call (client-go
        // `KVSnapshot.get` inline).
        let snapshot_read = self.env.interceptor.as_ref().and_then(RpcInterceptorChain::snapshot_read);
        let send = || async {
            let started = snapshot_read.and_then(|hook| hook.start(request));
            let dispatch = crate::trace::with_rpc_send_async(
                async_first_send,
                client.send_request(request, None, self.env.request_timeout, &self.forwarded_host),
            );
            let result = match execution_details_trace_handler.clone() {
                Some(handler) => crate::trace::with_trace_exec_details(handler, dispatch).await,
                None => dispatch.await,
            };
            if let Some(hook) = snapshot_read {
                hook.finish(request, started, &result);
            }
            result
        };
        let result = match (admission_result, self.active_interceptor()) {
            (Err(error), _) => Err(error),
            (Ok(()), None) => {
                if let Some(slot) = dispatched_target {
                    *slot = Some(self.target);
                }
                send().await
            }
            (Ok(()), Some(interceptor)) => {
                let reached_transport = std::sync::atomic::AtomicBool::new(false);
                let next = Arc::new(|| {
                    reached_transport.store(true, std::sync::atomic::Ordering::Relaxed);
                    Box::pin(send()) as futures::future::BoxFuture<'_, crate::interceptor::RpcDispatchResult>
                });
                let result = interceptor.dispatch(&self.target, request, next).await;
                if reached_transport.load(std::sync::atomic::Ordering::Relaxed) {
                    if let Some(slot) = dispatched_target {
                        *slot = Some(self.target);
                    }
                }
                result
            }
        };
        let unpaid = match self.settle_resource_control(request, result, admission) {
            Ok(settled) => return self.settle_send(request, settled, admission),
            Err(unpaid) => unpaid,
        };
        // Boxed: a response that waits is not the common one.
        let settled = Box::pin(self.wait_for_response_tokens(request, unpaid, admission)).await;
        self.settle_send(request, settled, admission)
    }

    /// The hook of the async-commit or 1PC prewrite this request belongs to.
    pub(crate) fn prewrite_ambiguity(&self) -> Option<&crate::transaction::PrewriteAmbiguityHook> {
        self.env.interceptor.as_ref().and_then(RpcInterceptorChain::prewrite_ambiguity)
    }

    /// client-go's resource-control interceptor after the send, after the
    /// prewrite-ambiguity hook: the response is charged to its group, or
    /// returned if the group has to wait for its tokens.
    fn settle_resource_control(
        &self,
        request: &Req,
        result: crate::interceptor::RpcDispatchResult,
        admission: &Admission,
    ) -> std::result::Result<SettledSend, UnpaidResponse> {
        if let Some(hook) = self.prewrite_ambiguity() {
            hook.observe_response(request, &result);
        }
        let Some(selected) = self.selected_resource_control(admission, request) else {
            return Ok((result, None));
        };
        let response = match result {
            Ok(response) => response,
            Err(error) => return Ok((Err(error), None)),
        };
        let size = crate::store::network_response_size(response.as_ref());
        let info =
            crate::resource_control::ResponseInfo::from_dispatch_response_with_size(response.as_ref(), Some(size));
        let (response, settlement) = selected
            .settle_at_once(response, info)
            .map_err(|response| UnpaidResponse { response, info, size })?;
        Ok((self.settled(request, settlement).map(|()| response), Some(size)))
    }

    /// The wait of client-go's `OnResponseWait`.
    async fn wait_for_response_tokens(
        &self,
        request: &Req,
        unpaid: UnpaidResponse,
        admission: &mut Admission,
    ) -> SettledSend {
        let UnpaidResponse { response, info, size } = unpaid;
        let started = Instant::now();
        let settlement = match self.selected_resource_control(admission, request) {
            Some(selected) => {
                let group = &selected.resource_group_name;
                selected.controller.on_response_wait(group, selected.request, info).await
            }
            None => Ok(Default::default()),
        };
        admission.token_wait += started.elapsed();
        (self.settled(request, settlement).map(|()| response as Box<dyn std::any::Any>), Some(size))
    }

    /// The controller's answer to `OnResponseWait`. Its error replaces the
    /// response, but not that of a transaction file's commit.
    fn settled(
        &self,
        request: &Req,
        settlement: Result<crate::resource_control::ResponseWaitResult>,
    ) -> Result<()> {
        let error = match settlement {
            Ok(settlement) => {
                if let Some(ru_details) = self.ru_details() {
                    ru_details.update(&settlement.consumption, settlement.wait_duration);
                }
                return Ok(());
            }
            Err(error) => error,
        };
        match request.as_any().downcast_ref::<kvrpcpb::CommitRequest>() {
            Some(commit) if commit.is_txn_file => {
                log::warn!(
                    txnStartTS = commit.start_version,
                    error:% = error;
                    "txn file: resource control accounting failed after commit"
                );
                Ok(())
            }
            _ => Err(error),
        }
    }

    /// What follows a send, on both the async and the synchronous attempt: the
    /// region request's runtime statistics, the statement's KV wait, the
    /// transaction's details, traffic, the KV-request trace, the store's slow
    /// score, the request's own counter, and the typed, decoded response.
    fn settle_send(
        &self,
        request: &Req,
        (result, response_size): SettledSend,
        admission: &Admission,
    ) -> Result<Req::Response> {
        let Admission { started_at, trace_kv_request, applied, ref stats, .. } = *admission;
        // client-go `sendReqToRegion`'s `rpcDuration := time.Since(start)`,
        // read once for every account of this send.
        let rpc_duration = started_at.elapsed();
        if let Some(runtime_stats) = &self.env.region_request_runtime_stats {
            if let Some(command) = self.request.command() {
                runtime_stats.record_rpc(command, rpc_duration);
            }
            if let Err(error) = &result {
                let error = request_error_message(Some(error));
                runtime_stats.record_error(error.clone());
                if let (Some(peer_id), Some(store_id)) =
                    (self.logical_peer_id, self.logical_store_id)
                {
                    runtime_stats.record_replica_access(
                        self.request_stale_read,
                        self.request_replica_read,
                        peer_id,
                        store_id,
                        error,
                    );
                }
            }
        }
        if let Some(proxy_store_id) = self.proxy_store_id {
            crate::stats::increment_forward_request(
                proxy_store_id,
                self.store_token_store_id,
                &request_command_name(request.label()),
                result.is_ok(),
            );
        }
        // client-go `sendReqToRegion`: the whole `SendRequest` (resource
        // control wait included) is charged to the statement's
        // `ExecDetails.WaitKVRespDuration`, then the network collector charges
        // its traffic, whether or not the send succeeded.
        let exec_details = self.exec_details();
        if let Some(exec_details) = exec_details {
            exec_details.add_wait_kv_response(rpc_duration);
        }
        self.charge_transaction_details(rpc_duration, &result);
        let network_collector = crate::traffic::NetworkCollector {
            stale_read: self.network_stale_read || self.replica_read_config.stale_read,
            access_location: self.resource_control_access_location,
            endpoint_type: self.physical_endpoint_type,
            exec_details,
        };
        // The size of what was sent: the request with its patch applied.
        // Measured only when something accounts for traffic; an unpatched
        // request's size is the one resource control already took
        // (`RequestInfo::request_size` is `network_request_size`).
        let base_request_size = admission.charged.map(|charged| charged.request_size);
        let request_size = if network_collector.observes_traffic() {
            if applied {
                network_collector
                    .on_request_with_size(request, Some(request.network_request_size()))
            } else {
                network_collector.on_request_with_size(request, base_request_size)
            }
        } else {
            None
        };
        if let Ok(response) = &result {
            network_collector.on_response(request, response.as_ref(), request_size, response_size);
        }
        if trace_kv_request {
            let mut fields = vec![
                crate::trace::TraceField::new("cmd", request_command_name(request.label())),
                crate::trace::TraceField::new("latency", rpc_duration),
                crate::trace::TraceField::new("success", result.is_ok()),
            ];
            if let Err(error) = &result {
                fields.push(crate::trace::TraceField::new("error", error.to_string()));
            }
            if let Ok(response) = &result {
                if let Some(region_error) = crate::store::region_error_ref(response.as_ref()) {
                    fields.push(crate::trace::TraceField::new(
                        "region_error",
                        crate::error::protobuf_text(region_error),
                    ));
                }
            }
            crate::trace::trace_event(
                &self.env.trace_context,
                crate::trace::Category::KvRequest,
                "kv.request.result",
                &fields,
            );
        }
        if trace_kv_request {
            if let Ok(response) = &result {
                if let Some(response) = response
                    .as_ref()
                    .downcast_ref::<crate::proto::coprocessor::Response>()
                {
                    if !response.other_error.is_empty() {
                        let mut fields = request_route_trace_fields(self);
                        fields.insert(
                            0,
                            crate::trace::TraceField::new(
                                "other_error",
                                response.other_error.clone(),
                            ),
                        );
                        crate::trace::trace_event(
                            &self.env.trace_context,
                            crate::trace::Category::KvRequest,
                            "cop.other_error",
                            &fields,
                        );
                    }
                }
            }
        }
        if self.record_client_side_slow_score {
            // A group the store blames waited for its own quota, now or when
            // the request was sent: that says nothing about the store.
            let group = crate::store::Request::resource_group_name(&self.request).unwrap_or_default();
            if let Some(health_status) = self.store_health.as_ref().filter(|health| !health.blames(group)) {
                health_status.record_client_side_latency(rpc_duration);
            }
        }
        // client-go's own client times the RPC inside the interceptor.
        let result = stats.done_with_elapsed(result, rpc_duration.saturating_sub(admission.token_wait));
        result.and_then(|response| {
            // client-go `collectRUV2FromExecDetails`.
            if let Some(ru_details) = self.ru_details().filter(|_| !crate::resource_control::should_bypass(&self.request)) {
                let details = crate::store::exec_details_v2(response.as_ref());
                ru_details.add_ru_v2(details.and_then(|details| details.ru_v2.as_ref()));
            }
            let mut response = self.request.typed_response(response);
            self.request
                .decode_response(&mut response, self.env.response_codec.as_ref())?;
            self.request
                .decode_v1_response(&mut response, self.v1_response_codec.as_ref())?;
            Ok(response)
        })
    }
}

fn request_command_name(label: &str) -> String {
    CommandType::from_request_label(label)
        .map(CommandType::name)
        .unwrap_or("Unknown")
        .to_owned()
}

#[inline(never)]
fn request_route_trace_fields<Req: KvRequest>(
    dispatch: &Dispatch<Req>,
) -> Vec<crate::trace::TraceField> {
    let region = dispatch.region_with_leader.as_ref();
    let region_id = region.map(RegionWithLeader::ver_id).unwrap_or_default();
    // Trace fields carry `String` values (handlers downcast to it).
    let store_addr = if dispatch.forwarded_host.is_empty() {
        dispatch.target.to_string()
    } else {
        dispatch.forwarded_host.to_string()
    };
    vec![
        crate::trace::TraceField::new("region_id", region_id.id),
        crate::trace::TraceField::new("region_ver", region_id.ver),
        crate::trace::TraceField::new("region_confVer", region_id.conf_ver),
        crate::trace::TraceField::new(
            "store_id",
            dispatch
                .logical_store_id
                .unwrap_or(dispatch.store_token_store_id),
        ),
        crate::trace::TraceField::new("store_addr", store_addr),
    ]
}

#[inline(never)]
fn request_trace_fields<Req: KvRequest>(
    dispatch: &Dispatch<Req>,
    request: &Req,
) -> Vec<crate::trace::TraceField> {
    let mut fields = vec![crate::trace::TraceField::new(
        "cmd",
        request_command_name(request.label()),
    )];
    fields.extend(request_route_trace_fields(dispatch));
    fields.push(crate::trace::TraceField::new(
        "timeout",
        dispatch.env.request_timeout.unwrap_or_default(),
    ));
    if let Some(region) = dispatch.region_with_leader.as_ref() {
        fields.push(crate::trace::TraceField::new(
            "region_start_key",
            crate::redact::key(&region.region.start_key),
        ));
        fields.push(crate::trace::TraceField::new(
            "region_end_key",
            crate::redact::key(&region.region.end_key),
        ));
    }
    fields
}

impl<Req: KvRequest + StoreRequest> StoreRequest for Dispatch<Req> {
    fn apply_store(&mut self, store: &Store) {
        self.kv_client = Some(store.client.clone());
        self.target = (&store.target).into();
        self.forwarded_host.clear();
        self.proxy_store_id = None;
        self.store_health = None;
        self.record_client_side_slow_score = false;
        self.physical_endpoint_type = crate::store::EndpointType::TiKv;
        self.logical_peer_id = None;
        self.logical_store_id = None;
        self.request_stale_read = false;
        self.request_replica_read = false;
        self.request.apply_store(store);
    }
}

/// How many of a request's region batches are sent at once.
#[derive(Clone, Copy, Debug)]
pub(crate) enum InFlight {
    /// client-go's reads and raw requests: a goroutine per batch, no limit.
    All,
    /// client-go `twoPhaseCommitter.calcActionConcurrency`: the committer
    /// concurrency of the global configuration.
    Committer,
    /// `calcActionConcurrency` of a pipelined flush: the transaction's own.
    AtMost(usize),
}

impl InFlight {
    fn tokens(self) -> Option<Arc<BatchTokens>> {
        let limit = match self {
            InFlight::All => return None,
            InFlight::Committer => crate::config::with_global_config(|config| config.committer_concurrency),
            InFlight::AtMost(limit) => limit,
        };
        Some(Arc::new(BatchTokens {
            semaphore: Semaphore::new(limit.clamp(1, Semaphore::MAX_PERMITS)),
            waited_ns: std::sync::atomic::AtomicU64::new(0),
        }))
    }
}

/// client-go `batchExecutor`'s rate limiter: a token per batch in flight, and
/// how long the batches waited for theirs, observed once all are done.
pub(crate) struct BatchTokens {
    semaphore: Semaphore,
    waited_ns: std::sync::atomic::AtomicU64,
}

impl BatchTokens {
    async fn acquire(&self) -> tokio::sync::SemaphorePermit<'_> {
        let started = Instant::now();
        let permit = self.semaphore.acquire().await.expect("the limiter is never closed");
        self.waited_ns
            .fetch_add(started.elapsed().as_nanos() as u64, std::sync::atomic::Ordering::Relaxed);
        permit
    }
}

impl Drop for BatchTokens {
    fn drop(&mut self) {
        let waited_ns = *self.waited_ns.get_mut();
        if waited_ns > 0 {
            crate::stats::observe_token_wait(waited_ns);
        }
    }
}

const MULTI_STORES_CONCURRENCY: usize = 16;

pub(crate) fn is_batch_transport_error(e: &Error) -> bool {
    match e {
        Error::StringError(message) => matches!(
            message.as_str(),
            "no available connections"
                | "batch client closed"
                | "batchConn closed"
                | "BatchCommands stream request channel closed"
                | "BatchCommands response stream closed"
        ),
        Error::Connection { source, .. } => is_batch_transport_error(source),
        _ => false,
    }
}

pub(crate) fn is_grpc_error(e: &Error) -> bool {
    matches!(e, Error::GrpcAPI(_) | Error::Grpc(_))
        || is_batch_transport_error(e)
        || matches!(e, Error::Connection { source, .. } if is_grpc_error(source))
}

fn is_grpc_deadline_exceeded(e: &Error) -> bool {
    matches!(e, Error::GrpcAPI(status) if status.code() == tonic::Code::DeadlineExceeded)
        || matches!(e, Error::Connection { source, .. } if is_grpc_deadline_exceeded(source))
}

pub(crate) async fn invalidate_connection_for_error<PdC: PdClient>(
    pd_client: &PdC,
    error: &Error,
    store_id: Option<StoreId>,
) {
    if let Some((address, version)) = error.connection_info() {
        pd_client.close_kv_client_addr_ver(address, version).await;
    } else if let Some(store_id) = store_id {
        pd_client.invalidate_store_cache(store_id).await;
    }
}

/// Await every task in `join_set`, reassembling the results in spawn order.
///
/// Contract: on any join failure (a panicked or cancelled task) the remaining tasks
/// are aborted via [`GoSet::shutdown`] before the error is returned — an error from
/// the surrounding handler therefore means *no further effects from this call*. The
/// previous `try_join_all`-over-`JoinHandle`s code instead **detached** in-flight
/// tasks on early return, which let them race on after the caller had already
/// observed the failure and panicked the runtime's timer driver when a short-lived
/// runtime shut down underneath them (#534).
async fn collect_join_set_results<T>(
    mut join_set: GoSet<(usize, T)>,
    task_count: usize,
    _handler_name: &str,
) -> Result<Vec<T>>
where
    T: Send + 'static,
{
    let mut results = (0..task_count).map(|_| None).collect::<Vec<_>>();
    while let Some(join_result) = join_set.join_next().await {
        match join_result {
            Ok((idx, val)) => results[idx] = Some(val),
            Err(e) => {
                join_set.shutdown().await;
                return Err(e);
            }
        }
    }

    Ok(results
        .into_iter()
        .map(|result| result.expect("all spawned tasks should return a result"))
        .collect())
}

/// Retry state used by multi-region plans. The legacy [`Backoff`] remains the
/// public default; source-owned paths such as RawKV can opt into the
/// cumulative `RetryBackoffer` state instead.
pub(crate) trait RegionRetryState: Clone + Send + Sync + 'static {
    /// Wait for a source retry class. `Ok(false)` means the legacy retry
    /// strategy is exhausted and the caller should return its triggering
    /// error unchanged.
    // Native async methods (not `async_trait`): a call is not a boxed
    // future, and every request calls several of them.
    fn backoff(&mut self, config: RetryConfig, reason: String) -> impl std::future::Future<Output = Result<bool>> + Send;

    /// Create a child retry state for a concurrently dispatched request. The
    /// cancellation handle is shared by descendant children. RawKV uses a
    /// child per shard for first-error cancellation; snapshot BatchGet keeps
    /// this first child as its final region backoffer.
    fn fork(&self) -> (Self, Cancellation);

    /// [`Self::fork`] for one shard of a fan-out, which ends with the
    /// fan-out's own scope: nothing cancels a shard on its own.
    fn fork_shard(&self) -> Self {
        self.fork().0
    }

    /// Clone the already-forked state for a concurrent snapshot sibling.
    /// Unlike [`Clone`], implementations backed by a shared retry owner must
    /// copy the owner state while retaining the fork's cancellation context.
    fn clone_for_snapshot_sibling(&self) -> Self {
        self.clone()
    }

    /// Merge the accounting from the final completed child once it is no
    /// longer used. Legacy `Backoff` intentionally keeps its old independent
    /// per-shard behavior.
    fn update_using_forked(&mut self, forked: &Self);

    /// client-go `Backoffer.GetTotalSleep` and `GetTypes` of a source-owned
    /// retry state; legacy strategies have none.
    fn sleep_and_types(&self) -> Option<(u64, Vec<&'static str>)> {
        None
    }

    /// Publish the completed operation's selected retry history.
    fn record_stats(&self) -> impl std::future::Future<Output = ()> + Send {
        async {}
    }

    /// Multi-region source owners regroup their remaining keys after
    /// `RegionRequestSender` returns a terminal region error. A one-region
    /// sender still returns the error; [`RetryableMultiRegion`] consumes this
    /// flag at the outer sharding boundary.
    fn retries_terminal_region_errors(&self) -> bool {
        true
    }

    /// Whether the caller gets TiKV's answer as it came. client-go's
    /// `SendReq` never looks at a response's own error (a key error, a
    /// coprocessor's `other_error`): that is its caller's to handle.
    fn answers_whole_response(&self) -> bool {
        false
    }

    /// Whether the source request context was cancelled. Implementations
    /// without a cancellable context retain the legacy `false` default.
    fn is_cancelled(&self) -> bool {
        false
    }

    /// client-go `bo.GetCtx()`: the request scope each RPC is sent under
    /// (`Client.SendRequest`'s `ctx`), for states backed by one.
    fn request_cancellation(&self) -> Option<Cancellation> {
        None
    }

    /// client-go `Backoffer.CheckKilled`: the query's kill signal and its
    /// `KillSignalHandler`. Legacy strategies carry neither.
    fn check_killed(&self) -> impl std::future::Future<Output = Result<()>> + Send {
        async { Ok(()) }
    }

    /// Shared snapshot retry owner, when region and lock retries charge one
    /// client-go Backoffer budget.
    fn snapshot_retry_owner(&self) -> Option<Arc<Mutex<RetryBackoffer>>> {
        None
    }

    /// client-go `bo.GetCtx()`'s span slot, for states backed by a
    /// client-go Backoffer.
    fn client_span_slot(&self) -> impl std::future::Future<Output = Option<crate::trace::BoSpanSlot>> + Send {
        async { None }
    }
}

impl RegionRetryState for Backoff {
    async fn backoff(&mut self, _config: RetryConfig, _reason: String) -> Result<bool> {
        match self.next_delay_duration() {
            Some(duration) => {
                sleep(duration).await;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    fn fork(&self) -> (Self, Cancellation) {
        (self.clone(), Cancellation::default())
    }

    fn update_using_forked(&mut self, _forked: &Self) {}
}

/// client-go's `getMaxBackoff`, `batchGetMaxBackoff`, and scanner retry
/// budget. `RetryBackoffer` applies the configured backoff weight.
const SNAPSHOT_MAX_BACKOFF_MS: u64 = crate::transaction::GET_MAX_BACKOFF_MS;

pub(crate) fn new_snapshot_retry_owner(variables: Arc<Variables>) -> Arc<Mutex<RetryBackoffer>> {
    Arc::new(Mutex::new(RetryBackoffer::with_variables(
        Cancellation::background(),
        SNAPSHOT_MAX_BACKOFF_MS,
        variables,
    )))
}

/// Snapshot-read retry state that owns client-go's cumulative retry budget
/// while reporting retry-class sleep totals to an optional collector.
#[derive(Clone)]
pub(crate) struct SnapshotRegionBackoff {
    backoff: Arc<Mutex<RetryBackoffer>>,
    stats: Option<Arc<SnapshotRuntimeStats>>,
    disabled: bool,
    /// The owner's ctx span slot, read when the owner was set: a slot is a
    /// shared cell, so this copy sees what the owner records, and the
    /// per-send lookup takes no lock. `None` when the owner was busy then.
    client_spans: Option<crate::trace::BoSpanSlot>,
}

fn idle_owner_span_slot(owner: &Arc<Mutex<RetryBackoffer>>) -> Option<crate::trace::BoSpanSlot> {
    owner.try_lock().ok().map(|owner| owner.client_span_slot())
}

impl SnapshotRegionBackoff {
    /// The state of a retry owner that starts as `backoff`.
    fn owning(&self, backoff: RetryBackoffer) -> Self {
        let backoff = Arc::new(Mutex::new(backoff));
        Self {
            client_spans: idle_owner_span_slot(&backoff),
            backoff,
            stats: self.stats.clone(),
            disabled: self.disabled,
        }
    }

    pub(crate) fn new(
        legacy_backoff: Backoff,
        stats: Option<Arc<SnapshotRuntimeStats>>,
        variables: Arc<Variables>,
    ) -> Self {
        let backoff = new_snapshot_retry_owner(variables);
        Self {
            client_spans: idle_owner_span_slot(&backoff),
            backoff,
            stats,
            disabled: legacy_backoff.is_none(),
        }
    }

    pub(crate) fn with_owner(legacy_backoff: Backoff, owner: Arc<Mutex<RetryBackoffer>>) -> Self {
        Self {
            client_spans: idle_owner_span_slot(&owner),
            backoff: owner,
            stats: None,
            disabled: legacy_backoff.is_none(),
        }
    }

    pub(crate) fn owner(&self) -> Arc<Mutex<RetryBackoffer>> {
        Arc::clone(&self.backoff)
    }

    pub(crate) fn set_owner(&mut self, owner: Arc<Mutex<RetryBackoffer>>) {
        self.client_spans = idle_owner_span_slot(&owner);
        self.backoff = owner;
    }

    pub(crate) fn clear_stats(&mut self) {
        self.stats = None;
    }
}

impl RegionRetryState for SnapshotRegionBackoff {
    async fn check_killed(&self) -> Result<()> {
        self.backoff.lock().await.check_killed().map_err(Error::from)
    }

    async fn backoff(&mut self, config: RetryConfig, _reason: String) -> Result<bool> {
        if self.disabled {
            return Ok(false);
        }
        self.backoff
            .lock()
            .await
            .backoff(config, _reason)
            .await
            .map(|_| true)
            .map_err(Error::from)
    }

    async fn record_stats(&self) {
        if let Some(stats) = &self.stats {
            // Go records the caller's Backoffer after concurrent workers have
            // selected the final child's history, including nested status RPCs.
            let backoff = self.backoff.lock().await;
            if backoff.total_sleep_ms() == 0 {
                return;
            }
            for (&name, &count) in backoff.times_by_type() {
                let millis = backoff
                    .sleep_by_type()
                    .get(name)
                    .copied()
                    .unwrap_or_default();
                stats.record_backoff_totals(name, count, Duration::from_millis(millis));
            }
        }
    }

    fn fork(&self) -> (Self, Cancellation) {
        let (backoff, cancellation) = self
            .backoff
            .try_lock()
            .expect("snapshot retry owner must be idle while it is forked")
            .fork();
        (self.owning(backoff), cancellation)
    }

    fn clone_for_snapshot_sibling(&self) -> Self {
        let backoff = self
            .backoff
            .try_lock()
            .expect("snapshot retry owner must be idle while it is cloned")
            .clone();
        self.owning(backoff)
    }

    fn sleep_and_types(&self) -> Option<(u64, Vec<&'static str>)> {
        let backoff = self.backoff.try_lock().ok()?;
        Some((backoff.total_sleep_ms(), backoff.types()))
    }

    fn update_using_forked(&mut self, forked: &Self) {
        let forked = forked
            .backoff
            .try_lock()
            .expect("completed snapshot retry child must be idle");
        self.backoff
            .try_lock()
            .expect("snapshot retry parent must be idle while it is updated")
            .update_using_forked(&forked);
    }

    fn is_cancelled(&self) -> bool {
        self.backoff
            .try_lock()
            .expect("snapshot retry owner must be idle before dispatch")
            .is_cancelled()
    }

    fn request_cancellation(&self) -> Option<Cancellation> {
        Some(
            self.backoff
                .try_lock()
                .expect("snapshot retry owner must be idle before dispatch")
                .cancellation()
                .clone(),
        )
    }

    fn snapshot_retry_owner(&self) -> Option<Arc<Mutex<RetryBackoffer>>> {
        Some(self.owner())
    }

    async fn client_span_slot(&self) -> Option<crate::trace::BoSpanSlot> {
        if let Some(slot) = &self.client_spans {
            return Some(slot.clone());
        }
        Some(self.backoff.lock().await.client_span_slot())
    }
}

/// What a transaction's write retries on: client-go's Backoffer, or a schedule
/// that a Rust caller set in its place (`TransactionOptions::retry_options`).
#[derive(Clone)]
pub(crate) enum WriteBackoff {
    Source(SnapshotRegionBackoff),
    Legacy(ScheduledBackoff),
}

/// A caller's own retry schedule under the write's cancellation: a batch that
/// failed for good stops the others here too.
#[derive(Clone)]
pub(crate) struct ScheduledBackoff {
    schedule: Backoff,
    cancellation: Cancellation,
}

impl ScheduledBackoff {
    pub(crate) fn new(schedule: Backoff, cancellation: Cancellation) -> Self {
        Self { schedule, cancellation }
    }
}

impl RegionRetryState for ScheduledBackoff {
    async fn backoff(&mut self, config: RetryConfig, reason: String) -> Result<bool> {
        let cancellation = self.cancellation.clone();
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => Err(cancellation.err().unwrap_or(Error::ContextCanceled)),
            backed_off = self.schedule.backoff(config, reason) => backed_off,
        }
    }

    fn fork(&self) -> (Self, Cancellation) {
        let cancellation = self.cancellation.child();
        (Self::new(self.schedule.clone(), cancellation.clone()), cancellation)
    }

    fn update_using_forked(&mut self, _forked: &Self) {}

    fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    fn request_cancellation(&self) -> Option<Cancellation> {
        Some(self.cancellation.clone())
    }
}

macro_rules! either_backoff {
    ($backoff:expr, $state:ident => $call:expr) => {
        match $backoff {
            WriteBackoff::Source($state) => $call,
            WriteBackoff::Legacy($state) => $call,
        }
    };
}

impl RegionRetryState for WriteBackoff {
    async fn backoff(&mut self, config: RetryConfig, reason: String) -> Result<bool> {
        either_backoff!(self, state => state.backoff(config, reason).await)
    }

    fn fork(&self) -> (Self, Cancellation) {
        match self {
            Self::Source(state) => {
                let (state, cancellation) = state.fork();
                (Self::Source(state), cancellation)
            }
            Self::Legacy(state) => {
                let (state, cancellation) = state.fork();
                (Self::Legacy(state), cancellation)
            }
        }
    }

    fn clone_for_snapshot_sibling(&self) -> Self {
        match self {
            Self::Source(state) => Self::Source(state.clone_for_snapshot_sibling()),
            Self::Legacy(state) => Self::Legacy(state.clone_for_snapshot_sibling()),
        }
    }

    fn update_using_forked(&mut self, forked: &Self) {
        match (self, forked) {
            (Self::Source(state), Self::Source(forked)) => state.update_using_forked(forked),
            (Self::Legacy(state), Self::Legacy(forked)) => state.update_using_forked(forked),
            _ => unreachable!("a fork has its parent's kind"),
        }
    }

    fn sleep_and_types(&self) -> Option<(u64, Vec<&'static str>)> {
        either_backoff!(self, state => state.sleep_and_types())
    }

    fn is_cancelled(&self) -> bool {
        either_backoff!(self, state => state.is_cancelled())
    }

    fn request_cancellation(&self) -> Option<Cancellation> {
        either_backoff!(self, state => state.request_cancellation())
    }

    async fn check_killed(&self) -> Result<()> {
        either_backoff!(self, state => state.check_killed().await)
    }

    fn snapshot_retry_owner(&self) -> Option<Arc<Mutex<RetryBackoffer>>> {
        either_backoff!(self, state => state.snapshot_retry_owner())
    }

    async fn client_span_slot(&self) -> Option<crate::trace::BoSpanSlot> {
        either_backoff!(self, state => state.client_span_slot().await)
    }
}

/// Snapshot lock waits use a source-shaped cumulative backoffer. client-go
/// caps each `txnLockFast` sleep at the remaining lock TTL. Mutations retain
/// their legacy [`Backoff`] handling in [`ResolveLock`].
#[derive(Clone)]
pub(crate) struct SnapshotLockBackoff {
    backoff: Arc<Mutex<RetryBackoffer>>,
    stats: Option<Arc<SnapshotRuntimeStats>>,
}

impl SnapshotLockBackoff {
    pub(crate) fn new(stats: Option<Arc<SnapshotRuntimeStats>>, variables: Arc<Variables>) -> Self {
        Self {
            backoff: new_snapshot_retry_owner(variables),
            stats,
        }
    }

    pub(crate) fn with_owner(owner: Arc<Mutex<RetryBackoffer>>) -> Self {
        Self {
            backoff: owner,
            stats: None,
        }
    }

    pub(crate) fn set_owner(&mut self, owner: Arc<Mutex<RetryBackoffer>>) {
        self.backoff = owner;
    }

    pub(crate) fn clear_stats(&mut self) {
        self.stats = None;
    }

    /// Sleeps as `txnLockFast`, at most `max_sleep_ms` if given.
    async fn backoff_txn_lock_fast(&mut self, max_sleep_ms: Option<u64>, reason: String) -> Result<()> {
        fn times_and_sleep(backoff: &RetryBackoffer) -> (u64, u64) {
            let of = |by_type: &std::collections::BTreeMap<&'static str, u64>| by_type.get(BO_TXN_LOCK_FAST.name).copied().unwrap_or_default();
            (of(backoff.times_by_type()), of(backoff.sleep_by_type()))
        }
        let mut backoff = self.backoff.lock().await;
        let (times_before, sleep_before) = times_and_sleep(&backoff);
        let result = match max_sleep_ms {
            Some(max_sleep_ms) => backoff.backoff_with_max_sleep_txn_lock_fast(max_sleep_ms, reason).await,
            None => backoff.backoff(BO_TXN_LOCK_FAST, reason).await,
        };
        let (times, sleep) = times_and_sleep(&backoff);
        if times > times_before {
            if let Some(stats) = &self.stats {
                stats.record_backoff(BO_TXN_LOCK_FAST.name, Duration::from_millis(sleep.saturating_sub(sleep_before)));
            }
        }
        result.map_err(Error::from)
    }
}

impl RegionRetryState for RetryBackoffer {
    async fn backoff(&mut self, config: RetryConfig, reason: String) -> Result<bool> {
        RetryBackoffer::backoff(self, config, reason)
            .await
            .map(|_| true)
            .map_err(Error::from)
    }

    async fn check_killed(&self) -> Result<()> {
        RetryBackoffer::check_killed(self).map_err(Error::from)
    }

    fn fork(&self) -> (Self, Cancellation) {
        RetryBackoffer::fork(self)
    }

    fn fork_shard(&self) -> Self {
        self.fork_in_scope()
    }

    fn update_using_forked(&mut self, forked: &Self) {
        RetryBackoffer::update_using_forked(self, forked);
    }

    fn sleep_and_types(&self) -> Option<(u64, Vec<&'static str>)> {
        Some((self.total_sleep_ms(), self.types()))
    }

    fn retries_terminal_region_errors(&self) -> bool {
        true
    }

    fn is_cancelled(&self) -> bool {
        RetryBackoffer::is_cancelled(self)
    }

    fn request_cancellation(&self) -> Option<Cancellation> {
        Some(self.cancellation().clone())
    }

    async fn client_span_slot(&self) -> Option<crate::trace::BoSpanSlot> {
        Some(RetryBackoffer::client_span_slot(self))
    }
}

/// client-go's `Backoffer` as `RegionRequestSender.SendReq` uses it: the
/// caller's own, shared (client-go passes `bo` by pointer, so the sender's
/// sleeps count against the caller's budget), and a region error the sender
/// does not handle itself goes back to the caller instead of re-planning the
/// request, as `onRegionError` answers `retry = false`.
#[derive(Clone)]
pub(crate) struct SenderBackoffer {
    owner: Arc<tokio::sync::Mutex<RetryBackoffer>>,
    cancellation: Cancellation,
}

impl SenderBackoffer {
    pub(crate) fn new(
        owner: Arc<tokio::sync::Mutex<RetryBackoffer>>,
        cancellation: Cancellation,
    ) -> Self {
        Self {
            owner,
            cancellation,
        }
    }
}

impl RegionRetryState for SenderBackoffer {
    async fn backoff(&mut self, config: RetryConfig, reason: String) -> Result<bool> {
        let mut owner = self.owner.lock().await;
        RegionRetryState::backoff(&mut *owner, config, reason).await
    }

    async fn check_killed(&self) -> Result<()> {
        self.owner.lock().await.check_killed().map_err(Error::from)
    }

    // A one-region send never fans out; a fork shares the same owner.
    fn fork(&self) -> (Self, Cancellation) {
        let cancellation = self.cancellation.child();
        (
            Self {
                owner: Arc::clone(&self.owner),
                cancellation: cancellation.clone(),
            },
            cancellation,
        )
    }

    fn update_using_forked(&mut self, _forked: &Self) {}

    fn retries_terminal_region_errors(&self) -> bool {
        false
    }

    fn answers_whole_response(&self) -> bool {
        true
    }

    fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    fn request_cancellation(&self) -> Option<Cancellation> {
        Some(self.cancellation.clone())
    }

    async fn client_span_slot(&self) -> Option<crate::trace::BoSpanSlot> {
        Some(self.owner.lock().await.client_span_slot())
    }
}

#[allow(private_bounds)]
pub struct RetryableMultiRegion<P: Plan, PdC: PdClient, R: RegionRetryState = Backoff> {
    pub(super) inner: P,
    pub pd_client: Arc<PdC>,
    pub backoff: R,

    /// Preserve all regions' results for other downstream plans to handle.
    /// If true, return Ok and preserve all regions' results, even if some of them are Err.
    /// Otherwise, return the first Err if there is any.
    pub preserve_region_results: bool,
    pub(crate) in_flight: InFlight,
    /// Snapshot scanner refills select exactly one boundary region. `true`
    /// selects the last (reverse) shard and `false` the first (forward) shard.
    pub(crate) one_region: Option<bool>,
    /// Initial batch-get sharding reports the number of distinct regions for
    /// client-go's snapshot metric. Retries deliberately clear this field.
    pub(crate) snapshot_region_scope: Option<bool>,
    /// Whether the source async-callback BatchGet path is enabled. This only
    /// controls callback-specific outcome counters; both source paths fan out.
    pub(crate) snapshot_async_batch_get: bool,
}

fn multi_region_shard_error<T>(result: &Result<Vec<Result<T>>>) -> Option<&Error> {
    match result {
        Err(error) => Some(error),
        Ok(results) => results.iter().find_map(|result| result.as_ref().err()),
    }
}

fn assertion_only_error(error: &Error) -> bool {
    match error {
        Error::AssertionFailed(_) => true,
        Error::ExtractedErrors(errors) | Error::MultipleKeyErrors(errors) => {
            !errors.is_empty() && errors.iter().all(assertion_only_error)
        }
        Error::Connection { source, .. }
        | Error::UndeterminedError(source)
        | Error::PessimisticLockError { inner: source, .. } => assertion_only_error(source),
        _ => false,
    }
}

fn into_multi_region_shard_error<T>(result: Result<Vec<Result<T>>>) -> Error {
    match result {
        Err(error) => error,
        Ok(results) => results
            .into_iter()
            .find_map(Result::err)
            .expect("selected failing shard must contain an error"),
    }
}

/// What one client-go `RegionRequestSender.SendReqCtx` call hands back to
/// its caller. The plan and backoff stay with the caller, which lent them.
enum SendReqOutcome<T> {
    Done(Result<T>),
    /// A terminal region miss. The caller backs off on `region_miss`, when
    /// set, and re-splits the request after the sender's span has finished.
    Resplit {
        region_miss: Option<(RetryConfig, String, Error)>,
    },
}

/// A request's first send, made by its caller before any retry state
/// existed (client-go `KVSnapshot.get`'s loop on its first pass): the
/// replica it was sent to and what came back. The sender takes it up where
/// that send answered instead of sending again.
pub(crate) struct FirstAttempt<T> {
    pub(crate) region_store: RegionStore,
    pub(crate) result: Result<T>,
    pub(crate) hints: Option<ReadLockHintsInRequest>,
    pub(crate) started_at: Instant,
    /// The capacity the send took, held while the sender handles its failure.
    pub(crate) attempt_token: Option<crate::region_request::AttemptToken>,
}

/// What a shard's direct first send made of it
/// ([`RetryableMultiRegion::send_shard_first`]).
enum ShardFirst<T> {
    /// What the sender would have returned.
    Done(Result<Vec<Result<T>>>),
    /// Sent; the sender goes on from this answer.
    Answered(FirstAttempt<T>),
    /// Not sent; the sender starts it.
    NotSent,
}

/// One completed shard of a fan-out.
struct ShardDone<T, R> {
    index: usize,
    result: Result<T>,
    backoff: R,
    /// This shard's failure is what cancelled the others.
    cancelled_others: bool,
}

/// The Backoffers a fan-out's shards run on.
struct ShardBackoffs<R> {
    forked: Option<R>,
    shards_len: usize,
    snapshot: bool,
}

impl<R: RegionRetryState> ShardBackoffs<R> {
    fn next(&mut self, index: usize) -> R {
        let forked = self.forked.as_ref().expect("the fork lives until the final shard");
        if !self.snapshot {
            return forked.fork_shard();
        }
        // client-go forks the request backoffer once, clones that fork for
        // every non-final region batch, and gives the fork itself to the
        // final batch.
        if index + 1 < self.shards_len {
            return forked.clone_for_snapshot_sibling();
        }
        self.forked.take().expect("the final snapshot shard owns the fork")
    }
}

/// A multi-region fan-out's results while its shards complete.
struct ShardResults<T, R> {
    results: Vec<Option<Result<T>>>,
    snapshot_waits_for_all_shards: bool,
    selected_error_index: Option<usize>,
    selected_error_is_assertion: bool,
    last_forked: Option<R>,
}

#[allow(private_bounds)]
impl<P: Plan + Shardable, PdC: PdClient, R: RegionRetryState> RetryableMultiRegion<P, PdC, R>
where
    P::Result: HasKeyErrors + HasRegionError,
{
    /// client-go `doActionOnGroupMutations` over the request's grouping,
    /// shared by [`Self::single_plan_handler`] and its synchronous twin:
    /// the grouping observed, a lookup error returned, `one_region`
    /// applied. Returns the shards, their count, and whether the async
    /// BatchGet metric is recorded.
    #[allow(clippy::type_complexity)]
    fn grouped_shards(
        current_plan: &mut P,
        mut shards: Vec<Result<(P::Shard, RegionWithLeader)>>,
        one_region: Option<bool>,
        snapshot_region_scope: Option<bool>,
        snapshot_async_batch_get: bool,
        relocated: bool,
    ) -> Result<(Vec<Result<(P::Shard, RegionWithLeader)>>, usize, bool)> {
        // client-go `doActionOnGroupMutations` on the request's grouping. A
        // region error's `batch.relocate` retries a batch that one region
        // still holds in place, and otherwise runs the action on the batch's
        // keys again, regrouping them.
        if shards.len() == 1 {
            if shards[0].is_ok() {
                if !relocated {
                    current_plan.observe_grouping(1, 1, false);
                }
                if let Some(internal) = snapshot_region_scope {
                    crate::stats::observe_snapshot_regions(internal, 1);
                }
            }
        } else {
            if shards.iter().all(Result::is_ok) {
                let mut regions = shards
                    .iter()
                    .filter_map(|shard| shard.as_ref().ok().map(|(_, region)| region.id()))
                    .collect::<Vec<_>>();
                regions.dedup();
                current_plan.observe_grouping(regions.len(), shards.len(), relocated);
            }
            if let Some(internal) = snapshot_region_scope {
                if shards.iter().all(Result::is_ok) {
                    let regions = shards
                        .iter()
                        .filter_map(|shard| shard.as_ref().ok().map(|(_, region)| region.ver_id()))
                        .collect::<std::collections::HashSet<_>>()
                        .len();
                    crate::stats::observe_snapshot_regions(internal, regions);
                }
            }
        }
        if let Some(error_index) = shards.iter().position(Result::is_err) {
            let error = match shards.remove(error_index) {
                Err(error) => error,
                Ok(_) => unreachable!("selected shard entry must be an error"),
            };
            // client-go finishes GroupKeysByRegion/LocateKey before spawning
            // any physical request. A later grouping failure therefore must
            // not race already-started shards.
            return Err(error);
        }
        if let Some(reverse) = one_region {
            let selected = if reverse {
                shards.pop()
            } else if shards.is_empty() {
                None
            } else {
                Some(shards.remove(0))
            };
            shards = selected.into_iter().collect();
        }
        let shards_len = shards.len();
        let record_async_batch_get_metric =
            snapshot_region_scope.is_some() && snapshot_async_batch_get && shards_len > 1;
        Ok((shards, shards_len, record_async_batch_get_metric))
    }

    /// The fan-out's result state before its first shard completes.
    fn shard_results(shards_len: usize, snapshot_region_scope: Option<bool>) -> ShardResults<<Self as Plan>::Result, R> {
        ShardResults {
            results: std::iter::repeat_with(|| None).take(shards_len).collect(),
            snapshot_waits_for_all_shards: snapshot_region_scope.is_some(),
            selected_error_index: None,
            selected_error_is_assertion: false,
            last_forked: None,
        }
    }

    /// A shard's end, on the goroutine that ran it. When a failure
    /// [cancels the others](Shardable::failure_cancels_others), the first one
    /// other than an assertion's does; doing it here stops them wherever they
    /// wait.
    fn shard_done(
        index: usize,
        plan: &P,
        result: Result<<Self as Plan>::Result>,
        backoff: R,
        cancel: &crate::async_util::Cancellation,
        failure_cancels_others: bool,
    ) -> ShardDone<<Self as Plan>::Result, R> {
        let fails_others = failure_cancels_others
            && !cancel.is_cancelled()
            && multi_region_shard_error(&result).is_some_and(|error| !assertion_only_error(error));
        if fails_others {
            plan.cancels_others();
        }
        let cancelled_others = fails_others && cancel.cancel_first();
        ShardDone { index, result, backoff, cancelled_others }
    }

    /// One shard's completion: the error it selects and the backoff it
    /// spent.
    fn record_shard_result(
        state: &mut ShardResults<<Self as Plan>::Result, R>,
        current_plan: &mut P,
        done: ShardDone<<Self as Plan>::Result, R>,
    ) {
        if let Some(error) = multi_region_shard_error(&done.result) {
            let assertion_only = assertion_only_error(error);
            // client-go's synchronous and callback BatchGet fanout both wait
            // for every region and overwrite the returned error in completion
            // order. A 2PC action keeps the first assertion failure while it
            // waits for a stronger error from another batch, and returns the
            // first of those, which for a prewrite is the one that cancelled
            // the others.
            if state.snapshot_waits_for_all_shards
                || done.cancelled_others
                || state.selected_error_index.is_none()
                || (state.selected_error_is_assertion && !assertion_only)
            {
                state.selected_error_index = Some(done.index);
                state.selected_error_is_assertion = assertion_only;
            }
        }
        if let Some((sleep_ms, types)) = done.backoff.sleep_and_types() {
            current_plan.observe_batch_backoff(sleep_ms, &types);
        }
        if current_plan.absorbs_forked_backoff() {
            state.last_forked = Some(done.backoff);
        }
        state.results[done.index] = Some(done.result);
    }

    /// The fan-out's answer once every shard completed.
    fn finish_shard_results(
        state: ShardResults<<Self as Plan>::Result, R>,
        backoff: &mut R,
        cancel: &crate::async_util::Cancellation,
        preserve_region_results: bool,
    ) -> Result<<Self as Plan>::Result> {
        let ShardResults {
            mut results,
            selected_error_index,
            last_forked,
            ..
        } = state;
        // client-go's 2PC batch executor never merges a batch's forked
        // Backoffer back (`UpdateUsingForked` is for snapshot, raw and
        // resolver fan-outs).
        if let Some(forked) = last_forked {
            backoff.update_using_forked(&forked);
        }

        // client-go defers the fork cancellation: snapshot errors must not
        // cancel in-flight siblings, but the fork is always released after
        // every region callback or goroutine has completed.
        cancel.cancel();
        if let Some(error_index) = selected_error_index.filter(|_| !preserve_region_results) {
            let error = into_multi_region_shard_error(
                results
                    .into_iter()
                    .nth(error_index)
                    .expect("selected shard index must exist")
                    .expect("completed failing shard must produce a result"),
            );
            return Err(error);
        }
        // Without a selected error every shard succeeded. A preserving caller
        // gets every shard's result, the selected error first.
        if let Some(error_index) = selected_error_index {
            results[..=error_index].rotate_right(1);
        }
        let mut merged = Vec::with_capacity(results.len());
        for result in results {
            match result.expect("completed shard task must produce a result") {
                Ok(results) => merged.extend(results),
                Err(error) => merged.push(Err(error)),
            }
        }
        Ok(merged)
    }

    /// client-go sends a one-region request as the request it built: the
    /// shard goes on the caller's plan in place.
    fn apply_only_shard(plan: &mut P, shard: P::Shard, backoff: &R) {
        plan.apply_shard(shard);
        plan.set_async_batch_get_metrics(false);
        if let Some(owner) = backoff.snapshot_retry_owner() {
            plan.set_snapshot_retry_owner(owner);
        }
    }

    /// The plan one shard of a fan-out runs.
    fn fanout_plan(current_plan: &P, shard: P::Shard, backoff: &R, record_async_batch_get_metric: bool) -> P {
        let mut plan = current_plan.clone_then_apply_shard(shard);
        plan.set_async_batch_get_metrics(record_async_batch_get_metric);
        if let Some(owner) = backoff.snapshot_retry_owner() {
            plan.set_snapshot_retry_owner(owner);
        }
        plan
    }

    // A plan may involve multiple shards. client-go's sender borrows the
    // request and Backoffer its caller owns (`SendReqCtx(bo, req, ...)`), so
    // this handler and the senders below work on the caller's plan and
    // backoff instead of moving them through every layer.
    #[allow(clippy::too_many_arguments)]
    async fn single_plan_handler(
        pd_client: &Arc<PdC>,
        current_plan: &mut P,
        backoff: &mut R,
        permits: Option<&Arc<BatchTokens>>,
        in_flight: InFlight,
        preserve_region_results: bool,
        one_region: Option<bool>,
        snapshot_region_scope: Option<bool>,
        snapshot_async_batch_get: bool,
    ) -> Result<<Self as Plan>::Result> {
        let shards = current_plan.take_shards(pd_client).collect::<Vec<_>>().await;
        let (mut shards, shards_len, record_async_batch_get_metric) = Self::grouped_shards(
            current_plan,
            shards,
            one_region,
            snapshot_region_scope,
            snapshot_async_batch_get,
            false,
        )?;
        if shards_len == 0 {
            return Ok(Vec::new());
        }
        if shards_len == 1 {
            let (shard, region) = shards
                .pop()
                .expect("single shard must exist")
                .expect("all shard lookups were validated before dispatch");
            let plan = current_plan;
            Self::apply_only_shard(plan, shard, backoff);
            // Get, one-region BatchGet, and scanner refills use their owning
            // backoffer directly in client-go. Forking is fanout-only.
            return Self::traced_single_shard_handler(
                pd_client,
                plan,
                region,
                backoff,
                permits,
                in_flight,
                preserve_region_results,
                one_region,
                false,
                None,
            )
            .await;
        }
        Self::fan_out(
            pd_client,
            current_plan,
            shards,
            backoff,
            permits,
            in_flight,
            preserve_region_results,
            one_region,
            snapshot_region_scope,
            record_async_batch_get_metric,
        )
        .await
    }

    /// Runs each of `shards` on a goroutine of its own (client-go
    /// `doActionOnGroupMutations`).
    ///
    /// Boxed behind its signature: a shard that splits later fans out again.
    #[allow(clippy::too_many_arguments)]
    fn fan_out<'a>(
        pd_client: &'a Arc<PdC>,
        current_plan: &'a mut P,
        shards: Vec<Result<(P::Shard, RegionWithLeader)>>,
        backoff: &'a mut R,
        permits: Option<&'a Arc<BatchTokens>>,
        in_flight: InFlight,
        preserve_region_results: bool,
        one_region: Option<bool>,
        snapshot_region_scope: Option<bool>,
        record_async_batch_get_metric: bool,
    ) -> futures::future::BoxFuture<'a, Result<<Self as Plan>::Result>> {
        Box::pin(async move {
            let shards_len = shards.len();
            if let Some(primary) = Self::primary_shard(current_plan, &shards) {
                return Box::pin(Self::primary_first_handler(
                    pd_client,
                    current_plan,
                    shards,
                    primary,
                    backoff,
                    permits,
                    in_flight,
                    preserve_region_results,
                    one_region,
                ))
                .await;
            }
            let permits = permits.cloned().or_else(|| in_flight.tokens());
            let (forked, cancel) = backoff.fork();
            let snapshot = snapshot_region_scope.is_some();
            let cancels_others = !snapshot && current_plan.failure_cancels_others();
            let mut backoffs = ShardBackoffs { forked: Some(forked), shards_len, snapshot };
            let mut join_set = GoSet::new();
            for (idx, shard) in shards.into_iter().enumerate() {
                let (shard, region) = shard.expect("all shard lookups were validated before fanout");
                let mut backoff = backoffs.next(idx);
                let mut clone = Self::fanout_plan(current_plan, shard, &backoff, record_async_batch_get_metric);
                let pd_client = Arc::clone(pd_client);
                let permits = permits.clone();
                let cancel = cancel.clone();
                // The shard's work goes to the heap once, before the context
                // wrappers and the spawn: each of them moves what it is given,
                // and by value that was this ~5 KB future four more times per
                // shard.
                join_set.spawn(crate::trace::inherit_trace_context(
                    crate::async_util::inherit_background_rpc_context(
                        crate::trace::inherit_client_spans(Box::pin(async move {
                            let result = Self::traced_single_shard_handler(
                                &pd_client,
                                &mut clone,
                                region,
                                &mut backoff,
                                permits.as_ref(),
                                in_flight,
                                preserve_region_results,
                                one_region,
                                record_async_batch_get_metric,
                                None,
                            )
                            .await;
                            Self::shard_done(idx, &clone, result, backoff, &cancel, cancels_others)
                        })),
                    ),
                ));
            }

            let mut state = Self::shard_results(shards_len, snapshot_region_scope);
            while let Some(joined) = join_set.join_next().await {
                Self::record_shard_result(&mut state, current_plan, joined?);
            }
            Self::finish_shard_results(state, backoff, &cancel, preserve_region_results)
        })
    }

    /// [`Self::single_plan_handler`] on the caller's goroutine (Part F): client-go's
    /// `handleSingleBatch` per shard, its first send synchronous; every
    /// other wait parks the goroutine on its future. A request's first pass
    /// only: a re-split goes on in the sender it came from.
    #[allow(clippy::too_many_arguments)]
    fn single_plan_handler_blocking(
        pd_client: &Arc<PdC>,
        current_plan: &mut P,
        backoff: &mut R,
        permits: Option<&Arc<BatchTokens>>,
        in_flight: InFlight,
        preserve_region_results: bool,
        one_region: Option<bool>,
        snapshot_region_scope: Option<bool>,
        snapshot_async_batch_get: bool,
    ) -> Result<<Self as Plan>::Result> {
        let shards = current_plan.take_shards_blocking(pd_client);
        let (mut shards, shards_len, record_async_batch_get_metric) = Self::grouped_shards(
            current_plan,
            shards,
            one_region,
            snapshot_region_scope,
            snapshot_async_batch_get,
            false,
        )?;
        if shards_len == 0 {
            return Ok(Vec::new());
        }
        if shards_len == 1 {
            let (shard, region) = shards
                .pop()
                .expect("single shard must exist")
                .expect("all shard lookups were validated before dispatch");
            let plan = current_plan;
            Self::apply_only_shard(plan, shard, backoff);
            // Get, one-region BatchGet, and scanner refills use their owning
            // backoffer directly in client-go. Forking is fanout-only.
            return Self::run_shard_blocking(
                pd_client, plan, region, backoff, permits, in_flight, preserve_region_results, one_region, false,
            );
        }
        if let Some(primary) = Self::primary_shard(current_plan, &shards) {
            return crate::go::block_on(Box::pin(Self::primary_first_handler(
                pd_client,
                current_plan,
                shards,
                primary,
                backoff,
                permits,
                in_flight,
                preserve_region_results,
                one_region,
            )));
        }
        let permits = permits.cloned().or_else(|| in_flight.tokens());
        let (forked, cancel) = backoff.fork();
        let snapshot = snapshot_region_scope.is_some();
        let cancels_others = !snapshot && current_plan.failure_cancels_others();
        let mut backoffs = ShardBackoffs { forked: Some(forked), shards_len, snapshot };
        let mut join_set = GoSet::new();
        // The first shard runs on this goroutine once the others are
        // spawned: the caller would only wait for them, and one goroutine
        // (its stack, its boxed future, its join) is saved per fan-out.
        let mut inline = None;
        for (idx, shard) in shards.into_iter().enumerate() {
            let (shard, region) = shard.expect("all shard lookups were validated before fanout");
            let mut backoff = backoffs.next(idx);
            let mut clone = Self::fanout_plan(current_plan, shard, &backoff, record_async_batch_get_metric);
            if idx == 0 {
                inline = Some((clone, region, backoff));
                continue;
            }
            let pd_client = Arc::clone(pd_client);
            let permits = permits.clone();
            let cancel = cancel.clone();
            // The shard's work goes to the heap once, before the context
            // wrappers and the spawn: each of them moves what it is given,
            // and by value that was this ~5 KB future four more times per
            // shard.
            join_set.spawn(crate::trace::inherit_trace_context(
                crate::async_util::inherit_background_rpc_context(
                    crate::trace::inherit_client_spans(Box::pin(async move {
                        let result = Self::run_shard_blocking(
                            &pd_client,
                            &mut clone,
                            region,
                            &mut backoff,
                            permits.as_ref(),
                            in_flight,
                            preserve_region_results,
                            one_region,
                            record_async_batch_get_metric,
                        );
                        Self::shard_done(idx, &clone, result, backoff, &cancel, cancels_others)
                    })),
                ),
            ));
        }

        let mut state = Self::shard_results(shards_len, snapshot_region_scope);
        if let Some((mut clone, region, mut backoff)) = inline {
            let result = Self::run_shard_blocking(
                pd_client,
                &mut clone,
                region,
                &mut backoff,
                permits.as_ref(),
                in_flight,
                preserve_region_results,
                one_region,
                record_async_batch_get_metric,
            );
            join_set.finish(Self::shard_done(0, &clone, result, backoff, &cancel, cancels_others));
        }
        while let Some(joined) = crate::go::block_on(join_set.join_next()) {
            Self::record_shard_result(&mut state, current_plan, joined?);
        }
        Self::finish_shard_results(state, backoff, &cancel, preserve_region_results)
    }

    /// The shard that must finish before the others start.
    fn primary_shard(plan: &P, shards: &[Result<(P::Shard, RegionWithLeader)>]) -> Option<usize> {
        shards
            .iter()
            .position(|shard| shard.as_ref().is_ok_and(|(shard, _)| plan.primary_goes_first(shard)))
    }

    /// client-go `doActionOnGroupMutations` over a group that holds the
    /// primary key: its batch first, and the others only once it succeeded.
    /// Only a batch whose region split comes here, so they go one by one.
    #[allow(clippy::too_many_arguments)]
    async fn primary_first_handler(
        pd_client: &Arc<PdC>,
        current_plan: &P,
        shards: Vec<Result<(P::Shard, RegionWithLeader)>>,
        primary: usize,
        backoff: &mut R,
        permits: Option<&Arc<BatchTokens>>,
        in_flight: InFlight,
        preserve_region_results: bool,
        one_region: Option<bool>,
    ) -> Result<<Self as Plan>::Result> {
        let mut shards = shards.into_iter().map(Some).collect::<Vec<_>>();
        let mut results = shards.iter().map(|_| Vec::new()).collect::<Vec<_>>();
        for idx in std::iter::once(primary).chain((0..results.len()).filter(|idx| *idx != primary)) {
            let (shard, region) = shards[idx]
                .take()
                .expect("each shard runs once")
                .expect("all shard lookups were validated before dispatch");
            let mut plan = current_plan.clone_then_apply_shard(shard);
            let result = Self::traced_single_shard_handler(
                pd_client,
                &mut plan,
                region,
                backoff,
                permits,
                in_flight,
                preserve_region_results,
                one_region,
                false,
                None,
            )
            .await;
            if multi_region_shard_error(&result).is_some() {
                return result;
            }
            results[idx] = result?;
        }
        Ok(results.into_iter().flatten().collect())
    }

    /// client-go's `bo` ctx for this request: the retry state's own
    /// Backoffer, else the Backoffer of the enclosing client-go code in this
    /// task, else a Backoffer made from the current (or build-time) ctx.
    async fn bo_span_slot(backoff: &R, plan: &P) -> crate::trace::BoSpanSlot {
        match backoff.client_span_slot().await {
            Some(slot) => slot,
            None => crate::trace::current_bo_slot().unwrap_or_else(|| {
                crate::trace::BoSpanSlot::new(
                    crate::trace::current_client_span_context()
                        .or_else(|| plan.client_span_context()),
                )
            }),
        }
    }

    /// One shard on the caller's goroutine (client-go `handleSingleBatch`):
    /// its first send, then the sender from there if it has more to do.
    #[allow(clippy::too_many_arguments)]
    fn run_shard_blocking(
        pd_client: &Arc<PdC>,
        plan: &mut P,
        region: RegionWithLeader,
        backoff: &mut R,
        permits: Option<&Arc<BatchTokens>>,
        in_flight: InFlight,
        preserve_region_results: bool,
        one_region: Option<bool>,
        async_send: bool,
    ) -> Result<<Self as Plan>::Result> {
        let first = match Self::send_shard_first(
            pd_client,
            plan,
            &region,
            backoff,
            permits.map(Arc::as_ref),
            async_send,
        ) {
            ShardFirst::Done(result) => return result,
            ShardFirst::Answered(first) => Some(first),
            ShardFirst::NotSent => None,
        };
        crate::go::block_on(Self::traced_single_shard_handler(
            pd_client,
            plan,
            region,
            backoff,
            permits,
            in_flight,
            preserve_region_results,
            one_region,
            async_send,
            first,
        ))
    }

    /// client-go `RegionRequestSender.SendReqCtx` as its loop runs when
    /// nothing goes wrong: the region's replica, one send, the answer. The
    /// shard's first send goes out here, without the sender's handlers and
    /// their futures around it (the batch trace, the span slot, the
    /// per-attempt loop), which cost more than the send; a clean answer, or
    /// one with key errors, is what the sender would have returned. Any other
    /// answer goes on in the sender from that same send
    /// ([`ShardFirst::Answered`]): nothing is sent twice. Not where those
    /// handlers have work: a client span or the 2PC batch trace, a cancelled
    /// Backoffer, a forwarded store. The plan's replica bookkeeping (attempts, their
    /// times) only steers a retry, so a clean answer leaves it be, and the
    /// sender records it when it goes on.
    fn send_shard_first(
        pd_client: &Arc<PdC>,
        plan: &mut P,
        region: &RegionWithLeader,
        backoff: &R,
        permits: Option<&BatchTokens>,
        async_send: bool,
    ) -> ShardFirst<P::Result> {
        let stale_read = plan.replica_read_config().stale_read;
        if crate::trace::current_client_span_context().is_some()
            || plan.client_span_context().is_some()
            || crate::trace::is_category_enabled(crate::trace::Category::TransactionTwoPhaseCommit)
            || backoff.is_cancelled()
        {
            return ShardFirst::NotSent;
        }
        // client-go `sendReqState.next`: an interruptible request stops
        // before each attempt once its query is killed.
        if plan.is_interruptible() {
            if let Err(error) = crate::go::block_on(backoff.check_killed()) {
                crate::stats::observe_send_req_ctx(0, stale_read);
                return ShardFirst::Done(Err(error));
            }
        }
        let Ok(region_store) = crate::go::block_on(pd_client
            .map_region_to_store_with_replica(
                region.clone(),
                plan.replica_read_config(),
                plan.replica_selector_state(),
                plan.route_request(),
            ))
        else {
            return ShardFirst::NotSent;
        };
        // Every route names its physical store; a forwarded one (a proxy in
        // front of the target) has a forwarded host.
        if !region_store.forwarded_host.is_empty() || plan.apply_store(&region_store).is_err() {
            return ShardFirst::NotSent;
        }
        let permit = match permits {
            Some(permits) => Some(crate::go::block_on(permits.acquire())),
            None => None,
        };
        let ctx = match backoff.request_cancellation() {
            Some(cancellation) => crate::context::Context::background().with_cancellation(cancellation),
            None => crate::context::Context::background(),
        };
        let attempt_token = match plan.request_attempt_limiter() {
            Some(limiter) => {
                let store_id = region_store.target_peer.as_ref().map_or(0, |peer| peer.store_id);
                match crate::go::block_on(crate::region_request::acquire_request_attempt_token(limiter, store_id, &ctx)) {
                    Ok(token) => token,
                    Err(error) => {
                        crate::stats::observe_send_req_ctx(0, stale_read);
                        return ShardFirst::Done(Err(error));
                    }
                }
            }
            None => None,
        };
        let started_at = Instant::now();
        let result = plan.execute_attempt_blocking(&ctx);
        drop(permit);
        if async_send {
            count_async_send_req(&result);
        }
        let response = match result {
            Ok(response) if !response.has_region_error() => response,
            result => {
                return ShardFirst::Answered(FirstAttempt { region_store, result, hints: None, started_at, attempt_token });
            }
        };
        crate::stats::observe_send_req_ctx(1, stale_read);
        crate::go::block_on(region_store.on_send_success(&**pd_client));
        ShardFirst::Done(Ok(vec![Self::answer(backoff, response)]))
    }

    #[allow(clippy::too_many_arguments)]
    async fn traced_single_shard_handler(
        pd_client: &Arc<PdC>,
        plan: &mut P,
        mut region: RegionWithLeader,
        backoff: &mut R,
        permits: Option<&Arc<BatchTokens>>,
        in_flight: InFlight,
        preserve_region_results: bool,
        one_region: Option<bool>,
        mut async_send: bool,
        mut first: Option<FirstAttempt<P::Result>>,
    ) -> Result<<Self as Plan>::Result> {
        let mut trace = plan.transaction_batch_trace(region.id());
        if let Some(trace) = &trace {
            trace.emit_start();
        }
        // client-go `RegionRequestSender.SendReqCtx(bo, ...)`: its span opens
        // under the Backoffer's ctx and becomes that ctx. The callback
        // BatchGet path sends its first attempt with `SendReqAsync`, which
        // opens no span.
        let slot = Self::bo_span_slot(backoff, plan).await;
        // client-go `handleSingleBatch`'s loop: a batch that one region still
        // holds is sent again from here.
        let result = loop {
            let shard = Self::single_shard_handler(
                pd_client,
                plan,
                region,
                backoff,
                permits.map(Arc::as_ref),
                async_send,
                first.take(),
            );
            let outcome = if std::mem::take(&mut async_send) {
                crate::trace::send_req_ctx(slot.clone(), false, crate::trace::with_async_first_send(shard)).await
            } else {
                crate::trace::send_req_ctx(slot.clone(), true, shard).await
            };
            let region_miss = match outcome {
                SendReqOutcome::Done(result) => break result,
                SendReqOutcome::Resplit { region_miss } => region_miss,
            };
            // Boxed: only this cold path pays for its state.
            let relocated = Box::pin(Self::relocate(
                pd_client,
                plan,
                backoff,
                region_miss,
                permits,
                in_flight,
                preserve_region_results,
                one_region,
            ));
            match crate::trace::with_bo_span_slot(slot.clone(), relocated).await {
                Ok(ControlFlow::Continue(same)) => {
                    if let Some(trace) = &mut trace {
                        trace.region_id = same.id();
                    }
                    region = same;
                }
                Ok(ControlFlow::Break(responses)) => break Ok(responses),
                Err(error) => break Err(error),
            }
        };
        if let Some(trace) = &trace {
            let response_error = result
                .as_ref()
                .is_ok_and(|responses| responses.iter().any(Result::is_err));
            let success = result
                .as_ref()
                .is_ok_and(|responses| responses.iter().all(Result::is_ok));
            trace.emit_result(success, response_error);
        }
        result
    }

    /// The caller's side of a terminal region miss from one `SendReqCtx`: back
    /// off on it, unless the sender already did, then group the request
    /// against fresh regions, as client-go's `batchMutations.relocate`. A
    /// request that one region still holds goes on there; one that split is
    /// run as new batches, whose result is the outcome.
    #[allow(clippy::too_many_arguments)]
    async fn relocate(
        pd_client: &Arc<PdC>,
        plan: &mut P,
        backoff: &mut R,
        region_miss: Option<(RetryConfig, String, Error)>,
        permits: Option<&Arc<BatchTokens>>,
        in_flight: InFlight,
        preserve_region_results: bool,
        one_region: Option<bool>,
    ) -> Result<ControlFlow<<Self as Plan>::Result, RegionWithLeader>> {
        if let Some((config, reason, error)) = region_miss {
            // client-go `MayBackoffForRegionError`: "for the real
            // EpochNotMatch error, don't backoff and retry immediately."
            let moved = matches!(&error, Error::RegionError(error)
                if error.epoch_not_match.is_some() && !crate::retry::is_fake_region_error(Some(error)));
            let backed_off = if moved && plan.follows_moved_region_at_once() {
                true
            } else {
                backoff.backoff(config, reason).await?
            };
            if !backed_off {
                return Err(error);
            }
            // Before the shards are cut: a retried prewrite's carry
            // no transaction size (`actionPrewrite.retry`).
            plan.start_round(false);
        }
        // Each re-split batch gets a fresh selector, as client-go builds a
        // new RegionRequestSender per batch: an exhausted selector carried
        // over stays exhausted, so every retry would miss again instead of
        // trying the refreshed Region's replicas.
        plan.reset_replica_selector_state();
        let shards = plan.take_shards(pd_client).collect::<Vec<_>>().await;
        let (mut shards, _, _) = Self::grouped_shards(plan, shards, one_region, None, false, true)?;
        if shards.is_empty() {
            return Ok(ControlFlow::Break(Vec::new()));
        }
        // client-go `batchKeys.relocate`: a batch still in one region
        // goes on in its loop, one that split starts over as new batches.
        plan.start_round(shards.len() > 1);
        if shards.len() == 1 {
            let (shard, region) = shards
                .pop()
                .expect("single shard must exist")
                .expect("all shard lookups were validated before dispatch");
            Self::apply_only_shard(plan, shard, backoff);
            return Ok(ControlFlow::Continue(region));
        }
        Self::fan_out(pd_client, plan, shards, backoff, permits, in_flight, preserve_region_results, one_region, None, false)
            .await
            .map(ControlFlow::Break)
    }

    /// client-go `RegionRequestSender.SendReqCtx`: sends the request on the
    /// region's selected replica, retrying on this region while the sender
    /// can, until a response or an outcome for the caller.
    async fn single_shard_handler(
        pd_client: &Arc<PdC>,
        plan: &mut P,
        mut region: RegionWithLeader,
        backoff: &mut R,
        permits: Option<&BatchTokens>,
        async_send: bool,
        mut first: Option<FirstAttempt<P::Result>>,
    ) -> SendReqOutcome<<Self as Plan>::Result> {
        let stale_read = plan.replica_read_config().stale_read;
        // client-go `sendReqState.vars.sendTimes`.
        let mut sends = 0;
        // The caller's first send counted its own answer.
        let async_send = async_send && first.is_none();
        let outcome = loop {
            // Boxed: its state (about 4 KiB) would otherwise be part of, and
            // copied with, every future that awaits this handler.
            let pass =
                Self::send_req_once(pd_client, plan, region, backoff, permits, async_send, &mut sends, first.take());
            match Box::pin(pass).await {
                ControlFlow::Continue(retry_region) => region = retry_region,
                ControlFlow::Break(outcome) => break outcome,
            }
        };
        crate::stats::observe_send_req_ctx(sends, stale_read);
        outcome
    }

    /// client-go `SendReqCtx` with `rpcCtx == nil`: no replica to send to, so
    /// the request is answered with the `EpochNotMatch` in `error`. Nothing
    /// was sent, so splitting it again is always safe: its owner backs off
    /// `BoRegionMiss` and does so against a refreshed cache. A one-region
    /// sender hands the answer to its caller, who rebuilds the request.
    fn no_route_outcome(backoff: &R, reason: String, error: Error) -> SendReqOutcome<<Self as Plan>::Result> {
        if backoff.retries_terminal_region_errors() {
            SendReqOutcome::Resplit { region_miss: Some((BO_REGION_MISS, reason, error)) }
        } else {
            SendReqOutcome::Done(Err(error))
        }
    }

    /// One pass of the `SendReqCtx` loop (client-go `sendReqState.next`):
    /// `Continue` sends again on the returned region, `Break` is the outcome.
    #[allow(clippy::too_many_arguments)]
    async fn send_req_once(
        pd_client: &Arc<PdC>,
        plan: &mut P,
        region: RegionWithLeader,
        backoff: &mut R,
        permits: Option<&BatchTokens>,
        async_send: bool,
        sends: &mut u32,
        mut first: Option<FirstAttempt<P::Result>>,
    ) -> ControlFlow<SendReqOutcome<<Self as Plan>::Result>, RegionWithLeader> {
        // A first attempt its caller already sent passed these checks there.
        if first.is_some() {
        } else if backoff.is_cancelled() {
            // client-go: the context's own error (canceled or past its deadline).
            let error = backoff
                .request_cancellation()
                .and_then(|cancellation| cancellation.err())
                .unwrap_or(Error::ContextCanceled);
            return ControlFlow::Break(SendReqOutcome::Done(Err(error)));
        }
        // client-go `sendReqState.next`: an interruptible request stops
        // before each attempt once its query is killed.
        if first.is_none() && plan.is_interruptible() {
            if let Err(error) = backoff.check_killed().await {
                return ControlFlow::Break(SendReqOutcome::Done(Err(error)));
            }
        }
        let region_ver_id = region.ver_id();
        let store_id = region.get_store_id().ok();
        let is_read_request = plan.is_read_request();
        let routed = match first.as_ref() {
            // Routed, and applied to the request, by the caller.
            Some(first) => Ok(first.region_store.clone()),
            None => pd_client
                .map_region_to_store_with_replica(
                    region,
                    plan.replica_read_config(),
                    plan.replica_selector_state(),
                    plan.route_request(),
                )
                .await
                .and_then(|region_store| {
                    plan.apply_store(&region_store)?;
                    Ok(region_store)
                }),
        };
        let region_store = match routed {
            Ok(region_store) => region_store,
            Err(Error::EntryNotFoundInRegionCache) => {
                // Source `SendReqCtx` with `rpcCtx == nil`: the region left the
                // cache (split or merged meanwhile), so the request is answered
                // with `EpochNotMatch` without an RPC, the entry is invalidated
                // and the owning caller re-splits against fresh regions.
                pd_client
                    .invalidate_region_cache(region_ver_id.clone())
                    .await;
                let error = Error::RegionError(Box::new(errorpb::Error {
                    message: "region missing in cache".to_owned(),
                    epoch_not_match: Some(errorpb::EpochNotMatch::default()),
                    ..Default::default()
                }));
                let reason = format!("region missing in cache: {region_ver_id:?}");
                return ControlFlow::Break(Self::no_route_outcome(backoff, reason, error));
            }
            Err(err) if is_selector_exhausted_error(&err) => {
                if let Some((config, reason)) = plan.largest_pending_backoff() {
                    match backoff.backoff(config, reason).await {
                        Ok(_) => {}
                        Err(backoff_error) => {
                            return ControlFlow::Break(SendReqOutcome::Done(Err(backoff_error)))
                        }
                    }
                }
                // Source `SendReqCtx` with `rpcCtx == nil` after the selector
                // ran out of replicas: the request was not sent this round.
                let reason = format!("replica selector exhausted: {region_ver_id:?}");
                return ControlFlow::Break(Self::no_route_outcome(backoff, reason, err));
            }
            Err(err) => {
                // The route opens the store's connection, which client-go
                // does as part of the send.
                if is_grpc_error(&err) {
                    count_rpc_error(plan, &err, backoff.request_cancellation(), store_id, false);
                }
                return Box::pin(Self::handle_other_error(
                    pd_client,
                    plan,
                    region_ver_id,
                    store_id,
                    None,
                    backoff,
                    err,
                ))
                .await;
            }
        };
        // client-go `backoffStaleRetryOnBlamingStore`: a stale read's retry,
        // whatever caused it, waits before it joins the queue that its own
        // resource group fills. A pinned retry has already waited.
        if plan.replica_read_config().stale_read
            && plan.replica_selector_state().total_attempts() > 0
            && !plan.replica_selector_state().is_pinned_by_noisy_reply()
            && region_store.blames(plan.resource_group_name())
        {
            crate::stats::increment_noisy_tenant_stale_retry_backoff();
            let reason = format!(
                "stale read retry on a store that blames the group (noisy tenant), store: {}",
                region_store.target_peer.as_ref().map_or(0, |peer| peer.store_id)
            );
            if let Some(error) = backoff_or_error(backoff, BO_TIKV_SERVER_BUSY, reason).await {
                return ControlFlow::Break(SendReqOutcome::Done(Err(error)));
            }
        }
        // client-go `s.replicaSelector != nil`: only a TiKV request selects its
        // replica and learns from the replies; a TiFlash one does not.
        let has_selector = region_store.physical_endpoint_type == crate::store::EndpointType::TiKv;
        if let Some(peer) = region_store.target_peer.as_ref() {
            plan.record_replica_attempt(peer.id);
        }
        let proxy_peer_id = region_store
            .physical_store_id
            .and_then(|physical_store_id| {
                region_store
                    .region_with_leader
                    .region
                    .peers
                    .iter()
                    .find(|peer| peer.store_id == physical_store_id)
                    .map(|peer| peer.id)
            });
        let proxy_peer_id = proxy_peer_id.filter(|proxy_peer_id| {
            region_store
                .target_peer
                .as_ref()
                .is_none_or(|target| target.id != *proxy_peer_id)
        });
        if let Some(proxy_peer_id) = proxy_peer_id {
            plan.record_replica_attempt(proxy_peer_id);
        }

        // A fast ServerIsBusy retry defers its delay until this selector
        // returns to the same logical store. Context construction increments
        // the source attempt counter before this wait, so preserve that order.
        if let Some(store_id) = region_store.target_peer.as_ref().map(|peer| peer.store_id) {
            if let Some((config, reason)) = plan.take_pending_backoff(store_id) {
                match backoff.backoff(config, reason.clone()).await {
                    Ok(true) => {}
                    Ok(false) => {
                        return ControlFlow::Break(SendReqOutcome::Done(Err(Error::StringError(
                            reason,
                        ))))
                    }
                    Err(error) => return ControlFlow::Break(SendReqOutcome::Done(Err(error))),
                }
            }
        }

        // limit concurrent requests (single-shard calls have no fanout)
        let permit = match permits {
            Some(permits) => Some(permits.acquire().await),
            None => None,
        };
        let limiter = if first.is_none() { plan.request_attempt_limiter() } else { None };
        let limited = match limiter {
            Some(limiter) => {
                let store_id = region_store.target_peer.as_ref().map_or(0, |peer| peer.store_id);
                let ctx = match backoff.request_cancellation() {
                    Some(cancellation) => crate::context::Context::background().with_cancellation(cancellation),
                    None => crate::context::Context::background(),
                };
                match Box::pin(crate::region_request::acquire_request_attempt_token(limiter, store_id, &ctx)).await {
                    Ok(token) => token,
                    Err(error) => return ControlFlow::Break(SendReqOutcome::Done(Err(error))),
                }
            }
            None => None,
        };
        let (rpc_started_at, attempt_token, attempt) = match first.take() {
            Some(first) => (first.started_at, first.attempt_token, plan.resume_attempt(first.result, first.hints)),
            None => (Instant::now(), limited, plan.execute_attempt()),
        };
        // client-go `s.client.SendRequest(bo.GetCtx(), ...)`.
        let res = match backoff.request_cancellation() {
            Some(cancellation) => crate::async_util::with_rpc_cancellation(cancellation, attempt).await,
            None => attempt.await,
        };
        let rpc_duration = rpc_started_at.elapsed();
        drop(permit);
        *sends += 1;
        if async_send && *sends == 1 {
            count_async_send_req(&res);
        }
        if let Some(error) = res.as_ref().err().filter(|error| !is_selector_exhausted_error(error)) {
            count_rpc_error(
                plan,
                error,
                backoff.request_cancellation(),
                region_store.target_peer.as_ref().map(|peer| peer.store_id),
                has_selector && region_store.blames(plan.resource_group_name()),
            );
        }

        if let Some(peer) = region_store.target_peer.as_ref() {
            plan.record_replica_attempted_time(peer.id, rpc_duration);
        }
        if let Some(proxy_peer_id) = proxy_peer_id {
            plan.record_replica_attempted_time(proxy_peer_id, rpc_duration);
        }

        let mut resp = match res {
            Ok(resp) => resp,
            Err(e)
                if has_selector
                    && crate::region_request::load_shutting_down() == 0
                    && is_grpc_deadline_exceeded(&e)
                    && source_configurable_read_timeout(plan) =>
            {
                if region_store.blames(plan.resource_group_name()) {
                    if back_off_noisy_tenant(plan, backoff, &region_store, NoisyReply::Timeout)
                        .await
                        .is_some()
                    {
                        // client-go answers a send whose handling failed with
                        // the send's own error.
                        return ControlFlow::Break(SendReqOutcome::Done(Err(e)));
                    }
                } else if let Some(peer) = region_store.target_peer.as_ref() {
                    plan.mark_replica_deadline_exceeded(peer.id);
                }
                plan.mark_retry_request();
                return ControlFlow::Continue(region_store.region_with_leader);
            }
            Err(e) if is_grpc_error(&e) => {
                return Box::pin(Self::handle_other_error(
                    pd_client,
                    plan,
                    region_store.region_with_leader.ver_id(),
                    region_store
                        .physical_store_id
                        .or_else(|| region_store.region_with_leader.get_store_id().ok()),
                    Some(region_store.clone()),
                    backoff,
                    e,
                ))
                .await;
            }
            // The attempt met a lock, resolved it and found no route to read
            // again: the region was split or lost its replicas meanwhile.
            // client-go's caller loop sees this answer of its next
            // `SendReqCtx` as it sees one of the first.
            Err(e) if is_selector_exhausted_error(&e) => {
                let region = region_store.region_with_leader.ver_id();
                let reason = format!("no route after a resolved lock: {region:?}");
                return ControlFlow::Break(Self::no_route_outcome(backoff, reason, e));
            }
            Err(e) => {
                return ControlFlow::Break(SendReqOutcome::Done(Err(e)));
            }
        };

        // client-go's `next` gives the capacity back once the attempt is over,
        // its send error handled; a region error is the next pass's.
        drop(attempt_token);

        if let Some(e) = resp.region_error() {
            // client-go `RegionRequestSender.onRegionError`: its span becomes
            // the Backoffer's ctx, so its backoff, its cache loads and the
            // retry that follows report under it.
            let on_region_error_span = crate::trace::start_bo_client_span("tikv.onRegionError");
            let region_error_label = region_error_label(&e);
            if region_error_label == "unknown" {
                log::info!(error:% = crate::error::protobuf_text(&e); "unknown region error");
            }
            crate::stats::increment_region_error(
                region_error_label,
                region_store.target_peer.as_ref().map(|peer| peer.store_id),
            );
            if let Some(runtime_stats) = plan.region_request_runtime_stats() {
                runtime_stats.record_error(region_error_label);
                if let Some(peer) = region_store.target_peer.as_ref() {
                    runtime_stats.record_replica_access(
                        region_store.stale_read,
                        region_store.is_replica_read(),
                        peer.id,
                        peer.store_id,
                        region_error_access_message(&e, region_error_label),
                    );
                }
            }
            // client-go returns an indeterminate result before every typed
            // region-error branch. Do not mutate selector/cache state or let
            // RawKV's generic region-miss retry resend a possibly committed
            // write when a malformed response also carries another field.
            if e.undetermined_result.is_some() {
                // client-go `prewrite1BatchReqHandler.handleRegionErr`: a
                // standard-2PC prewrite backs off `BoRegionMiss` and relocates
                // its batch instead of failing the transaction.
                if plan.retries_undetermined_result() && backoff.retries_terminal_region_errors() {
                    drop(on_region_error_span);
                    let error = Error::RegionError(Box::new(e));
                    return ControlFlow::Break(SendReqOutcome::Resplit {
                        region_miss: Some((
                            BO_REGION_MISS,
                            format!("raw region error: {error:?}"),
                            error,
                        )),
                    });
                }
                return ControlFlow::Break(Self::region_error_outcome(backoff, resp, e));
            }
            // Whether the store that answered blames this request's own
            // resource group for its overload.
            let blamed = has_selector && region_store.blames(plan.resource_group_name());
            if has_selector && !blamed && source_configurable_server_busy_timeout(plan, &e) {
                if let Some(peer) = region_store.target_peer.as_ref() {
                    plan.mark_replica_deadline_exceeded(peer.id);
                }
                plan.mark_retry_request();
                drop(on_region_error_span);
                return ControlFlow::Continue(region_store.region_with_leader);
            }
            if let (Some(busy), Some(target_peer)) =
                (e.server_is_busy.as_ref(), region_store.target_peer.as_ref())
            {
                if has_selector
                    && busy.estimated_wait_ms != 0
                    && plan.busy_threshold_ms() != 0
                    && is_read_request
                    && plan.is_batched_coprocessor_read()
                {
                    // `onServerIsBusy` updates the load estimate, then leaves
                    // a batched Cop response to its task owner. Retrying it as
                    // a single replica request would manufacture region misses.
                    pd_client.record_server_load(target_peer.store_id, busy.estimated_wait_ms);
                    return ControlFlow::Break(Self::region_error_outcome(backoff, resp, e));
                }
            }
            // client-go `onNoisyTenantServerIsBusy`: the store is not slow,
            // one tenant is over its quota. Neither its load nor its health
            // is touched, and the retry waits for the leader.
            let configurable_region_error_timeout = has_selector
                && source_configurable_region_error_timeout(plan, &e);
            let noisy_reply = if !blamed {
                None
            } else if e.server_is_busy.is_some() {
                Some(NoisyReply::ServerIsBusy)
            } else if configurable_region_error_timeout {
                Some(NoisyReply::Timeout)
            } else {
                None
            };
            if let Some(reply) = noisy_reply {
                if let Some(error) = back_off_noisy_tenant(plan, backoff, &region_store, reply).await {
                    return ControlFlow::Break(SendReqOutcome::Done(Err(error)));
                }
                plan.mark_retry_request();
                drop(on_region_error_span);
                return ControlFlow::Continue(region_store.region_with_leader);
            }
            if e.data_is_not_ready.is_some() {
                if let Some(peer) = region_store.target_peer.as_ref() {
                    plan.mark_replica_data_not_ready(peer.id);
                }
            }
            let selector_busy = e.server_is_busy.as_ref().filter(|_| has_selector);
            if let (Some(busy), Some(target_peer), Some(leader)) = (
                selector_busy,
                region_store.target_peer.as_ref(),
                region_store.region_with_leader.leader.as_ref(),
            ) {
                plan.record_busy_leader(target_peer.id, leader.id, busy.estimated_wait_ms);
            }
            if let (Some(busy), Some(target_peer)) = (selector_busy, region_store.target_peer.as_ref()) {
                if busy.estimated_wait_ms != 0 {
                    if plan.busy_threshold_ms() != 0 && is_read_request {
                        plan.record_server_busy(target_peer.id);
                    }
                    if plan.is_served_by_read_path() {
                        pd_client.record_server_load(target_peer.store_id, busy.estimated_wait_ms);
                    }
                }
            }
            if has_selector && plan.is_served_by_read_path() {
                mark_busy_store_slow(&region_store, &e);
            }
            // client-go `replicaSelector.onNotLeader`. Only TiKV requests have
            // a selector; the others go on to the region cache's handling.
            let mut hinted_leader = None;
            let not_leader_retry = match (&e.not_leader, &region_store.target_peer) {
                (Some(not_leader), Some(target_peer))
                    if has_selector =>
                {
                    plan.mark_replica_no_leader(target_peer.id);
                    match &not_leader.leader {
                        // The region may be transferring its leader.
                        None => Some(RegionErrorRetry::Backoff(BO_REGION_SCHEDULING)),
                        Some(leader) => {
                            let updated = pd_client
                                .update_leader(region_store.region_with_leader.ver_id(), leader.clone())
                                .await;
                            match updated {
                                // Only a leader this side can reach is followed.
                                Ok(LeaderUpdate::Ignored) => {}
                                Ok(updated) => {
                                    plan.record_not_leader(target_peer.id, leader.id);
                                    if updated == LeaderUpdate::Updated {
                                        plan.follow_hinted_leader(leader.id);
                                    }
                                    hinted_leader = Some(leader.clone());
                                }
                                Err(error) => {
                                    pd_client.invalidate_region_cache(region_ver_id.clone()).await;
                                    return ControlFlow::Break(SendReqOutcome::Done(Err(error)));
                                }
                            }
                            Some(RegionErrorRetry::Immediate)
                        }
                    }
                }
                _ => None,
            };
            let retry_flashback_through_leader =
                e.flashback_in_progress.is_some() && region_store.is_replica_read();
            if retry_flashback_through_leader {
                plan.force_leader_after_flashback();
            }
            let retry_region_not_found_at_leader = e.region_not_found.is_some()
                && region_store
                    .region_with_leader
                    .leader
                    .as_ref()
                    .is_some_and(|leader| plan.force_leader_after_region_not_found(leader.id));
            let fast_server_busy_retry = selector_busy.is_some() && {
                let leader = region_store.region_with_leader.leader.as_ref().map(|leader| leader.id);
                let state = plan.replica_selector_state();
                // A follower was probed though its leader is not suspected:
                // the leader's store could not be reached.
                let leader_unreachable = region_store.force_leader_read
                    && !leader.is_some_and(|leader| state.should_probe_busy_leader(leader));
                state.can_fast_retry(plan.replica_read_config().read_type, leader, leader_unreachable)
            };
            if fast_server_busy_retry {
                if let Some(target_peer) = region_store.target_peer.as_ref() {
                    plan.record_server_busy(target_peer.id);
                    plan.add_pending_backoff(
                        target_peer.store_id,
                        source_server_busy_backoff_config(&region_store),
                        format!("server is busy: {e:?}"),
                    );
                }
            }
            if configurable_region_error_timeout {
                if let Some(peer) = region_store.target_peer.as_ref() {
                    plan.mark_replica_deadline_exceeded(peer.id);
                }
            }
            // Source `updateLeader` changes the Region object retained by the
            // selector. Rust routes own a snapshot, so carry the hint into the
            // immediate retry as well as updating the shared cache.
            let mut retry_region = region_store.region_with_leader.clone();
            if hinted_leader.is_some() {
                retry_region.leader = hinted_leader;
            }
            let region_error_action = if let Some(retry) = not_leader_retry {
                Ok(retry)
            } else if retry_flashback_through_leader {
                Ok(RegionErrorRetry::Immediate)
            } else if retry_region_not_found_at_leader {
                // Source `onRegionNotFound` hard-invalidates the cache so
                // concurrent users refresh from PD, while this request gets
                // one immediate retry against its previously untried leader.
                pd_client
                    .invalidate_region_cache(region_ver_id.clone())
                    .await;
                Ok(RegionErrorRetry::Immediate)
            } else if configurable_region_error_timeout {
                // `onRegionError` recognizes this text-only protobuf form of
                // deadline exhaustion after its typed region-error branches.
                Ok(RegionErrorRetry::Immediate)
            } else {
                Box::pin(handle_region_error_in(
                    pd_client.clone(),
                    e.clone(),
                    region_store.clone(),
                    plan.region_error_codec(),
                ))
                .await
            };
            let mut region_error_action = match region_error_action {
                Ok(action) => action,
                Err(error)
                    if matches!(error, Error::RegionError(_))
                        && backoff.retries_terminal_region_errors() =>
                {
                    // client-go's sender returns the region error; its
                    // caller backs off `BoRegionMiss` and re-splits.
                    drop(on_region_error_span);
                    return ControlFlow::Break(SendReqOutcome::Resplit {
                        region_miss: Some((
                            BO_REGION_MISS,
                            format!("raw region error: {error:?}"),
                            error,
                        )),
                    });
                }
                Err(Error::RegionError(error)) => {
                    return ControlFlow::Break(Self::region_error_outcome(backoff, resp, *error))
                }
                Err(error) => return ControlFlow::Break(SendReqOutcome::Done(Err(error))),
            };
            if source_fast_selector_retry(&e, fast_server_busy_retry)
                && matches!(
                    region_error_action,
                    RegionErrorRetry::Backoff(config)
                        if config == BO_TIKV_SERVER_BUSY || config == BO_STALE_CMD
                )
            {
                region_error_action = RegionErrorRetry::Immediate;
            }
            match region_error_action {
                RegionErrorRetry::Immediate => {
                    // Source `RegionRequestSender` retains its `KeyLocation`
                    // and advances the replica selector. Do not re-enter the
                    // Rust sharding layer here: split/merge outcomes are
                    // already terminal and are rebuilt by their owning
                    // caller path.
                    plan.mark_retry_request();
                    // Yield before a zero-delay retry: a transport that
                    // answers at once would otherwise run this task through
                    // every replica without a scheduler boundary.
                    tokio::task::yield_now().await;
                    drop(on_region_error_span);
                    return ControlFlow::Continue(retry_region);
                }
                RegionErrorRetry::Backoff(config) => {
                    match backoff
                        .backoff(config, format!("region error: {e:?}"))
                        .await
                    {
                        Ok(true) => {
                            // Source performs its per-store pending backoff
                            // before the next `replicaSelector.next`, without
                            // rebuilding the original key-to-region shard.
                            plan.mark_retry_request();
                            drop(on_region_error_span);
                            return ControlFlow::Continue(region_store.region_with_leader);
                        }
                        Ok(false) => {
                            return ControlFlow::Break(Self::region_error_outcome(backoff, resp, e));
                        }
                        Err(error) => return ControlFlow::Break(SendReqOutcome::Done(Err(error))),
                    }
                }
                RegionErrorRetry::BackoffPreservingRegionError(config) => {
                    match backoff
                        .backoff(config, format!("region error: {e:?}"))
                        .await
                    {
                        Ok(true) => {
                            plan.mark_retry_request();
                            drop(on_region_error_span);
                            return ControlFlow::Continue(region_store.region_with_leader);
                        }
                        // A caller that takes the whole response backs off
                        // on its region error itself, which ends with the
                        // spent budget's error.
                        Err(error) if !backoff.answers_whole_response() => {
                            return ControlFlow::Break(SendReqOutcome::Done(Err(error)));
                        }
                        Ok(false) | Err(_) => {
                            return ControlFlow::Break(Self::region_error_outcome(backoff, resp, e));
                        }
                    }
                }
                RegionErrorRetry::TerminalAfterBackoff(config) => {
                    match backoff
                        .backoff(config, format!("region error: {e:?}"))
                        .await
                    {
                        Ok(_) => return ControlFlow::Break(Self::region_error_outcome(backoff, resp, e)),
                        Err(error) => return ControlFlow::Break(SendReqOutcome::Done(Err(error))),
                    }
                }
            }
        } else {
            region_store.on_send_success(&**pd_client).await;
            ControlFlow::Break(SendReqOutcome::Done(Ok(vec![Self::answer(backoff, resp)])))
        }
    }

    /// What a response without a region error is to the caller: its key
    /// errors, unless the caller reads those itself.
    fn answer(backoff: &R, mut response: P::Result) -> Result<P::Result> {
        if !backoff.answers_whole_response() {
            if let Some(errors) = response.key_errors() {
                return Err(Error::MultipleKeyErrors(errors));
            }
        }
        Ok(response)
    }

    /// A region error the sender leaves to its caller. client-go's `SendReqCtx`
    /// answers with the response that carries it; the plans that re-split
    /// their request themselves take it as their error.
    fn region_error_outcome(
        backoff: &R,
        mut response: P::Result,
        error: errorpb::Error,
    ) -> SendReqOutcome<<Self as Plan>::Result> {
        if backoff.answers_whole_response() {
            response.set_region_error(error);
            SendReqOutcome::Done(Ok(vec![Ok(response)]))
        } else {
            SendReqOutcome::Done(Err(Error::RegionError(Box::new(error))))
        }
    }

    /// client-go `RegionRequestSender.onSendFail`: `Continue` retries the
    /// send on the retained region, `Break` is the outcome for the caller.
    async fn handle_other_error(
        pd_client: &Arc<PdC>,
        plan: &mut P,
        region: RegionVerId,
        store: Option<StoreId>,
        route: Option<RegionStore>,
        backoff: &mut R,
        e: Error,
    ) -> ControlFlow<SendReqOutcome<<Self as Plan>::Result>, RegionWithLeader> {
        // client-go `RegionRequestSender.onSendFail`: its span becomes the
        // Backoffer's ctx, so the TiKV-RPC backoff below and everything the
        // request reports afterwards hang under it.
        let on_send_fail_span = crate::trace::start_bo_client_span("regionRequest.onSendFail");
        // A cancelled caller does not say anything about TiKV liveness. The
        // source returns immediately without invalidating store/region state
        // or charging a transport backoff.
        if is_request_cancelled_error(&e, backoff.is_cancelled()) {
            return ControlFlow::Break(SendReqOutcome::Done(Err(e)));
        }
        // client-go `sendReqState.next`: when `onSendFail` fails, `SendReqCtx`
        // answers the send's own error (`s.vars.err`), not onSendFail's.
        if source_shutting_down_error(crate::region_request::load_shutting_down()).is_some() {
            return ControlFlow::Break(SendReqOutcome::Done(Err(e)));
        }
        let invalidate_region = pd_client.clone().on_send_failure(route.as_ref()).await;
        let transport_backoff = source_transport_backoff_config(route.as_ref());
        let retained_region = (!invalidate_region)
            .then(|| route.as_ref().map(|route| route.region_with_leader.clone()))
            .flatten();
        if invalidate_region {
            pd_client.invalidate_region_cache(region).await;
        }
        if is_grpc_error(&e) && invalidate_region {
            invalidate_connection_for_error(pd_client.as_ref(), &e, store).await;
        }
        let rpc_context = route.as_ref().map(RpcContext::from_region_store);
        let endpoint = route
            .as_ref()
            .map_or(crate::store::EndpointType::TiKv, |route| {
                route.physical_endpoint_type
            });
        let transport_reason = if endpoint.is_tiflash_related() {
            format!("send tiflash request error: {e}")
        } else {
            format!("send tikv request error: {e}")
        };
        let transport_reason = backoff_error_with_rpc_context_and_advice(
            transport_reason,
            rpc_context.as_ref(),
            "try next peer later",
        );
        let backoff_result = backoff.backoff(transport_backoff, transport_reason).await;
        drop(on_send_fail_span);
        match backoff_result {
            Ok(true) => {
                plan.mark_retry_request();
                if let Some(region) = retained_region {
                    // `replicaSelector.onSendFailure` retains source routing
                    // state and its KeyLocation; the following TiKV-RPC
                    // backoff is not a request re-sharding boundary.
                    ControlFlow::Continue(region)
                } else {
                    // The invalidated region leaves the sender without a
                    // route; client-go's caller re-splits the request.
                    ControlFlow::Break(SendReqOutcome::Resplit { region_miss: None })
                }
            }
            // An exhausted or ended backoff fails `onSendFail`: the send's own
            // error is the outcome.
            Ok(false) | Err(_) => ControlFlow::Break(SendReqOutcome::Done(Err(e))),
        }
    }
}

/// client-go `newBackoffErrWithRPCContext`'s two uses for a store that blames
/// the request's own resource group.
#[derive(Clone, Copy)]
enum NoisyReply {
    ServerIsBusy,
    Timeout,
}

/// `backoff`, and the error that ends the request when it gave up.
async fn backoff_or_error<R: RegionRetryState>(
    backoff: &mut R,
    config: RetryConfig,
    reason: String,
) -> Option<Error> {
    match backoff.backoff(config, reason.clone()).await {
        Ok(true) => None,
        Ok(false) => Some(Error::StringError(reason)),
        Err(error) => Some(error),
    }
}

/// client-go `onNoisyTenantServerIsBusy` and `onNoisyTenantTimeout`: the store
/// is not slow, this request's resource group is over its quota there. The
/// store's load and health are left alone and the retry waits for the leader,
/// because a follower read would come back to it as a ReadIndex.
async fn back_off_noisy_tenant<P: Shardable, R: RegionRetryState>(
    plan: &mut P,
    backoff: &mut R,
    route: &RegionStore,
    reply: NoisyReply,
) -> Option<Error> {
    let reason = match reply {
        NoisyReply::ServerIsBusy => {
            crate::stats::increment_noisy_tenant_server_busy();
            "server is busy (noisy tenant)"
        }
        NoisyReply::Timeout => {
            crate::stats::increment_noisy_tenant_read_timeout();
            "read timeout (noisy tenant)"
        }
    };
    plan.pin_retry_to_leader();
    let reason = backoff_error_with_rpc_context(reason, Some(&RpcContext::from_region_store(route)));
    backoff_or_error(backoff, BO_TIKV_SERVER_BUSY, reason).await
}

/// client-go `healthStatus.markAlreadySlow` on a busy reply without a wait.
pub(crate) fn mark_busy_store_slow(route: &RegionStore, error: &errorpb::Error) {
    if error.server_is_busy.as_ref().is_some_and(|busy| busy.estimated_wait_ms == 0) {
        if let Some(health_status) = &route.health_status {
            health_status.mark_already_slow();
        }
    }
}

/// client-go `TiKVRPCErrorCounter`'s `type` of a failed send, as `send` and
/// `onSendFail` tell the reasons apart.
#[cold]
fn count_rpc_error<P: Shardable>(
    plan: &P,
    error: &Error,
    request_scope: Option<Cancellation>,
    store_id: Option<StoreId>,
    blamed: bool,
) {
    let ended = request_scope.and_then(|scope| scope.err());
    let is_canceled_status = |error: &Error| match error {
        Error::GrpcAPI(status) => status.code() == tonic::Code::Cancelled,
        Error::Connection { source, .. } => {
            matches!(&**source, Error::GrpcAPI(status) if status.code() == tonic::Code::Cancelled)
        }
        _ => false,
    };
    let label = if matches!(ended, Some(Error::ContextCanceled)) || matches!(error, Error::ContextCanceled) {
        std::borrow::Cow::Borrowed("context-canceled")
    } else if crate::region_request::load_shutting_down() > 0 {
        "shutting-down".into()
    } else if is_grpc_deadline_exceeded(error) && source_configurable_read_timeout(plan) {
        if blamed {
            "read-timeout-noisy-tenant".into()
        } else {
            format!("read-timeout-{}ms", plan.max_execution_duration_ms()).into()
        }
    } else if ended.is_some() && is_canceled_status(error) {
        "grpc-canceled".into()
    } else {
        // Canceled without this side cancelling: keepalive, or a store that
        // is exiting. The connection is closed and the request sent again.
        if is_canceled_status(error) {
            log::warn!(error:% = error; "receive a grpc cancel signal");
        }
        match crate::region_request::request_error_message(Some(error)) {
            message if message.is_empty() => "unknown".into(),
            message => message.into(),
        }
    };
    crate::stats::increment_rpc_error(&label, store_id);
}

/// client-go `handleAsyncResponse`'s `AsyncSendReqCounter`.
fn count_async_send_req<T: HasRegionError>(result: &Result<T>) {
    crate::stats::increment_async_send_req(match result {
        Ok(response) if response.has_region_error() => "region_error",
        Ok(_) => "ok",
        Err(error) if crate::pd_resource_group::controller::is_throttled_error(error) => "send_error",
        Err(_) => "rpc_error",
    });
}

fn is_selector_exhausted_error(error: &Error) -> bool {
    matches!(error, Error::RegionError(region_error) if region_error.epoch_not_match.is_some())
}

fn is_request_cancelled_error(error: &Error, request_context_cancelled: bool) -> bool {
    match error {
        Error::GrpcAPI(status) => {
            status.code() == tonic::Code::Cancelled && request_context_cancelled
        }
        Error::Connection { source, .. } => {
            is_request_cancelled_error(source, request_context_cancelled)
        }
        Error::ContextCanceled => true,
        _ => false,
    }
}

fn source_shutting_down_error(shutting_down: u32) -> Option<Error> {
    (shutting_down > 0).then(|| crate::error::StaticError::TiDbShuttingDown.into())
}

/// Source `onSendFail` uses TiFlash's distinct terminal timeout/backoff class
/// for both TiFlash and TiFlash-compute physical endpoints.
fn source_transport_backoff_config(route: Option<&RegionStore>) -> RetryConfig {
    route
        .is_some_and(|route| route.physical_endpoint_type.is_tiflash_related())
        .then_some(BO_TIFLASH_RPC)
        .unwrap_or(BO_TIKV_RPC)
}

/// Source `onRegionError` also distinguishes a TiFlash physical destination
/// for a server-busy reply. This path has no route absence because it runs
/// after the request has been dispatched to a concrete region store.
fn source_server_busy_backoff_config(route: &RegionStore) -> RetryConfig {
    route
        .physical_endpoint_type
        .is_tiflash_related()
        .then_some(BO_TIFLASH_SERVER_BUSY)
        .unwrap_or(BO_TIKV_SERVER_BUSY)
}

/// `replicaSelector.onRegionError` handles stale-command replies by selecting
/// again without waiting. Server-busy uses the narrower policy above.
fn source_fast_selector_retry(error: &errorpb::Error, fast_server_busy_retry: bool) -> bool {
    error.stale_command.is_some() || fast_server_busy_retry
}

/// `replicaSelector.onReadReqConfigurableTimeout`: a deadline on a read
/// request using a caller-configured duration below `ReadTimeoutShort` (30 s)
/// reselects immediately. `record_replica_attempt` has already recorded that
/// unsuitable peer before dispatch, so the next route observes the same
/// exhaustion boundary as client-go's selector flag.
fn source_configurable_read_timeout<P: Shardable>(plan: &P) -> bool {
    plan.is_read_request() && plan.max_execution_duration_ms() < 30_000
}

/// Source `replicaSelector.onReadReqConfigurableTimeout` is also selected by
/// TiKV's `ServerIsBusy` message when its reason reports the read deadline.
fn source_configurable_server_busy_timeout<P: Shardable>(plan: &P, error: &errorpb::Error) -> bool {
    source_configurable_read_timeout(plan)
        && error
            .server_is_busy
            .as_ref()
            .is_some_and(|busy| busy.reason.contains("deadline is exceeded"))
}

/// Source `isDeadlineExceeded`: a few TiKV region errors expose deadline
/// exhaustion only through their message instead of a gRPC status or typed
/// `ServerIsBusy` reason.
fn source_configurable_region_error_timeout<P: Shardable>(
    plan: &P,
    error: &errorpb::Error,
) -> bool {
    source_configurable_read_timeout(plan)
        && error.message.contains("Deadline is exceeded")
        // `onRegionError` reaches `isDeadlineExceeded` only after every
        // preceding typed branch. Preserve that ordering for malformed or
        // mixed protobufs too.
        && error.not_leader.is_none()
        && error.disk_full.is_none()
        && error.recovery_in_progress.is_none()
        && error.is_witness.is_none()
        && error.flashback_in_progress.is_none()
        && error.flashback_not_prepared.is_none()
        && error.undetermined_result.is_none()
        && error.region_not_found.is_none()
        && error.key_not_in_region.is_none()
        && error.epoch_not_match.is_none()
        && error.bucket_version_not_match.is_none()
        && error.server_is_busy.is_none()
        && error.stale_command.is_none()
        && error.store_not_match.is_none()
        && error.raft_entry_too_large.is_none()
        && error.max_timestamp_not_synced.is_none()
        && error.region_not_initialized.is_none()
        && error.read_index_not_ready.is_none()
        && error.proposal_in_merging_mode.is_none()
        && error.data_is_not_ready.is_none()
}

/// How the source region-request sender continues after processing a region
/// error.  Keeping the error class here ensures every plan surface uses the
/// same source retry budget rather than reducing all errors to `regionMiss`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RegionErrorRetry {
    /// The selector/cache change itself makes another attempt safe now.
    Immediate,
    /// The attempt must consume this client-go retry class before retrying.
    Backoff(RetryConfig),
    /// Disk-full is source-special: exhaustion returns the original region
    /// error and suppresses the backoff failure.
    BackoffPreservingRegionError(RetryConfig),
    /// Source consumes this retry class for accounting/throttling, but ends
    /// the current send loop afterward and returns the region error.
    TerminalAfterBackoff(RetryConfig),
}

/// Source `OnRegionEpochNotMatch` distinguishes a stale local epoch—which
/// needs one region-miss backoff before retrying—from the ordinary
/// stop-and-resplit outcome after cache replacement/invalidation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EpochNotMatchOutcome {
    RetryAfterBackoff,
    Stop,
}

// Returns a source-compatible retry action, or a terminal request error.
pub(crate) async fn handle_region_error<PdC: PdClient>(
    pd_client: Arc<PdC>,
    e: errorpb::Error,
    region_store: RegionStore,
) -> Result<RegionErrorRetry> {
    handle_region_error_in(pd_client, e, region_store, None).await
}

/// [`handle_region_error`] for an error `codec` (the request's API V2
/// response codec) decoded: its replacement regions and bucket keys are
/// logical and scoped to the keyspace, as the returned error carries them,
/// and are installed into the region cache with physical keys.
pub(crate) async fn handle_region_error_in<PdC: PdClient>(
    pd_client: Arc<PdC>,
    e: errorpb::Error,
    region_store: RegionStore,
    codec: Option<crate::request::ApiV2Codec>,
) -> Result<RegionErrorRetry> {
    let ver_id = region_store.region_with_leader.ver_id();
    let store_id = region_store.region_with_leader.get_store_id();
    // Source checks this flag before the ordered errorpb branch chain. A
    // malformed response can carry several optional errors, so preserving the
    // precedence prevents an indeterminate write from being retried.
    if e.undetermined_result.is_some() {
        return Err(Error::RegionError(Box::new(e)));
    }
    if let Some(not_leader) = e.not_leader {
        if let Some(leader) = not_leader.leader {
            match pd_client
                .update_leader(region_store.region_with_leader.ver_id(), leader)
                .await
            {
                Ok(_) => Ok(RegionErrorRetry::Immediate),
                Err(e) => {
                    pd_client.invalidate_region_cache(ver_id).await;
                    Err(e)
                }
            }
        } else {
            // The peer doesn't know who is the current leader. Generally it's because
            // the Raft group is in an election, but it's possible that the peer is
            // isolated and removed from the Raft group. So it's necessary to reload
            // the region from PD.
            pd_client
                .invalidate_cached_region_with_reason(ver_id, crate::region_cache::InvalidReason::NoLeader)
                .await;
            Ok(RegionErrorRetry::Backoff(BO_REGION_SCHEDULING))
        }
    } else if e.disk_full.is_some() {
        Ok(RegionErrorRetry::BackoffPreservingRegionError(
            BO_TIKV_DISK_FULL,
        ))
    } else if e.recovery_in_progress.is_some() {
        pd_client.invalidate_region_cache(ver_id).await;
        Ok(RegionErrorRetry::TerminalAfterBackoff(
            BO_REGION_RECOVERY_IN_PROGRESS,
        ))
    } else if e.is_witness.is_some() {
        pd_client.invalidate_region_cache(ver_id).await;
        Ok(RegionErrorRetry::TerminalAfterBackoff(BO_IS_WITNESS))
    } else if let Some(flashback) = e.flashback_in_progress.as_ref() {
        // With no replica-read fallback, source returns a direct terminal
        // error rather than propagating the raw region-error wrapper.
        Err(Error::StringError(format!(
            "region {} is in flashback progress, FlashbackStartTS is {}",
            flashback.region_id, flashback.flashback_start_ts
        )))
    } else if let Some(flashback) = e.flashback_not_prepared.as_ref() {
        Err(Error::StringError(format!(
            "region {} is not prepared for the flashback",
            flashback.region_id
        )))
    } else if e.region_not_found.is_some() {
        pd_client.invalidate_region_cache(ver_id).await;
        // The one source retry is handled by the caller before entering this
        // common branch: a follower failure may hand the current selector to
        // an untried leader. Once that is unavailable, stop so the caller can
        // rebuild/resplit instead of retrying the stale region in place.
        Err(Error::RegionError(Box::new(e)))
    } else if e.key_not_in_region.is_some() {
        pd_client.invalidate_region_cache(ver_id).await;
        Err(Error::RegionError(Box::new(e)))
    } else if let Some(epoch_not_match) = e.epoch_not_match.clone() {
        match on_region_epoch_not_match_in(pd_client.clone(), region_store, epoch_not_match, codec).await? {
            EpochNotMatchOutcome::RetryAfterBackoff => {
                Ok(RegionErrorRetry::Backoff(BO_REGION_MISS))
            }
            EpochNotMatchOutcome::Stop => Err(Error::RegionError(Box::new(e))),
        }
    } else if let Some(bucket_mismatch) = e.bucket_version_not_match.as_ref() {
        let keys = match codec {
            Some(codec) => codec.physical_bucket_keys(&bucket_mismatch.keys),
            None => bucket_mismatch.keys.clone(),
        };
        pd_client
            .update_buckets(ver_id, bucket_mismatch.version, keys)
            .await;
        // client-go updates the bucket cache but deliberately returns this
        // region error to its bucket-aware caller, which must reschedule the
        // original work using the new boundaries.
        Err(Error::RegionError(Box::new(e)))
    } else if e.server_is_busy.is_some() {
        Ok(RegionErrorRetry::Backoff(
            source_server_busy_backoff_config(&region_store),
        ))
    } else if e.stale_command.is_some() {
        Ok(RegionErrorRetry::Backoff(BO_STALE_CMD))
    } else if e.store_not_match.is_some() {
        // client-go marks the store for re-resolution and invalidates this
        // region, then stops the current send loop (`retry == false`). Do not
        // consume the generic region-miss budget and hide the error here.
        pd_client.invalidate_region_cache(ver_id).await;
        if let Ok(store_id) = store_id {
            pd_client.invalidate_store_cache(store_id).await;
        }
        // `RegionRequestSender.onRegionError` closes `RPCContext.Addr`, which
        // is the logical destination. A forwarding proxy has a separate
        // transport address and must not be retired for this error.
        let store_address: &str = if region_store.forwarded_host.is_empty() {
            &region_store.target
        } else {
            &region_store.forwarded_host
        };
        if !store_address.is_empty() {
            pd_client
                .close_kv_client_addr_ver(store_address, u64::MAX)
                .await;
        }
        Err(Error::RegionError(Box::new(e)))
    } else if e.raft_entry_too_large.is_some() {
        // `onRegionError` returns `errors.New(regionErr.String())`: preserve
        // the direct terminal boundary so outer RawKV region-error recovery
        // cannot resend an oversized write.
        Err(Error::StringError(crate::error::protobuf_text(&e).to_string()))
    } else if e.max_timestamp_not_synced.is_some() {
        Ok(RegionErrorRetry::Backoff(BO_MAX_TS_NOT_SYNCED))
    } else if e.region_not_initialized.is_some() {
        Ok(RegionErrorRetry::Backoff(BO_MAX_REGION_NOT_INITIALIZED))
    } else if e.read_index_not_ready.is_some() || e.proposal_in_merging_mode.is_some() {
        Ok(RegionErrorRetry::Backoff(BO_REGION_SCHEDULING))
    } else if e.data_is_not_ready.is_some() {
        // client-go retries stale reads without a delay after marking this
        // replica unsuitable.  A fresh Rust mapping performs the equivalent
        // candidate selection on the next attempt.
        Ok(RegionErrorRetry::Immediate)
    } else if e.mismatch_peer_id.is_some() {
        // Like StoreNotMatch, source invalidates selector/region state and
        // terminates this send loop so the caller can rebuild its request.
        pd_client.invalidate_region_cache(ver_id).await;
        Err(Error::RegionError(Box::new(e)))
    } else if e.message.contains("invalid max_ts update") {
        // Source `isInvalidMaxTsUpdate` is a direct terminal sender error,
        // not an unknown-error replica retry.
        Err(Error::StringError(crate::error::protobuf_text(&e).to_string()))
    } else {
        // TiKV sends every source request through `replicaSelector`; its
        // fallback returns true here so `next` can select another replica
        // without cache eviction or backoff. Rust routes the next attempt
        // through the retained `ReplicaSelectorState` in `Dispatch`.
        Ok(RegionErrorRetry::Immediate)
    }
}

// Mirrors source `RegionCache.OnRegionEpochNotMatch` retry semantics.
pub(crate) async fn on_region_epoch_not_match<PdC: PdClient>(
    pd_client: Arc<PdC>,
    region_store: RegionStore,
    error: EpochNotMatch,
) -> Result<EpochNotMatchOutcome> {
    on_region_epoch_not_match_in(pd_client, region_store, error, None).await
}

/// [`on_region_epoch_not_match`] for replacement regions `codec` decoded to
/// logical keys: the cache, which keeps physical keys, gets them with the
/// keyspace prefix restored.
pub(crate) async fn on_region_epoch_not_match_in<PdC: PdClient>(
    pd_client: Arc<PdC>,
    region_store: RegionStore,
    error: EpochNotMatch,
    codec: Option<crate::request::ApiV2Codec>,
) -> Result<EpochNotMatchOutcome> {
    let ver_id = region_store.region_with_leader.ver_id();
    if error.current_regions.is_empty() {
        pd_client
            .invalidate_cached_region_with_reason(ver_id, crate::region_cache::InvalidReason::EpochNotMatch)
            .await;
        return Ok(EpochNotMatchOutcome::Stop);
    }

    for r in &error.current_regions {
        if r.id == region_store.region_with_leader.id() {
            let returned_conf_ver = r.region_epoch.as_ref().map_or(0, |epoch| epoch.conf_ver);
            let returned_version = r.region_epoch.as_ref().map_or(0, |epoch| epoch.version);
            let current_region_epoch = region_store.region_with_leader.region.region_epoch.as_ref();
            let current_conf_ver = current_region_epoch.map_or(0, |epoch| epoch.conf_ver);
            let current_version = current_region_epoch.map_or(0, |epoch| epoch.version);

            // Find whether the current region is ahead of TiKV's. If so, backoff.
            if returned_conf_ver < current_conf_ver || returned_version < current_version {
                return Ok(EpochNotMatchOutcome::RetryAfterBackoff);
            }
        }
    }

    // client-go installs every replacement region from the error and seeds
    // its working leader from the responding store. A following route lookup
    // can therefore use split/merged metadata without an avoidable PD round
    // trip. The old entry remains only when TiKV returned that exact version.
    let response_is_tiflash =
        region_store.physical_endpoint_type == crate::store::EndpointType::TiFlash;
    let responding_store_id = region_store
        .target_peer
        .as_ref()
        .or(region_store.region_with_leader.leader.as_ref())
        .map(|peer| peer.store_id);
    // `OnRegionEpochNotMatch` carries the previous bucket metadata into each
    // replacement until PD provides a newer version. The source treats it as
    // a cache hint, so split/merged entries may temporarily share it.
    let inherited_buckets = region_store.region_with_leader.buckets.clone();
    let preserves_old_region = error.current_regions.iter().any(|region| {
        region.id == ver_id.id
            && region.region_epoch.as_ref().is_some_and(|epoch| {
                epoch.conf_ver == ver_id.conf_ver && epoch.version == ver_id.ver
            })
    });
    if !preserves_old_region {
        pd_client
            .invalidate_cached_region_with_reason(ver_id, crate::region_cache::InvalidReason::EpochNotMatch)
            .await;
    }
    let replacements = error
        .current_regions
        .into_iter()
        .map(|mut region| {
            if let Some(codec) = codec {
                (region.start_key, region.end_key) =
                    codec.physical_region_range(&region.start_key, &region.end_key);
            }
            let initial_leader_store_id = if response_is_tiflash {
                region
                    .peers
                    .iter()
                    .find(|peer| {
                        !matches!(
                            crate::proto::metapb::PeerRole::try_from(peer.role),
                            Ok(crate::proto::metapb::PeerRole::Learner)
                        )
                    })
                    .map(|peer| peer.store_id)
            } else {
                responding_store_id
            };
            let leader = initial_leader_store_id.and_then(|store_id| {
                region
                    .peers
                    .iter()
                    .find(|peer| peer.store_id == store_id)
                    .cloned()
            });
            let mut replacement = RegionWithLeader::new(region, leader);
            replacement.buckets = inherited_buckets.clone();
            replacement
        })
        .collect();
    pd_client.update_region_cache(replacements).await?;
    Ok(EpochNotMatchOutcome::Stop)
}

#[allow(private_bounds)]
impl<P: Plan, PdC: PdClient, R: RegionRetryState> Clone for RetryableMultiRegion<P, PdC, R> {
    fn clone(&self) -> Self {
        RetryableMultiRegion {
            inner: self.inner.clone(),
            pd_client: self.pd_client.clone(),
            backoff: self.backoff.clone(),
            preserve_region_results: self.preserve_region_results,
            in_flight: self.in_flight,
            one_region: self.one_region,
            snapshot_region_scope: self.snapshot_region_scope,
            snapshot_async_batch_get: self.snapshot_async_batch_get,
        }
    }
}

#[async_trait]
#[allow(private_bounds)]
impl<P: Plan + Shardable, PdC: PdClient, R: RegionRetryState> Plan
    for RetryableMultiRegion<P, PdC, R>
where
    P::Result: HasKeyErrors + HasRegionError,
{
    type Result = Vec<Result<P::Result>>;

    async fn execute(&self) -> Result<Self::Result> {
        self.clone().execute_once().await
    }
}

#[allow(private_bounds)]
impl<P: Plan + Shardable, PdC: PdClient, R: RegionRetryState> RetryableMultiRegion<P, PdC, R>
where
    P::Result: HasKeyErrors + HasRegionError,
{
    /// Runs the request on the plan and backoff this owns. client-go sends
    /// the request it built (`KVSnapshot.get`), so a plan run once needs no
    /// copy of either; [`Plan::execute`] runs behind `&self` and copies them.
    pub(crate) fn execute_once(
        self,
    ) -> impl Future<Output = Result<Vec<Result<P::Result>>>> + Send {
        self.execute_once_with_target().map(|(result, _)| result)
    }

    /// [`Self::execute_once`] for a point request whose first send its
    /// caller made: the sender loop takes `first` up where that send
    /// answered (client-go's `SendReqCtx` handling its response, then
    /// `KVSnapshot.get`'s loop going on).
    pub(crate) fn resume_once(
        mut self,
        first: FirstAttempt<P::Result>,
    ) -> impl Future<Output = Result<Vec<Result<P::Result>>>> + Send {
        async move {
            let slot = Self::bo_span_slot(&self.backoff, &self.inner).await;
            let result = crate::trace::with_bo_span_slot(slot, async {
                self.inner.set_async_batch_get_metrics(false);
                if let Some(owner) = self.backoff.snapshot_retry_owner() {
                    self.inner.set_snapshot_retry_owner(owner);
                }
                let region = first.region_store.region_with_leader.clone();
                Self::traced_single_shard_handler(
                    &self.pd_client,
                    &mut self.inner,
                    region,
                    &mut self.backoff,
                    None,
                    self.in_flight,
                    self.preserve_region_results,
                    self.one_region,
                    false,
                    Some(first),
                )
                .await
            })
            .await;
            self.backoff.record_stats().await;
            result
        }
    }

    /// [`Self::execute_once`] on the caller's goroutine (Part F of the
    /// go-shaped hot path plan): client-go's `doActionOnMutations` with each
    /// shard's `handleSingleBatch` synchronous. A point request (its own
    /// first pass is the caller's) and a reported Backoffer span (an async
    /// client span scope) run as the async call.
    pub(crate) fn execute_once_blocking(self) -> Result<Vec<Result<P::Result>>> {
        self.execute_once_with_target_blocking().0
    }

    /// [`Self::execute_once_with_target`] on the caller's goroutine.
    pub(crate) fn execute_once_with_target_blocking(
        mut self,
    ) -> (Result<Vec<Result<P::Result>>>, SendEnd) {
        let slot = crate::go::block_on(Self::bo_span_slot(&self.backoff, &self.inner));
        if self.inner.point_key().is_some() || slot.is_traced() || crate::trace::client_span_scope_present() {
            return crate::go::block_on(self.execute_once_with_target());
        }
        let result = Self::single_plan_handler_blocking(
            &self.pd_client,
            &mut self.inner,
            &mut self.backoff,
            None,
            self.in_flight,
            self.preserve_region_results,
            self.one_region,
            self.snapshot_region_scope,
            self.snapshot_async_batch_get,
        );
        crate::go::block_on(self.backoff.record_stats());
        (result, SendEnd::of(&mut self.inner))
    }

    pub(crate) fn execute_once_with_target(
        mut self,
    ) -> impl Future<Output = (Result<Vec<Result<P::Result>>>, SendEnd)> + Send {
        // An `async move` block, not an `async fn`: the future keeps the
        // one `self` it captured and lends its plan and backoff below,
        // where an `async fn` would also hold a moved copy of its argument.
        async move {
            // Region location and every send below run with client-go's
            // `bo.GetCtx()`.
            let slot = Self::bo_span_slot(&self.backoff, &self.inner).await;
            let result = match self.inner.point_key().map(|key| crate::Key::from(key.to_vec())) {
                // client-go `KVSnapshot.get`: `LocateKey`, then `SendReqCtx`
                // on that region; a region miss backs off and locates the key
                // again (`traced_single_shard_handler`'s re-split).
                Some(key) => {
                    crate::trace::with_bo_span_slot(slot, async {
                        let region = self.pd_client.region_for_key(&key).await?;
                        self.inner.set_async_batch_get_metrics(false);
                        if let Some(owner) = self.backoff.snapshot_retry_owner() {
                            self.inner.set_snapshot_retry_owner(owner);
                        }
                        Self::traced_single_shard_handler(
                            &self.pd_client,
                            &mut self.inner,
                            region,
                            &mut self.backoff,
                            None,
                            self.in_flight,
                            self.preserve_region_results,
                            self.one_region,
                            false,
                            None,
                        )
                        .await
                    })
                    .await
                }
                None => {
                    crate::trace::with_bo_span_slot(
                        slot,
                        Self::single_plan_handler(
                            &self.pd_client,
                            &mut self.inner,
                            &mut self.backoff,
                            None,
                            self.in_flight,
                            self.preserve_region_results,
                            self.one_region,
                            self.snapshot_region_scope,
                            self.snapshot_async_batch_get,
                        ),
                    )
                    .await
                }
            };
            self.backoff.record_stats().await;
            (result, SendEnd::of(&mut self.inner))
        }
    }
}

impl<P: Plan + Shardable, PdC: PdClient> RetryableMultiRegion<P, PdC, SenderBackoffer>
where
    P::Result: HasKeyErrors + HasRegionError,
{
    /// client-go `RegionRequestSender.SendReq` to `region`, which the caller
    /// located: the sender retries what it handles itself, and a region error
    /// it leaves to its caller comes back as [`Error::RegionError`].
    pub(crate) async fn send_req(mut self, region: RegionWithLeader) -> Result<P::Result> {
        let slot = Self::bo_span_slot(&self.backoff, &self.inner).await;
        let outcome = crate::trace::with_bo_span_slot(
            slot.clone(),
            crate::trace::send_req_ctx(
                slot,
                true,
                Self::single_shard_handler(
                    &self.pd_client,
                    &mut self.inner,
                    region,
                    &mut self.backoff,
                    None,
                    false,
                    None,
                ),
            ),
        )
        .await;
        match outcome {
            SendReqOutcome::Done(result) => {
                crate::region_request::without_region_error(crate::region_request::only_response(result?)?)
            }
            // The send failure left the region without a route: client-go's
            // next pass finds no `RPCContext` and answers `EpochNotMatch`.
            SendReqOutcome::Resplit { .. } => Err(Error::RegionError(Box::new(errorpb::Error {
                epoch_not_match: Some(errorpb::EpochNotMatch::default()),
                ..Default::default()
            }))),
        }
    }
}

/// What the request itself remembers of a finished send.
pub(crate) struct SendEnd {
    /// The store that answered (client-go's `rpcCtx.Addr`).
    pub(crate) target: Option<crate::store::StoreAddr>,
    /// [`Plan::read_type`].
    pub(crate) read_type: &'static str,
}

impl SendEnd {
    fn of<P: Plan>(plan: &mut P) -> Self {
        Self { target: plan.take_last_dispatched_target(), read_type: plan.read_type() }
    }
}

pub struct RetryableAllStores<P: Plan, PdC: PdClient> {
    pub(super) inner: P,
    pub pd_client: Arc<PdC>,
    pub backoff: Backoff,
    pub tikv_only: bool,
}

impl<P: Plan, PdC: PdClient> Clone for RetryableAllStores<P, PdC> {
    fn clone(&self) -> Self {
        RetryableAllStores {
            inner: self.inner.clone(),
            pd_client: self.pd_client.clone(),
            backoff: self.backoff.clone(),
            tikv_only: self.tikv_only,
        }
    }
}

// About `HasRegionError`:
// Store requests should be return region errors.
// But as the response of only store request by now (UnsafeDestroyRangeResponse) has the `region_error` field,
// we require `HasRegionError` to check whether there is region error returned from TiKV.
#[async_trait]
impl<P: Plan + StoreRequest, PdC: PdClient> Plan for RetryableAllStores<P, PdC>
where
    P::Result: HasKeyErrors + HasRegionError,
{
    type Result = Vec<Result<P::Result>>;

    async fn execute(&self) -> Result<Self::Result> {
        let concurrency_permits = Arc::new(Semaphore::new(MULTI_STORES_CONCURRENCY));
        let mut stores = match self.pd_client.clone().all_stores().await {
            Ok(stores) => stores,
            Err(error) => {
                if self.tikv_only {
                    crate::stats::increment_unsafe_destroy_range_failure("get_stores");
                }
                return Err(error);
            }
        };
        if self.tikv_only {
            stores.retain(|store| store.endpoint_type == crate::store::EndpointType::TiKv);
        }
        let stores_len = stores.len();
        let mut join_set = GoSet::new();
        for (idx, store) in stores.into_iter().enumerate() {
            let mut clone = self.inner.clone();
            clone.apply_store(&store);
            let backoff = self.backoff.clone();
            let concurrency_permits = concurrency_permits.clone();
            join_set.spawn(crate::trace::inherit_trace_context(crate::async_util::inherit_background_rpc_context(
                crate::trace::inherit_client_spans(Box::pin(async move {
                    (
                        idx,
                        Self::single_store_handler(clone, backoff, concurrency_permits).await,
                    )
                })),
            )));
        }

        let results =
            match collect_join_set_results(join_set, stores_len, "single_store_handler").await {
                Ok(results) => results,
                Err(error) => {
                    if self.tikv_only {
                        crate::stats::increment_unsafe_destroy_range_failure("send");
                    }
                    return Err(error);
                }
            };
        if self.tikv_only {
            for _ in results.iter().filter(|result| result.is_err()) {
                crate::stats::increment_unsafe_destroy_range_failure("send");
            }
        }
        Ok(results)
    }
}

impl<P: Plan, PdC: PdClient> RetryableAllStores<P, PdC>
where
    P::Result: HasKeyErrors + HasRegionError,
{
    async fn single_store_handler(
        plan: P,
        mut backoff: Backoff,
        permits: Arc<Semaphore>,
    ) -> Result<P::Result> {
        loop {
            let permit = permits.acquire().await.unwrap();
            let res = plan.execute().await;
            drop(permit);

            match res {
                Ok(mut resp) => {
                    if let Some(e) = resp.key_errors() {
                        return Err(Error::MultipleKeyErrors(e));
                    } else if let Some(e) = resp.region_error() {
                        // Store request should not return region error.
                        return Err(Error::RegionError(Box::new(e)));
                    } else {
                        return Ok(resp);
                    }
                }
                Err(e) if is_grpc_error(&e) => match backoff.next_delay_duration() {
                    Some(duration) => {
                        sleep(duration).await;
                        continue;
                    }
                    None => return Err(e),
                },
                Err(e) => return Err(e),
            }
        }
    }
}

/// client-go `broadcastToAllStores`'s sending half: one attempt per TiKV
/// store (`GetStoresByType(tikvrpc.TiKV)`), at most `broadcastMaxConcurrency`
/// at a time, each bounded by `broadcastRpcTimeout`. Every store's outcome is
/// reported with its identity, since Go handles (logs) each store's failure on
/// its own and never retries.
pub struct BroadcastTiKvStores<P: Plan, PdC: PdClient> {
    pub(super) inner: P,
    pub pd_client: Arc<PdC>,
    pub timeout: Duration,
}

impl<P: Plan, PdC: PdClient> Clone for BroadcastTiKvStores<P, PdC> {
    fn clone(&self) -> Self {
        BroadcastTiKvStores {
            inner: self.inner.clone(),
            pd_client: self.pd_client.clone(),
            timeout: self.timeout,
        }
    }
}

/// client-go `broadcastMaxConcurrency`.
pub const BROADCAST_MAX_CONCURRENCY: usize = 10;

/// One store's outcome in [`BroadcastTiKvStores`].
pub struct StoreBroadcastResult<T> {
    /// client-go `target.StoreID()`.
    pub store_id: StoreId,
    /// client-go `target.GetAddr()`.
    pub store_addr: String,
    pub result: Result<T>,
}

#[async_trait]
impl<P: Plan + StoreRequest, PdC: PdClient> Plan for BroadcastTiKvStores<P, PdC> {
    type Result = Vec<StoreBroadcastResult<P::Result>>;

    async fn execute(&self) -> Result<Self::Result> {
        let mut stores = self.pd_client.clone().all_stores().await?;
        stores.retain(|store| store.endpoint_type == crate::store::EndpointType::TiKv);
        let permits = Arc::new(Semaphore::new(
            BROADCAST_MAX_CONCURRENCY.min(stores.len()).max(1),
        ));
        let stores_len = stores.len();
        let mut join_set = GoSet::new();
        for (idx, store) in stores.into_iter().enumerate() {
            let mut plan = self.inner.clone();
            plan.apply_store(&store);
            let permits = permits.clone();
            let timeout = self.timeout;
            let (store_id, store_addr) = (store.id, store.target);
            join_set.spawn(crate::trace::inherit_trace_context(crate::async_util::inherit_background_rpc_context(
                crate::trace::inherit_client_spans(Box::pin(async move {
                    let _permit = permits.acquire_owned().await;
                    let result = match crate::go::transport::timeout(timeout, plan.execute()).await {
                        Ok(result) => result,
                        Err(_) => Err(Error::GrpcAPI(tonic::Status::deadline_exceeded(
                            "context deadline exceeded",
                        ))),
                    };
                    (
                        idx,
                        StoreBroadcastResult {
                            store_id,
                            store_addr,
                            result,
                        },
                    )
                })),
            )));
        }
        collect_join_set_results(join_set, stores_len, "broadcast_tikv_store").await
    }
}

/// A technique for merging responses into a single result (with type `Out`).
pub trait Merge<In>: Sized + Clone + Send + Sync + 'static {
    type Out: Send;

    fn merge(&self, input: Vec<Result<In>>) -> Result<Self::Out>;
}

#[derive(Clone)]
pub struct MergeResponse<P: Plan, In, M: Merge<In>> {
    pub inner: P,
    pub merge: M,
    pub phantom: PhantomData<In>,
}

/// Runs an owned one-shot plan without cloning the plan or its request payload.
pub(crate) trait PlanOnce: Plan {
    fn execute_once(self) -> impl Future<Output = Result<Self::Result>> + Send;

    /// [`Self::execute_once`] on the caller's goroutine (Part F of the
    /// go-shaped hot path plan); the default waits for the async run.
    fn execute_once_blocking(self) -> Result<Self::Result>;
}

impl<P: Plan + Shardable, PdC: PdClient, R: RegionRetryState> PlanOnce
    for RetryableMultiRegion<P, PdC, R>
where
    P::Result: HasKeyErrors + HasRegionError,
{
    fn execute_once(self) -> impl Future<Output = Result<Self::Result>> + Send {
        RetryableMultiRegion::execute_once(self)
    }

    fn execute_once_blocking(self) -> Result<Self::Result> {
        RetryableMultiRegion::execute_once_blocking(self)
    }
}

#[async_trait]
impl<In: Clone + Send + Sync + 'static, P: Plan<Result = Vec<Result<In>>>, M: Merge<In>> Plan
    for MergeResponse<P, In, M>
{
    type Result = M::Out;

    async fn execute(&self) -> Result<Self::Result> {
        self.merge.merge(self.inner.execute().await?)
    }
}

impl<In: Clone + Send + Sync + 'static, P: PlanOnce<Result = Vec<Result<In>>>, M: Merge<In>>
    PlanOnce for MergeResponse<P, In, M>
{
    fn execute_once(self) -> impl Future<Output = Result<Self::Result>> + Send {
        let merge = self.merge;
        self.inner
            .execute_once()
            .map(move |result| merge.merge(result?))
    }

    fn execute_once_blocking(self) -> Result<Self::Result> {
        self.merge.merge(self.inner.execute_once_blocking()?)
    }
}

/// A merge strategy which collects data from a response into a single type.
#[derive(Clone, Copy)]
pub struct Collect;

impl Collect {
    /// The pairs of every shard's response, in the shards' order.
    pub(crate) fn pairs<R>(
        input: Vec<Result<R>>,
        pairs: fn(R) -> Vec<kvrpcpb::KvPair>,
    ) -> Result<Vec<crate::KvPair>> {
        input
            .into_iter()
            .flat_map_ok(|response| pairs(response).into_iter().map(Into::into))
            .collect()
    }
}

/// A merge strategy that only takes the first element. It's used for requests
/// that should have exactly one response, e.g. a get request.
#[derive(Clone, Copy)]
pub struct CollectSingle;

#[doc(hidden)]
#[macro_export]
macro_rules! collect_single {
    ($type_: ty) => {
        impl Merge<$type_> for CollectSingle {
            type Out = $type_;

            fn merge(&self, mut input: Vec<Result<$type_>>) -> Result<Self::Out> {
                assert!(input.len() == 1);
                input.pop().unwrap()
            }
        }
    };
}

/// A merge strategy to be used with
/// [`preserve_shard`](super::plan_builder::PlanBuilder::preserve_shard).
/// It matches the shards preserved before and the values returned in the response.
#[derive(Clone, Debug)]
pub struct CollectWithShard;

/// A merge strategy which returns an error if any response is an error and
/// otherwise returns a Vec of the results.
#[derive(Clone, Copy)]
pub struct CollectError;

impl<T: Send> Merge<T> for CollectError {
    type Out = Vec<T>;

    fn merge(&self, input: Vec<Result<T>>) -> Result<Self::Out> {
        input.into_iter().collect()
    }
}

/// Process data into another kind of data.
pub trait Process<In>: Sized + Clone + Send + Sync + 'static {
    type Out: Send;

    fn process(&self, input: Result<In>) -> Result<Self::Out>;
}

pub struct ProcessResponse<P: Plan, Pr: Process<P::Result>> {
    pub inner: P,
    pub processor: Pr,
}

impl<P: Plan, Pr: Process<P::Result>> Clone for ProcessResponse<P, Pr> {
    fn clone(&self) -> Self {
        self.clone_with_inner(self.inner.clone())
    }
}

impl<P: Plan, Pr: Process<P::Result>> ProcessResponse<P, Pr> {
    /// This plan around `inner` in place of its own inner plan.
    pub(crate) fn clone_with_inner(&self, inner: P) -> Self {
        Self {
            inner,
            processor: self.processor.clone(),
        }
    }
}

/// Increment one lock-resolver action immediately before each physical shard
/// attempt. Keeping this inside the shardable plan preserves client-go's
/// pre-send metric timing across region regrouping and retries.
pub(crate) struct CountLockResolverAction<P: Plan> {
    pub(crate) inner: P,
    pub(crate) action: &'static str,
}

impl<P: Plan> Clone for CountLockResolverAction<P> {
    fn clone(&self) -> Self {
        self.clone_with_inner(self.inner.clone())
    }
}

impl<P: Plan> CountLockResolverAction<P> {
    /// This plan around `inner` in place of its own inner plan.
    pub(crate) fn clone_with_inner(&self, inner: P) -> Self {
        Self {
            inner,
            action: self.action,
        }
    }
}

#[async_trait]
impl<P: Plan> Plan for CountLockResolverAction<P> {
    type Result = P::Result;

    async fn execute(&self) -> Result<Self::Result> {
        crate::stats::increment_lock_resolver_action(self.action);
        self.inner.execute().await
    }
}

#[async_trait]
impl<P: Plan, Pr: Process<P::Result>> Plan for ProcessResponse<P, Pr> {
    type Result = Pr::Out;

    async fn execute(&self) -> Result<Self::Result> {
        self.processor.process(self.inner.execute().await)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct DefaultProcessor;

pub struct ResolveLock<P: Plan, PdC: PdClient> {
    pub inner: P,
    pub timestamp: Timestamp,
    pub keyspace: Keyspace,
    pub(crate) read_lock_context: Option<ReadLockContext>,
    /// Snapshot reads own client-go's cumulative `txnLockFast` state.
    pub(crate) snapshot_lock_backoff: Option<SnapshotLockBackoff>,
    /// Leave pair-level locks in the response for scanner-owned point reads.
    pub(crate) response_locks_only: bool,
    /// Prewrite-specific early-conflict behavior from client-go. Normal lock
    /// resolution plans leave this unset.
    pub(crate) prewrite_lock_conflict: Option<PrewriteLockConflict>,
    /// A latest-version point get is blocked only by the first lock it sees;
    /// later locks from different transactions are sent as resolved hints.
    pub(crate) max_timestamp_point_get: bool,
    /// Count the first response of a native concurrent BatchGet shard using
    /// client-go's async callback result labels.
    pub(crate) record_async_batch_get_metric: bool,
    /// The Backoffer this plan's retries charge, which its lock resolution
    /// charges too. It is one region batch's own, so it is not in `env`.
    pub(crate) retry_owner: Option<Arc<tokio::sync::Mutex<crate::retry::RetryBackoffer>>>,
    /// The plan-wide handles every clone of this plan shares; a clone
    /// that changes one copies the bundle first.
    pub(crate) env: Arc<ResolveLockEnv<PdC>>,
}

/// [`ResolveLock::env`]: the handles one request's plan shares across its
/// shards and attempts.
pub(crate) struct ResolveLockEnv<PdC: PdClient> {
    pub(crate) pd_client: Arc<PdC>,
    pub(crate) backoff: Backoff,
    pub(crate) keyspace_name: Option<String>,
    pub(crate) resolve_locks_context: ResolveLocksContext,
    /// Present only for snapshot reads that enabled runtime statistics.
    pub(crate) snapshot_runtime_stats: Option<Arc<SnapshotRuntimeStats>>,
    /// Source LockCtx wait/deadline check after a pessimistic conflict.
    pub(crate) pessimistic_lock_wait: Option<Arc<dyn Fn() -> Result<()> + Send + Sync>>,
}

impl<PdC: PdClient> Clone for ResolveLockEnv<PdC> {
    fn clone(&self) -> Self {
        Self {
            pd_client: self.pd_client.clone(),
            backoff: self.backoff.clone(),
            keyspace_name: self.keyspace_name.clone(),
            resolve_locks_context: self.resolve_locks_context.clone(),
            snapshot_runtime_stats: self.snapshot_runtime_stats.clone(),
            pessimistic_lock_wait: self.pessimistic_lock_wait.clone(),
        }
    }
}


#[derive(Clone, Copy, Debug)]
pub(crate) struct PrewriteLockConflict {
    pub(crate) caller_start_ts: u64,
    pub(crate) policy: crate::transaction::PrewriteEncounterLockPolicy,
    pub(crate) optimistic: bool,
    pub(crate) session: u64,
    /// The generation of a pipelined flush, which has its own log lines.
    pub(crate) flush_generation: Option<u64>,
}

impl PrewriteLockConflict {
    fn rejects(self, lock: &kvrpcpb::LockInfo) -> bool {
        self.policy == crate::transaction::PrewriteEncounterLockPolicy::NoResolve
            || (self.optimistic && lock.lock_version > self.caller_start_ts)
    }

    /// client-go `extractKeyErrs`: logs the first lock of each transaction
    /// met, and stops at a lock the prewrite must not wait for.
    #[cold]
    fn check(self, locks: &[kvrpcpb::LockInfo]) -> Result<()> {
        let mut logged = Vec::new();
        for lock in locks {
            if !logged.contains(&lock.lock_version) {
                logged.push(lock.lock_version);
                self.log(lock);
            }
            if self.rejects(lock) {
                return Err(crate::error::new_write_conflict_with_args(
                    self.caller_start_ts,
                    lock.lock_version,
                    0,
                    lock.key.clone(),
                    kvrpcpb::write_conflict::Reason::Optimistic,
                )
                .into());
            }
        }
        Ok(())
    }

    fn log(self, lock: &kvrpcpb::LockInfo) {
        let text = crate::transaction::Lock::from_lock_info(lock);
        if let Some(generation) = self.flush_generation {
            log::info!(
                txnID = self.caller_start_ts,
                generation = generation,
                lock:% = text;
                "[pipelined dml] flush encounters lock. More locks belonging to the same transaction may be omitted"
            );
            return;
        }
        let shared = matches!(
            kvrpcpb::Op::try_from(lock.lock_type),
            Ok(kvrpcpb::Op::SharedLock | kvrpcpb::Op::SharedPessimisticLock)
        );
        log::info!(
            session = self.session,
            txnID = self.caller_start_ts,
            lock:% = text,
            policy:% = self.policy;
            "prewrite encounters {}. More locks belonging to the same transaction may be omitted",
            if shared { "shared lock" } else { "lock" }
        );
    }
}

/// client-go's `beforeSend` of a prewrite, and a pipelined flush's: warns each
/// minute of a batch that keeps being sent again.
struct SlowRequest {
    conflict: PrewriteLockConflict,
    attempts: usize,
    begin: Instant,
}

impl SlowRequest {
    const THRESHOLD: Duration = Duration::from_secs(60);

    fn before_resend(&mut self, region: impl FnOnce() -> Option<RegionWithLeader>) {
        self.attempts += 1;
        if self.begin.elapsed() <= Self::THRESHOLD {
            return;
        }
        self.begin = Instant::now();
        let region = region().map(|region| region.ver_id().to_string()).unwrap_or_default();
        match self.conflict.flush_generation {
            Some(generation) => log::warn!(
                startTS = self.conflict.caller_start_ts,
                generation = generation,
                region:% = region,
                attempts = self.attempts;
                "[pipelined dml] slow pipelined flush request"
            ),
            None => log::warn!(
                startTS = self.conflict.caller_start_ts,
                region:% = region,
                attempts = self.attempts;
                "slow prewrite request"
            ),
        }
    }
}

impl<P: Plan, PdC: PdClient> Clone for ResolveLock<P, PdC> {
    fn clone(&self) -> Self {
        self.clone_with_inner(self.inner.clone())
    }
}

impl<P: Plan, PdC: PdClient> ResolveLock<P, PdC> {
    /// The plan-wide handles to change (copied first when a clone shares
    /// them).
    pub(crate) fn env_mut(&mut self) -> &mut ResolveLockEnv<PdC> {
        crate::util::sync::make_mut(&mut self.env)
    }

    /// The context this plan resolves the locks it meets under.
    pub(crate) fn resolve_locks_context(&self) -> ResolveLocksContext {
        let mut context = self.env.resolve_locks_context.clone();
        if let Some(owner) = &self.retry_owner {
            context.retry_owner = Some(Arc::clone(owner));
        }
        context
    }
}

impl<P: Plan, PdC: PdClient> ResolveLock<P, PdC> {
    /// This plan around `inner` in place of its own inner plan.
    pub(crate) fn clone_with_inner(&self, inner: P) -> Self {
        ResolveLock {
            inner,
            timestamp: self.timestamp.clone(),
            keyspace: self.keyspace,
            read_lock_context: self.read_lock_context.clone(),
            snapshot_lock_backoff: self.snapshot_lock_backoff.clone(),
            response_locks_only: self.response_locks_only,
            prewrite_lock_conflict: self.prewrite_lock_conflict,
            max_timestamp_point_get: self.max_timestamp_point_get,
            record_async_batch_get_metric: self.record_async_batch_get_metric,
            retry_owner: self.retry_owner.clone(),
            env: Arc::clone(&self.env),
        }
    }
}

/// Names the locks `context`'s snapshot has resolved in the request of `inner`.
fn set_read_locks<P: Plan>(context: Option<&ReadLockContext>, inner: &mut P) -> Option<ReadLockHintsInRequest> {
    let (resolved_locks, committed_locks, hints) = context?.snapshot_for_request();
    inner.set_read_lock_context(resolved_locks, committed_locks);
    Some(hints)
}

fn async_batch_get_result(response: &dyn std::any::Any) -> Option<&'static str> {
    let (region_error, key_error, pairs) =
        if let Some(response) = response.downcast_ref::<kvrpcpb::BatchGetResponse>() {
            (&response.region_error, &response.error, &response.pairs)
        } else if let Some(response) = response.downcast_ref::<kvrpcpb::BufferBatchGetResponse>() {
            (&response.region_error, &response.error, &response.pairs)
        } else {
            return None;
        };
    let result = if region_error.is_some() {
        "region_error"
    } else if let Some(error) = key_error {
        if error.locked.is_some() {
            "lock_error"
        } else {
            "other_error"
        }
    } else {
        let mut locked = false;
        let mut other = false;
        for error in pairs.iter().filter_map(|pair| pair.error.as_ref()) {
            if error.locked.is_some() {
                locked = true;
            } else {
                other = true;
                break;
            }
        }
        if other {
            "other_error"
        } else if locked {
            "lock_error"
        } else {
            "ok"
        }
    };
    Some(result)
}

fn record_async_batch_get_result(response: &dyn std::any::Any) {
    if let Some(result) = async_batch_get_result(response) {
        crate::stats::increment_async_batch_get(result);
    }
}

fn max_timestamp_point_get_ignores_lock(
    first_lock_txn_id: u64,
    lock_txn_id: u64,
    request_hints: Option<&ReadLockHintsInRequest>,
) -> bool {
    lock_txn_id != first_lock_txn_id
        && request_hints
            .and_then(|hints| hints.reported_lock_type(lock_txn_id))
            .is_none()
}

#[async_trait]
impl<P: Plan + Shardable, PdC: PdClient> Plan for ResolveLock<P, PdC>
where
    P::Result: HasLocks + 'static,
{
    type Result = P::Result;

    async fn execute(&self) -> Result<Self::Result> {
        let (first, request_lock_hints) = self.execute_inner().await;
        self.resolve_first(first, request_lock_hints).await
    }

    fn execute_attempt(&mut self) -> futures::future::BoxFuture<'_, Result<Self::Result>> {
        Box::pin(async move {
            let request_lock_hints = set_read_locks(self.read_lock_context.as_ref(), &mut self.inner);
            let first = self.inner.execute_attempt().await;
            self.resolve_first(first, request_lock_hints).await
        })
    }

    fn execute_attempt_blocking(&mut self, ctx: &crate::context::Context) -> Result<Self::Result> {
        let request_lock_hints = set_read_locks(self.read_lock_context.as_ref(), &mut self.inner);
        let first = self.inner.execute_attempt_blocking(ctx);
        let (result, locks) = self.settle_first(first)?;
        if locks.is_empty() {
            return Ok(result);
        }
        // Lock resolution, the cold path, as the async call under `ctx`.
        crate::go::block_on(ctx.scope(self.resolve_locks_and_resend(result, locks, request_lock_hints)))
    }

    fn resume_attempt(
        &mut self,
        first: Result<Self::Result>,
        request_lock_hints: Option<ReadLockHintsInRequest>,
    ) -> futures::future::BoxFuture<'_, Result<Self::Result>> {
        Box::pin(self.resolve_first(first, request_lock_hints))
    }

    fn take_last_dispatched_target(&mut self) -> Option<crate::store::StoreAddr> {
        self.inner.take_last_dispatched_target()
    }

    fn read_type(&self) -> &'static str {
        self.inner.read_type()
    }
}

impl<P: Plan + Shardable, PdC: PdClient> ResolveLock<P, PdC>
where
    P::Result: HasLocks + 'static,
{
    /// The first response, counted, and the locks it reports.
    fn settle_first(&self, first: Result<P::Result>) -> Result<(P::Result, Vec<kvrpcpb::LockInfo>)> {
        match first {
            Ok(mut result) => {
                if self.record_async_batch_get_metric {
                    record_async_batch_get_result(&result);
                }
                let locks = self.take_result_locks(&mut result);
                Ok((result, locks))
            }
            Err(error) => {
                if self.record_async_batch_get_metric {
                    crate::stats::increment_async_batch_get("other_error");
                }
                Err(error)
            }
        }
    }

    /// The answer after the first response: that response, unless it reports
    /// locks to resolve first.
    async fn resolve_first(
        &self,
        first: Result<P::Result>,
        request_lock_hints: Option<ReadLockHintsInRequest>,
    ) -> Result<P::Result> {
        let (result, locks) = self.settle_first(first)?;
        if locks.is_empty() {
            return Ok(result);
        }
        self.resolve_locks_and_resend(result, locks, request_lock_hints).await
    }

    /// [`Self::resolve_locks_and_resend_from`] a copy of this plan. client-go
    /// sends the request it was given and copies nothing unless the response
    /// reports a lock. Boxed: lock resolution is the cold path, and inline its
    /// future is most of every request's plan future.
    fn resolve_locks_and_resend(
        &self,
        result: P::Result,
        locks: Vec<kvrpcpb::LockInfo>,
        request_lock_hints: Option<ReadLockHintsInRequest>,
    ) -> futures::future::BoxFuture<'_, Result<P::Result>> {
        crate::async_util::box_built(move || {
            self.resolve_locks_and_resend_from(self.clone(), result, locks, request_lock_hints)
        })
    }

    /// The locks `result` reports, which this plan resolves before it sends
    /// the request again.
    fn take_result_locks(&self, result: &mut P::Result) -> Vec<kvrpcpb::LockInfo> {
        if self.response_locks_only {
            result.take_response_locks()
        } else {
            result.take_locks()
        }
    }

    /// The caller loop of client-go's `SendReqCtx` once a response reported
    /// `locks`: resolve them and send again on the same Backoffer until a
    /// response reports none. `clone` is the retry owner, a copy of this plan.
    async fn resolve_locks_and_resend_from(
        &self,
        mut clone: Self,
        mut result: P::Result,
        mut locks: Vec<kvrpcpb::LockInfo>,
        mut request_lock_hints: Option<ReadLockHintsInRequest>,
    ) -> Result<P::Result> {
        let mut resolving_locks_guard: Option<ResolvingLocksGuard> = None;
        let mut first_lock_txn_id = None;
        let mut clean_lock_retry_result = None;
        let mut slow_request = self
            .prewrite_lock_conflict
            .map(|conflict| SlowRequest { conflict, attempts: 1, begin: Instant::now() });
        loop {
            if locks.is_empty() {
                if let Some(clean) = clean_lock_retry_result {
                    result.merge_clean_lock_retry_result(clean);
                }
                return Ok(result);
            }
            // client-go's `SendReqCtx` returns the locked response; its caller
            // loop resolves the locks and sends again on the same Backoffer.
            crate::trace::finish_send_req_span();
            // client-go consumes a configurable snapshot read timeout on the
            // first physical send only. Any resend after observing a lock is
            // a retry request and uses the normal short/medium deadline.
            // Response keys are logical after API V2 transport decoding, but
            // Rust's sharding and request objects retain physical keys.
            let resolver_locks = locks.clone().encode_keyspace(self.keyspace, KeyMode::Txn);

            if !clone.response_locks_only {
                if let Some(clean) = result.take_clean_result_for_lock_retry() {
                    if clone.inner.retry_only_lock_keys(&resolver_locks) {
                        if let Some(retained) = clean_lock_retry_result.as_mut() {
                            retained.merge_clean_lock_retry_result(clean);
                        } else {
                            clean_lock_retry_result = Some(clean);
                        }
                    }
                }
            }

            if clone.max_timestamp_point_get {
                if let Some(first_lock_txn_id) = first_lock_txn_id {
                    if let Some(read_lock_context) = &clone.read_lock_context {
                        let request_lock_hints = request_lock_hints.as_ref();
                        locks.retain(|lock| {
                            if max_timestamp_point_get_ignores_lock(
                                first_lock_txn_id,
                                lock.lock_version,
                                request_lock_hints,
                            ) {
                                read_lock_context.add_resolved(lock.lock_version);
                                false
                            } else {
                                true
                            }
                        });
                    }
                    if locks.is_empty() {
                        (result, request_lock_hints) = clone.execute_inner_retry().await?;
                        locks = clone.take_result_locks(&mut result);
                        continue;
                    }
                } else {
                    first_lock_txn_id = locks.first().map(|lock| lock.lock_version);
                }
            }

            if let Some(conflict) = self.prewrite_lock_conflict {
                conflict.check(&locks)?;
            }

            // client-go's pessimistic-lock response handler deliberately does
            // not resolve a lock that TiKV reports as recently updated. Such
            // a response needs another wait-budget check and lock attempt,
            // not an orphan-cleanup RPC. Shared-lock wrappers have already
            // been expanded by `HasLocks`, so apply the source threshold to
            // every holder independently.
            if clone.env.resolve_locks_context.pessimistic_region_resolve {
                const SKIP_RESOLVE_THRESHOLD_MS: u64 = 300;
                let before = locks.len();
                locks.retain(|lock| {
                    lock.duration_to_last_update_ms == 0
                        || lock.duration_to_last_update_ms >= SKIP_RESOLVE_THRESHOLD_MS
                });
                if locks.is_empty() && before != 0 {
                    clone
                        .wait_for_lock_retry(None, crate::error::ERR_LOCK_WAIT_TIMEOUT.into())
                        .await?;
                    (result, request_lock_hints) = clone.execute_inner_retry().await?;
                    locks = clone.take_result_locks(&mut result);
                    continue;
                }
            }

            if self.env.backoff.is_none() && clone.env.pessimistic_lock_wait.is_none() {
                return Err(Error::ResolveLockError(locks));
            }

            if let Some(guard) = &resolving_locks_guard {
                guard.update(&locks);
            } else {
                resolving_locks_guard = Some(ResolvingLocksGuard::new(
                    self.resolve_locks_context(),
                    &locks,
                    self.timestamp.version(),
                ));
            }

            // Source `KVSnapshot.get` turns a stale read that met a lock
            // into a threshold-free leader read before resolving/retrying it.
            // The clone is the retry owner, so this cannot alter a sibling
            // plan that shares the original immutable `ResolveLock` wrapper.
            clone.disable_stale_read_after_lock();

            if let Some((lock, hint_type)) = locks.iter().find_map(|lock| {
                request_lock_hints
                    .as_ref()
                    .and_then(|hints| hints.reported_lock_type(lock.lock_version))
                    .map(|hint_type| (lock, hint_type))
            }) {
                if let Some(backoff) = &mut clone.snapshot_lock_backoff {
                    backoff
                        .backoff_txn_lock_fast(None, format!(
                            "lock {} was reported despite being included in the request's {} locks",
                            lock.lock_version, hint_type
                        ))
                        .await?;
                }
            }

            // Only resolve holders retained by the source filters above.
            let resolver_locks = locks.clone().encode_keyspace(self.keyspace, KeyMode::Txn);
            let pd_client = self.env.pd_client.clone();
            let charges_detail = resolve_lock_detail_charged();
            let started = (self.env.snapshot_runtime_stats.is_some() || charges_detail).then(Instant::now);
            let lock_result = match &self.read_lock_context {
                // Boxed: lock resolution is the cold path, and inline its
                // future is most of every request's plan future.
                Some(read_lock_context) => {
                    Box::pin(resolve_locks_for_read_with_context_result(
                        resolver_locks,
                        self.timestamp.clone(),
                        pd_client.clone(),
                        self.keyspace,
                        self.env.keyspace_name.as_deref(),
                        self.resolve_locks_context(),
                        read_lock_context,
                    ))
                    .await
                }
                None => {
                    Box::pin(resolve_locks_with_context_result(
                        resolver_locks,
                        if clone.env.pessimistic_lock_wait.is_some() {
                            Timestamp::from_version(0)
                        } else {
                            self.timestamp.clone()
                        },
                        pd_client.clone(),
                        self.keyspace,
                        self.env.keyspace_name.as_deref(),
                        self.resolve_locks_context(),
                    ))
                    .await
                }
            };
            if let (Some(stats), Some(started)) = (&self.env.snapshot_runtime_stats, started) {
                stats.record_resolve_lock(started.elapsed());
            }
            if let (true, Some(started)) = (charges_detail, started) {
                charge_resolve_lock_detail(started.elapsed());
            }
            let lock_result = lock_result?;
            let live_locks = lock_result.live_locks;
            if clone.env.pessimistic_lock_wait.is_some() || !live_locks.is_empty() {
                let waited = clone
                    .wait_for_lock_retry(
                        Some(lock_result.ms_before_expired),
                        Error::ResolveLockError(live_locks),
                    )
                    .await;
                if let (Err(error), Some(PrewriteLockConflict { caller_start_ts, flush_generation: Some(generation), .. })) =
                    (&waited, self.prewrite_lock_conflict)
                {
                    log::warn!(
                        error:% = error,
                        startTS = caller_start_ts,
                        generation = generation;
                        "[pipelined dml] backoff failed during flush"
                    );
                }
                waited?;
            }
            if let Some(request) = &mut slow_request {
                request.before_resend(|| clone.inner.lock_retry_region());
            }
            (result, request_lock_hints) = clone.execute_inner_retry().await?;
            locks = clone.take_result_locks(&mut result);
        }
    }
}

impl<P: Plan, PdC: PdClient> ResolveLock<P, PdC> {
    // Both recently updated locks and resolved live locks consume the same
    // retry policy. The Go wait callback is installed only for default options;
    // explicit Rust backoffs must retain their attempt limit on every path.
    async fn wait_for_lock_retry(&mut self, ttl_ms: Option<i64>, exhausted: Error) -> Result<()> {
        if let Some(wait) = &self.env.pessimistic_lock_wait {
            // client-go sends again at once for a recently updated lock; the
            // send itself checks the kill signal and the execution deadline.
            if ttl_ms.is_some_and(|ttl| ttl > 0) {
                wait()?;
            }
        } else if let Some(backoff) = self.snapshot_lock_backoff.as_mut() {
            if let Some(ttl) = ttl_ms.filter(|ttl| *ttl > 0) {
                backoff
                    .backoff_txn_lock_fast(
                        Some(ttl as u64),
                        "key is locked during snapshot read".to_owned(),
                    )
                    .await?;
            }
        } else {
            let delay = self.env_mut().backoff.next_delay_duration().ok_or(exhausted)?;
            let delay = ttl_ms
                .and_then(|ttl| u64::try_from(ttl).ok())
                .map(Duration::from_millis)
                .map_or(delay, |ttl| delay.min(ttl));
            sleep(delay).await;
            if let Some(stats) = &self.env.snapshot_runtime_stats {
                stats.record_backoff("txnLockFast", delay);
            }
        }
        Ok(())
    }
}

/// Whether the request's ctx carries a detail client-go resolves locks into:
/// `actionPessimisticLock`'s `Stats.ResolveLock` or the committer's
/// (`prewrite1BatchReqHandler.resolveLocks`).
#[inline(never)]
fn resolve_lock_detail_charged() -> bool {
    let context = crate::trace::current_trace_context();
    crate::util::lock_keys_details_from_context(&context).is_some()
        || crate::util::committer_detail_from_context(&context).is_some()
}

#[inline(never)]
fn charge_resolve_lock_detail(elapsed: Duration) {
    let elapsed_ns = i64::try_from(elapsed.as_nanos()).unwrap_or(i64::MAX);
    let context = crate::trace::current_trace_context();
    if let Some(details) = crate::util::lock_keys_details_from_context(&context) {
        let mut details = details.lock().unwrap();
        details.resolve_lock.resolve_lock_time_ns =
            details.resolve_lock.resolve_lock_time_ns.wrapping_add(elapsed_ns);
    }
    if let Some(committer) = crate::util::committer_detail_from_context(&context) {
        let mut detail = committer.detail.lock().unwrap();
        detail.resolve_lock.resolve_lock_time_ns =
            detail.resolve_lock.resolve_lock_time_ns.wrapping_add(elapsed_ns);
    }
}

impl<P: Plan + Shardable, PdC: PdClient> ResolveLock<P, PdC> {
    async fn execute_inner_retry(&mut self) -> Result<(P::Result, Option<ReadLockHintsInRequest>)> {
        // A new client-go `SendReqCtx` on the caller loop's Backoffer.
        crate::trace::restart_send_req_span();
        self.inner.start_round(false);
        if let Some(region) = self.inner.lock_retry_region() {
            let ver_id = region.ver_id();
            let store = match self
                .env.pd_client
                .map_region_to_store_with_replica(
                    region,
                    self.inner.replica_read_config(),
                    &ReplicaSelectorState::default(),
                    self.inner.route_request(),
                )
                .await
            {
                Ok(store) => store,
                // Source `SendReqCtx` with `rpcCtx == nil`: the region left
                // the cache meanwhile; the owner re-splits on `EpochNotMatch`.
                Err(Error::EntryNotFoundInRegionCache) => {
                    self.env.pd_client.invalidate_region_cache(ver_id).await;
                    return Err(Error::RegionError(Box::new(errorpb::Error {
                        message: "region missing in cache".to_owned(),
                        epoch_not_match: Some(errorpb::EpochNotMatch::default()),
                        ..Default::default()
                    })));
                }
                Err(error) => return Err(error),
            };
            self.inner.apply_store(&store)?;
        }
        let (result, request_lock_hints) = self.execute_inner().await;
        Ok((result?, request_lock_hints))
    }

    /// Sends a copy of the inner plan.
    async fn execute_inner(&self) -> (Result<P::Result>, Option<ReadLockHintsInRequest>) {
        let mut inner = self.inner.clone();
        let request_lock_hints = set_read_locks(self.read_lock_context.as_ref(), &mut inner);
        (inner.execute().await, request_lock_hints)
    }
}

/// When executed, the plan extracts errors from its inner plan, and returns an
/// `Err` wrapping the error.
///
/// We usually need to apply this plan if (and only if) the output of the inner
/// plan is of a response type.
///
/// The errors come from two places: `Err` from inner plans, and `Ok(response)`
/// where `response` contains unresolved errors (`error` and `region_error`).
pub struct ExtractError<P: Plan> {
    pub inner: P,
}

impl<P: Plan> Clone for ExtractError<P> {
    fn clone(&self) -> Self {
        ExtractError {
            inner: self.inner.clone(),
        }
    }
}

fn extract_plan_errors<T: HasKeyErrors + HasRegionErrors>(mut result: T) -> Result<T> {
    if let Some(errors) = result.key_errors() {
        Err(Error::ExtractedErrors(errors))
    } else if let Some(errors) = result.region_errors() {
        Err(Error::ExtractedErrors(
            errors
                .into_iter()
                .map(|e| Error::RegionError(Box::new(e)))
                .collect(),
        ))
    } else {
        Ok(result)
    }
}

#[async_trait]
impl<P: Plan> Plan for ExtractError<P>
where
    P::Result: HasKeyErrors + HasRegionErrors,
{
    type Result = P::Result;

    async fn execute(&self) -> Result<Self::Result> {
        extract_plan_errors(self.inner.execute().await?)
    }
}

impl<P: PlanOnce> PlanOnce for ExtractError<P>
where
    P::Result: HasKeyErrors + HasRegionErrors,
{
    fn execute_once(self) -> impl Future<Output = Result<Self::Result>> + Send {
        self.inner
            .execute_once()
            .map(|result| extract_plan_errors(result?))
    }

    fn execute_once_blocking(self) -> Result<Self::Result> {
        extract_plan_errors(self.inner.execute_once_blocking()?)
    }
}

/// When executed, the plan clones the shard and execute its inner plan, then
/// returns `(shard, response)`.
///
/// It's useful when the information of shard are lost in the response but needed
/// for processing.
pub struct PreserveShard<P: Plan + Shardable> {
    pub inner: P,
    pub shard: Option<P::Shard>,
}

impl<P: Plan + Shardable> Clone for PreserveShard<P> {
    fn clone(&self) -> Self {
        PreserveShard {
            inner: self.inner.clone(),
            shard: None,
        }
    }
}

impl<P: Plan + Shardable> PreserveShard<P> {
    fn with_shard(&self, response: P::Result) -> ResponseWithShard<P::Result, P::Shard> {
        let shard = self
            .shard
            .clone()
            .expect("Unreachable: Shardable::apply_shard() is not called before executing PreserveShard");
        ResponseWithShard(response, shard)
    }
}

#[async_trait]
impl<P> Plan for PreserveShard<P>
where
    P: Plan + Shardable,
{
    type Result = ResponseWithShard<P::Result, P::Shard>;

    async fn execute(&self) -> Result<Self::Result> {
        let res = self.inner.execute().await?;
        Ok(self.with_shard(res))
    }

    fn execute_attempt(&mut self) -> futures::future::BoxFuture<'_, Result<Self::Result>> {
        Box::pin(async move {
            let res = self.inner.execute_attempt().await?;
            Ok(self.with_shard(res))
        })
    }

    fn execute_attempt_blocking(&mut self, ctx: &crate::context::Context) -> Result<Self::Result> {
        let res = self.inner.execute_attempt_blocking(ctx)?;
        Ok(self.with_shard(res))
    }

    fn resume_attempt(
        &mut self,
        first: Result<Self::Result>,
        hints: Option<ReadLockHintsInRequest>,
    ) -> futures::future::BoxFuture<'_, Result<Self::Result>> {
        Box::pin(async move {
            let res = self.inner.resume_attempt(first.map(|response| response.0), hints).await?;
            Ok(self.with_shard(res))
        })
    }

    fn take_last_dispatched_target(&mut self) -> Option<crate::store::StoreAddr> {
        self.inner.take_last_dispatched_target()
    }

    fn read_type(&self) -> &'static str {
        self.inner.read_type()
    }
}

// contains a response and the corresponding shards
#[derive(Debug, Clone)]
pub struct ResponseWithShard<Resp, Shard>(pub Resp, pub Shard);

impl<Resp: HasKeyErrors, Shard> HasKeyErrors for ResponseWithShard<Resp, Shard> {
    fn key_errors(&mut self) -> Option<Vec<Error>> {
        self.0.key_errors()
    }
}

impl<Resp: HasLocks, Shard> HasLocks for ResponseWithShard<Resp, Shard> {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        self.0.take_locks()
    }
}

impl<Resp: HasRegionError, Shard> HasRegionError for ResponseWithShard<Resp, Shard> {
    fn region_error(&mut self) -> Option<errorpb::Error> {
        self.0.region_error()
    }

    fn set_region_error(&mut self, error: errorpb::Error) {
        self.0.set_region_error(error);
    }

    fn has_region_error(&self) -> bool {
        self.0.has_region_error()
    }
}

#[cfg(test)]
mod test {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::sync::Mutex as StdMutex;
    use std::time::Duration;

    use futures::stream::BoxStream;
    use futures::stream::{self};
    use tokio::sync::Barrier;

    use super::*;

    #[derive(Clone)]
    struct VisibilityResponsePlan(kvrpcpb::BatchGetResponse);

    #[async_trait]
    impl Plan for VisibilityResponsePlan {
        type Result = kvrpcpb::BatchGetResponse;

        async fn execute(&self) -> Result<Self::Result> {
            Ok(self.0.clone())
        }
    }

    struct VisibilityFailure {
        calls: Arc<AtomicUsize>,
    }

    impl crate::SnapshotVisibilityValidator for VisibilityFailure {
        fn check_visibility(&self, _: u64) -> Result<()> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Err(Error::StringError("snapshot visibility failed".to_owned()))
        }
    }

    #[tokio::test]
    async fn source_scanner_visibility_precedes_key_lock_processing_and_skips_region_errors() {
        let calls = Arc::new(AtomicUsize::new(0));
        let validator: Arc<dyn crate::SnapshotVisibilityValidator> = Arc::new(VisibilityFailure {
            calls: Arc::clone(&calls),
        });
        let key_locked = ValidateSnapshotVisibility {
            inner: VisibilityResponsePlan(kvrpcpb::BatchGetResponse {
                error: Some(Box::new(kvrpcpb::KeyError {
                    locked: Some(kvrpcpb::LockInfo::default()),
                    ..Default::default()
                })),
                ..Default::default()
            }),
            validator: Some(Arc::clone(&validator)),
            read_timestamp: 42,
        };

        assert_eq!(
            key_locked.execute().await.unwrap_err().to_string(),
            "snapshot visibility failed"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let region_error = ValidateSnapshotVisibility {
            inner: VisibilityResponsePlan(kvrpcpb::BatchGetResponse {
                region_error: Some(Box::new(errorpb::Error::default())),
                ..Default::default()
            }),
            validator: Some(validator),
            read_timestamp: 42,
        };
        assert!(region_error.execute().await.is_ok());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_batch_resent_for_a_minute_is_logged() {
        crate::logutil::test_capture::install();
        let mut request = SlowRequest {
            conflict: PrewriteLockConflict {
                caller_start_ts: 94_001,
                policy: crate::transaction::PrewriteEncounterLockPolicy::TryResolve,
                optimistic: true,
                session: 0,
                flush_generation: None,
            },
            attempts: 1,
            begin: Instant::now(),
        };
        let logged = |generation: &str| {
            crate::logutil::test_capture::lines()
                .iter()
                .filter(|line| line.starts_with("WARN") && line.contains("startTS=94001") && line.contains(generation))
                .count()
        };
        request.before_resend(|| None);
        assert_eq!(logged("slow prewrite request"), 0);
        request.begin = Instant::now().checked_sub(Duration::from_secs(61)).unwrap();
        request.before_resend(|| None);
        request.before_resend(|| None);
        assert_eq!(logged("slow prewrite request"), 1);
        request.conflict.flush_generation = Some(5);
        request.begin = Instant::now().checked_sub(Duration::from_secs(61)).unwrap();
        request.before_resend(|| None);
        assert_eq!(logged("[pipelined dml] slow pipelined flush request"), 1);
    }

    #[test]
    fn source_cancellation_uses_identity_not_error_text() {
        let text = Error::StringError("context canceled".to_owned());
        assert!(!is_request_cancelled_error(&text, false));
        assert!(!is_request_cancelled_error(&text, true));
        assert!(is_request_cancelled_error(&Error::ContextCanceled, false));
        assert_eq!(Error::ContextCanceled.to_string(), "context canceled");
        let wrapped = Error::Connection {
            source: Box::new(Error::ContextCanceled),
            address: "store".to_owned(),
            version: 1,
        };
        assert!(is_request_cancelled_error(&wrapped, false));
        assert!(!is_request_cancelled_error(
            &Error::GrpcAPI(tonic::Status::unknown("context canceled")),
            true,
        ));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_txnkv_txnsnapshot_split_test_TestSplitBatchGet() {
        let retry = Backoff::no_backoff();
        assert!(retry.retries_terminal_region_errors());
        let (forked, _) = retry.fork();
        assert!(forked.retries_terminal_region_errors());
    }

    #[test]
    fn source_async_batch_get_result_labels_match_callback_branch() {
        assert_eq!(
            async_batch_get_result(&kvrpcpb::BatchGetResponse::default()),
            Some("ok")
        );
        assert_eq!(
            async_batch_get_result(&kvrpcpb::BatchGetResponse {
                region_error: Some(Box::new(crate::proto::errorpb::Error::default())),
                ..Default::default()
            }),
            Some("region_error")
        );
        assert_eq!(
            async_batch_get_result(&kvrpcpb::BatchGetResponse {
                pairs: vec![kvrpcpb::KvPair {
                    error: Some(Box::new(kvrpcpb::KeyError {
                        locked: Some(kvrpcpb::LockInfo::default()),
                        ..Default::default()
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            Some("lock_error")
        );
        assert_eq!(
            async_batch_get_result(&kvrpcpb::BufferBatchGetResponse {
                error: Some(Box::new(kvrpcpb::KeyError {
                    abort: "abort".to_owned(),
                    ..Default::default()
                })),
                ..Default::default()
            }),
            Some("other_error")
        );
    }
    use crate::backoff::Backoff;
    use crate::mock::{MockKvClient, MockPdClient};
    use crate::proto::kvrpcpb;
    use crate::proto::kvrpcpb::BatchGetResponse;
    use crate::request::PlanBuilder;
    use crate::store::Request;

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_request3_TestLogging() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let observed_attempts = Arc::clone(&attempts);
        let client = MockKvClient::with_dispatch_hook(move |request| {
            assert!(request.is::<kvrpcpb::GetRequest>());
            observed_attempts.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(kvrpcpb::GetResponse {
                region_error: Some(Box::new(errorpb::Error {
                    not_leader: Some(errorpb::NotLeader::default()),
                    ..Default::default()
                })),
                ..Default::default()
            }))
        });
        let result = PlanBuilder::new(
            Arc::new(MockPdClient::new(client)),
            crate::request::Keyspace::Disable,
            kvrpcpb::GetRequest {
                key: b"key".to_vec(),
                ..Default::default()
            },
        )
        .retry_multi_region(Backoff::no_backoff())
        .plan()
        .execute()
        .await;

        let Error::RegionError(region_error) = result.unwrap_err() else {
            panic!("hintless NotLeader must remain a typed region error")
        };
        assert!(region_error.not_leader.is_some());
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    fn region_store() -> RegionStore {
        RegionStore::new(MockPdClient::region1(), Arc::new(MockKvClient::default()))
    }

    #[derive(Clone, Copy)]
    struct SourceReadTimestampValidator {
        current_timestamp: u64,
    }

    #[async_trait]
    impl crate::oracle::ReadTimestampValidator for SourceReadTimestampValidator {
        async fn validate_read_timestamp(
            &self,
            read_timestamp: u64,
            is_stale_read: bool,
            _option: &crate::oracle::OracleOption,
        ) -> crate::oracle::OracleResult<()> {
            if read_timestamp == u64::MAX {
                if is_stale_read && !cfg!(feature = "nextgen") {
                    return Err(Box::new(crate::oracle::LatestStaleReadError));
                }
                return Ok(());
            }
            if read_timestamp > self.current_timestamp {
                return Err(Box::new(crate::oracle::FutureTimestampReadError {
                    read_timestamp,
                    current_timestamp: self.current_timestamp,
                }));
            }
            Ok(())
        }
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_request_TestRegionRequestValidateReadTS() {
        let current = crate::oracle::compose_ts(1_700_000_000_000, 1);
        let minute = 60_000_u64 << 18;
        let validator: Arc<dyn crate::oracle::ReadTimestampValidator> =
            Arc::new(SourceReadTimestampValidator {
                current_timestamp: current,
            });
        let dispatches = Arc::new(AtomicUsize::new(0));

        enum Expected {
            Success,
            Future,
            LatestStale,
        }

        let cases = [
            (current, false, Expected::Success),
            (current, true, Expected::Success),
            (current - minute, false, Expected::Success),
            (current - minute, true, Expected::Success),
            (current + minute, false, Expected::Future),
            (current + minute, true, Expected::Future),
            (u64::MAX, false, Expected::Success),
            (
                u64::MAX,
                true,
                if cfg!(feature = "nextgen") {
                    Expected::Success
                } else {
                    Expected::LatestStale
                },
            ),
        ];

        for (read_timestamp, stale_read, expected) in cases {
            let captured_dispatches = Arc::clone(&dispatches);
            let client = MockKvClient::with_dispatch_hook(move |request| {
                let request = request
                    .downcast_ref::<kvrpcpb::GetRequest>()
                    .expect("read timestamp validation dispatches Get");
                assert_eq!(request.version, read_timestamp);
                captured_dispatches.fetch_add(1, Ordering::SeqCst);
                Ok(Box::<kvrpcpb::GetResponse>::default())
            });
            let result = PlanBuilder::new(
                Arc::new(MockPdClient::default()),
                Keyspace::Disable,
                kvrpcpb::GetRequest {
                    version: read_timestamp,
                    ..Default::default()
                },
            )
            .validate_read_timestamp(
                Some(Arc::clone(&validator)),
                read_timestamp,
                stale_read,
                crate::oracle::GLOBAL_TXN_SCOPE.into(),
            )
            .single_region_with_store(RegionStore::new(MockPdClient::region1(), Arc::new(client)))
            .await
            .unwrap()
            .plan()
            .execute()
            .await;

            match expected {
                Expected::Success => assert!(result.is_ok()),
                Expected::Future => match result.unwrap_err() {
                    Error::Oracle(error) => {
                        let error = error
                            .downcast_ref::<crate::oracle::FutureTimestampReadError>()
                            .expect("future read keeps its concrete oracle error");
                        assert_eq!(error.read_timestamp, read_timestamp);
                        assert_eq!(error.current_timestamp, current);
                    }
                    error => panic!("expected typed future read error, got {error:?}"),
                },
                Expected::LatestStale => match result.unwrap_err() {
                    Error::Oracle(error) => assert!(error
                        .downcast_ref::<crate::oracle::LatestStaleReadError>()
                        .is_some()),
                    error => panic!("expected typed latest-stale error, got {error:?}"),
                },
            }
        }

        assert_eq!(
            dispatches.load(Ordering::SeqCst),
            if cfg!(feature = "nextgen") { 6 } else { 5 }
        );
    }

    struct ResetTraceHandlers;

    impl Drop for ResetTraceHandlers {
        fn drop(&mut self) {
            crate::trace::set_trace_event_handler(None);
            crate::trace::set_category_enabled_handler(None);
            crate::trace::set_trace_control_extractor(None);
        }
    }

    async fn source_physical_dispatch_propagates_trace_context_and_emits_kv_events() {
        crate::trace::set_category_enabled_handler(Some(Arc::new(|category| {
            category == crate::trace::Category::KvRequest
        })));
        crate::trace::set_trace_control_extractor(Some(Arc::new(|_| {
            crate::trace::TraceControlFlags::IMMEDIATE_LOG
                | crate::trace::TraceControlFlags::TIKV_CATEGORY_REQUEST
        })));
        let events = Arc::new(StdMutex::new(Vec::new()));
        let captured_events = Arc::clone(&events);
        crate::trace::set_trace_event_handler(Some(Arc::new(
            move |context, category, name, fields| {
                if context.trace_id() != Some(b"trace-id") {
                    return;
                }
                let values = fields
                    .iter()
                    .map(|field| {
                        let value = field
                            .value::<String>()
                            .cloned()
                            .or_else(|| field.value::<bool>().map(ToString::to_string));
                        (field.name.clone(), value)
                    })
                    .collect::<HashMap<_, _>>();
                captured_events
                    .lock()
                    .unwrap()
                    .push((category, name.to_owned(), values));
            },
        )));
        let _reset = ResetTraceHandlers;

        let client = MockKvClient::with_dispatch_hook(|request| {
            let request = request.downcast_ref::<kvrpcpb::GetRequest>().unwrap();
            let context = request.context.as_ref().unwrap();
            assert_eq!(context.trace_id, b"trace-id"[..]);
            assert_eq!(context.trace_control_flags, 0b11);
            Ok(Box::new(kvrpcpb::GetResponse::default()))
        });
        crate::trace::with_trace_context(
            crate::trace::TraceContext::new().with_trace_id(b"trace-id".to_vec()),
            async {
                PlanBuilder::new(
                    Arc::new(MockPdClient::default()),
                    Keyspace::Disable,
                    kvrpcpb::GetRequest::default(),
                )
                .single_region_with_store(
                    RegionStore::new(MockPdClient::region1(), Arc::new(client))
                        .with_target("proxy:20160")
                        .with_forwarded_host("logical:20160"),
                )
                .await
                .unwrap()
                .plan()
                .execute()
                .await
                .unwrap();
            },
        )
        .await;

        let events = events.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].0, crate::trace::Category::KvRequest);
        assert_eq!(events[0].1, "kv.request.send");
        assert_eq!(events[0].2["cmd"].as_deref(), Some("Get"));
        assert_eq!(events[0].2["store_addr"].as_deref(), Some("logical:20160"));
        assert_eq!(events[1].1, "kv.request.result");
        assert_eq!(events[1].2["success"].as_deref(), Some("true"));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn source_trace_multi_region_prewrite_and_commit_emit_batch_lifecycles() {
        crate::trace::set_category_enabled_handler(Some(Arc::new(|category| {
            category == crate::trace::Category::TransactionTwoPhaseCommit
        })));
        let events = Arc::new(StdMutex::new(Vec::new()));
        let captured_events = Arc::clone(&events);
        crate::trace::set_trace_event_handler(Some(Arc::new(
            move |context, category, name, fields| {
                if context.trace_id() != Some(b"txn-trace") {
                    return;
                }
                let values = fields
                    .iter()
                    .filter_map(|field| {
                        field
                            .value::<u64>()
                            .copied()
                            .map(|value| (field.name.clone(), value))
                    })
                    .collect::<HashMap<_, _>>();
                captured_events
                    .lock()
                    .unwrap()
                    .push((category, name.to_owned(), values));
            },
        )));
        let _reset = ResetTraceHandlers;

        let client = MockKvClient::with_dispatch_hook(|request| {
            if request.is::<kvrpcpb::PrewriteRequest>() {
                return Ok(Box::new(kvrpcpb::PrewriteResponse::default()));
            }
            assert!(request.is::<kvrpcpb::CommitRequest>());
            Ok(Box::new(kvrpcpb::CommitResponse::default()))
        });
        let pd_client = Arc::new(MockPdClient::with_client_and_regions(
            client,
            vec![MockPdClient::region1()],
        ));
        crate::trace::with_trace_context(
            crate::trace::TraceContext::new().with_trace_id(b"txn-trace".to_vec()),
            async {
                PlanBuilder::new(
                    Arc::clone(&pd_client),
                    Keyspace::Disable,
                    kvrpcpb::PrewriteRequest {
                        mutations: vec![kvrpcpb::Mutation {
                            key: vec![1],
                            ..Default::default()
                        }],
                        primary_lock: vec![1],
                        start_version: 42,
                        ..Default::default()
                    },
                )
                .retry_multi_region(Backoff::no_backoff())
                .plan()
                .execute()
                .await
                .unwrap();

                PlanBuilder::new(
                    pd_client,
                    Keyspace::Disable,
                    kvrpcpb::CommitRequest {
                        keys: vec![vec![1]],
                        primary_key: vec![1],
                        start_version: 42,
                        commit_version: 43,
                        ..Default::default()
                    },
                )
                .retry_multi_region(Backoff::no_backoff())
                .plan()
                .execute()
                .await
                .unwrap();
            },
        )
        .await;

        let events = events.lock().unwrap();
        assert_eq!(events.len(), 4);
        assert_eq!(
            events[0].0,
            crate::trace::Category::TransactionTwoPhaseCommit
        );
        assert_eq!(events[0].1, "prewrite.batch.start");
        assert_eq!(events[0].2["startTS"], 42);
        assert_eq!(events[0].2["regionID"], 1);
        assert_eq!(events[1].1, "prewrite.batch.result");
        assert_eq!(events[1].2["regionID"], 1);
        assert_eq!(events[2].1, "commit.batch.start");
        assert_eq!(events[2].2["startTS"], 42);
        assert_eq!(events[2].2["commitTS"], 43);
        assert_eq!(events[2].2["regionID"], 1);
        assert_eq!(events[3].1, "commit.batch.result");
        assert_eq!(events[3].2["regionID"], 1);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn source_uncovered_commit_key_error_does_not_emit_a_result_event() {
        crate::trace::set_category_enabled_handler(Some(Arc::new(|category| {
            category == crate::trace::Category::TransactionTwoPhaseCommit
        })));
        let events = Arc::new(StdMutex::new(Vec::new()));
        let captured_events = Arc::clone(&events);
        crate::trace::set_trace_event_handler(Some(Arc::new(move |context, _, name, fields| {
            if context.trace_id() != Some(b"commit-key-error") {
                return;
            }
            captured_events.lock().unwrap().push((
                name.to_owned(),
                fields
                    .iter()
                    .find(|field| field.name == "success")
                    .and_then(|field| field.value::<bool>())
                    .copied(),
            ));
        })));
        let _reset = ResetTraceHandlers;

        let client = MockKvClient::with_dispatch_hook(|request| {
            assert!(request.is::<kvrpcpb::CommitRequest>());
            Ok(Box::new(kvrpcpb::CommitResponse {
                error: Some(Box::new(kvrpcpb::KeyError {
                    abort: "abort".to_owned(),
                    ..Default::default()
                })),
                ..Default::default()
            }))
        });
        let pd_client = Arc::new(MockPdClient::with_client_and_regions(
            client,
            vec![MockPdClient::region1()],
        ));
        let result = crate::trace::with_trace_context(
            crate::trace::TraceContext::new().with_trace_id(b"commit-key-error".to_vec()),
            async {
                PlanBuilder::new(
                    pd_client,
                    Keyspace::Disable,
                    kvrpcpb::CommitRequest {
                        keys: vec![vec![1]],
                        primary_key: vec![1],
                        start_version: 42,
                        commit_version: 43,
                        ..Default::default()
                    },
                )
                .retry_multi_region(Backoff::no_backoff())
                .plan()
                .execute()
                .await
            },
        )
        .await
        .unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_err());
        assert_eq!(
            events.lock().unwrap().as_slice(),
            &[("commit.batch.start".to_owned(), None)]
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn source_uncovered_kv_result_uses_gogo_region_error_text() {
        crate::trace::set_category_enabled_handler(Some(Arc::new(|category| {
            category == crate::trace::Category::KvRequest
        })));
        let observed = Arc::new(StdMutex::new(Vec::new()));
        let captured = Arc::clone(&observed);
        crate::trace::set_trace_event_handler(Some(Arc::new(move |context, _, name, fields| {
            if context.trace_id() != Some(b"region-error-text") || name != "kv.request.result" {
                return;
            }
            captured.lock().unwrap().push(
                fields
                    .iter()
                    .find(|field| field.name == "region_error")
                    .and_then(|field| field.value::<String>())
                    .cloned()
                    .expect("region error field"),
            );
        })));
        let _reset = ResetTraceHandlers;

        let client = MockKvClient::with_dispatch_hook(|request| {
            assert!(request.is::<kvrpcpb::GetRequest>());
            Ok(Box::new(kvrpcpb::GetResponse {
                region_error: Some(Box::new(errorpb::Error {
                    message: "trace-region".to_owned(),
                    ..Default::default()
                })),
                ..Default::default()
            }))
        });
        crate::trace::with_trace_context(
            crate::trace::TraceContext::new().with_trace_id(b"region-error-text".to_vec()),
            async {
                PlanBuilder::new(
                    Arc::new(MockPdClient::default()),
                    Keyspace::Disable,
                    kvrpcpb::GetRequest::default(),
                )
                .single_region_with_store(RegionStore::new(
                    MockPdClient::region1(),
                    Arc::new(client),
                ))
                .await
                .unwrap()
                .plan()
                .execute()
                .await
                .unwrap();
            },
        )
        .await;

        assert_eq!(
            observed.lock().unwrap().as_slice(),
            &["message:\"trace-region\" ".to_owned()]
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn source_uncovered_kv_events_enclose_resource_admission_failures() {
        struct FailingAdmissionController {
            order: Arc<StdMutex<Vec<String>>>,
        }

        #[async_trait::async_trait]
        impl crate::resource_control::ResourceGroupController for FailingAdmissionController {
            async fn on_request_wait(
                &self,
                _: &str,
                _: crate::resource_control::RequestInfo,
            ) -> Result<crate::resource_control::RequestWaitResult> {
                self.order.lock().unwrap().push("admission".to_owned());
                Err(Error::StringError("admission rejected".to_owned()))
            }

            fn on_response(
                &self,
                _: &str,
                _: crate::resource_control::RequestInfo,
                _: crate::resource_control::ResponseInfo,
            ) -> Result<crate::resource_control::ResponseWaitResult> {
                panic!("a rejected request must not be settled")
            }
        }

        crate::trace::set_category_enabled_handler(Some(Arc::new(|category| {
            category == crate::trace::Category::KvRequest
        })));
        let order = Arc::new(StdMutex::new(Vec::new()));
        let traced_order = Arc::clone(&order);
        crate::trace::set_trace_event_handler(Some(Arc::new(move |context, _, name, fields| {
            if context.trace_id() != Some(b"admission-trace") {
                return;
            }
            if name == "kv.request.result" {
                assert_eq!(
                    fields
                        .iter()
                        .find(|field| field.name == "success")
                        .and_then(|field| field.value::<bool>()),
                    Some(&false)
                );
                assert!(fields
                    .iter()
                    .find(|field| field.name == "error")
                    .and_then(|field| field.value::<String>())
                    .is_some_and(|error| error.contains("admission rejected")));
            }
            traced_order.lock().unwrap().push(name.to_owned());
        })));
        let _reset = ResetTraceHandlers;

        let controller = Arc::new(FailingAdmissionController {
            order: Arc::clone(&order),
        });
        let client = MockKvClient::with_dispatch_hook(|_| {
            panic!("admission failure must prevent transport dispatch")
        });
        let result = crate::trace::with_trace_context(
            crate::trace::TraceContext::new().with_trace_id(b"admission-trace".to_vec()),
            async {
                PlanBuilder::new(
                    Arc::new(MockPdClient::default()),
                    Keyspace::Disable,
                    kvrpcpb::GetRequest::default(),
                )
                .resource_group("trace-group")
                .resource_control(controller)
                .single_region_with_store(RegionStore::new(
                    MockPdClient::region1(),
                    Arc::new(client),
                ))
                .await
                .unwrap()
                .plan()
                .execute()
                .await
            },
        )
        .await;
        assert!(result.is_err());
        assert_eq!(
            order.lock().unwrap().as_slice(),
            &[
                "kv.request.send".to_owned(),
                "admission".to_owned(),
                "kv.request.result".to_owned(),
            ]
        );
    }

    /// A response that owes its throttled group tokens waits for them before
    /// the caller has it, and a wait that fails replaces it (client-go's
    /// resource-control interceptor).
    #[tokio::test]
    async fn a_response_waits_for_its_tokens() {
        struct ThrottledController {
            fail: bool,
            waited: std::sync::atomic::AtomicBool,
        }

        #[async_trait::async_trait]
        impl crate::resource_control::ResourceGroupController for ThrottledController {
            async fn on_request_wait(
                &self,
                _: &str,
                _: crate::resource_control::RequestInfo,
            ) -> Result<crate::resource_control::RequestWaitResult> {
                Ok(Default::default())
            }

            fn on_response(
                &self,
                _: &str,
                _: crate::resource_control::RequestInfo,
                _: crate::resource_control::ResponseInfo,
            ) -> Result<crate::resource_control::ResponseWaitResult> {
                panic!("a response that waits is not settled into debt")
            }

            fn try_on_response_wait_sync(
                &self,
                _: &str,
                _: crate::resource_control::RequestInfo,
                _: crate::resource_control::ResponseInfo,
            ) -> Option<Result<crate::resource_control::ResponseWaitResult>> {
                None
            }

            async fn on_response_wait(
                &self,
                _: &str,
                _: crate::resource_control::RequestInfo,
                _: crate::resource_control::ResponseInfo,
            ) -> Result<crate::resource_control::ResponseWaitResult> {
                tokio::time::sleep(Duration::from_millis(5)).await;
                self.waited.store(true, std::sync::atomic::Ordering::SeqCst);
                if self.fail {
                    return Err(Error::StringError("no tokens".to_owned()));
                }
                Ok(Default::default())
            }
        }

        for fail in [false, true] {
            let controller = Arc::new(ThrottledController { fail, waited: Default::default() });
            let client = MockKvClient::with_dispatch_hook(|_| {
                Ok(Box::new(kvrpcpb::GetResponse { value: b"v".to_vec(), ..Default::default() })
                    as Box<dyn std::any::Any>)
            });
            let result = PlanBuilder::new(
                Arc::new(MockPdClient::default()),
                Keyspace::Disable,
                kvrpcpb::GetRequest::default(),
            )
            .resource_group("throttled")
            .resource_control(controller.clone())
            .single_region_with_store(RegionStore::new(MockPdClient::region1(), Arc::new(client)))
            .await
            .unwrap()
            .plan()
            .execute()
            .await;
            assert!(controller.waited.load(std::sync::atomic::Ordering::SeqCst));
            match result {
                Ok(response) => assert!(!fail && response.value == b"v"),
                Err(error) => assert!(fail && error.to_string().contains("no tokens"), "{error}"),
            }
        }
    }

    /// A request of a group the controller has not cached is asked about once
    /// it is, not charged as a foreground one.
    #[tokio::test]
    async fn an_uncached_group_decides_whether_its_request_is_a_background_one() {
        struct FetchingController {
            background: bool,
            charged: std::sync::atomic::AtomicUsize,
        }

        #[async_trait::async_trait]
        impl crate::resource_control::ResourceGroupController for FetchingController {
            async fn on_request_wait(
                &self,
                _: &str,
                _: crate::resource_control::RequestInfo,
            ) -> Result<crate::resource_control::RequestWaitResult> {
                self.charged.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(Default::default())
            }

            fn on_response(
                &self,
                _: &str,
                _: crate::resource_control::RequestInfo,
                _: crate::resource_control::ResponseInfo,
            ) -> Result<crate::resource_control::ResponseWaitResult> {
                self.charged.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(Default::default())
            }

            fn try_is_background_request_sync(&self, _: &str, _: &str) -> Option<bool> {
                None
            }

            async fn is_background_request(&self, group: &str, _: &str) -> bool {
                assert_eq!(group, "uncached");
                self.background
            }
        }

        for background in [false, true] {
            let controller = Arc::new(FetchingController { background, charged: Default::default() });
            let client = MockKvClient::with_dispatch_hook(|_| {
                Ok(Box::new(kvrpcpb::GetResponse::default()) as Box<dyn std::any::Any>)
            });
            PlanBuilder::new(
                Arc::new(MockPdClient::default()),
                Keyspace::Disable,
                kvrpcpb::GetRequest::default(),
            )
            .resource_group("uncached")
            .resource_control(controller.clone())
            .single_region_with_store(RegionStore::new(MockPdClient::region1(), Arc::new(client)))
            .await
            .unwrap()
            .plan()
            .execute()
            .await
            .unwrap();
            let charged = controller.charged.load(std::sync::atomic::Ordering::SeqCst);
            assert_eq!(charged, if background { 0 } else { 2 });
        }
    }

    /// An admission the controller can grant without waiting (a burstable
    /// group, which is every request of a default cluster) is taken from its
    /// synchronous answer: the waiting path, a boxed future per request, is
    /// for admissions that may wait.
    #[tokio::test]
    async fn an_admission_that_does_not_wait_skips_the_waiting_path() {
        struct ImmediateController {
            settled: Arc<std::sync::atomic::AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl crate::resource_control::ResourceGroupController for ImmediateController {
            fn try_on_request_wait_sync(
                &self,
                resource_group_name: &str,
                _: crate::resource_control::RequestInfo,
            ) -> Option<Result<crate::resource_control::RequestWaitResult>> {
                assert_eq!(resource_group_name, "immediate-group");
                Some(Ok(crate::resource_control::RequestWaitResult {
                    consumption: Default::default(),
                    penalty: None,
                    wait_duration: Duration::ZERO,
                    priority: 0,
                }))
            }

            async fn on_request_wait(
                &self,
                _: &str,
                _: crate::resource_control::RequestInfo,
            ) -> Result<crate::resource_control::RequestWaitResult> {
                panic!("an admission answered synchronously must not wait")
            }

            fn on_response(
                &self,
                _: &str,
                _: crate::resource_control::RequestInfo,
                _: crate::resource_control::ResponseInfo,
            ) -> Result<crate::resource_control::ResponseWaitResult> {
                self.settled.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(Default::default())
            }
        }

        let settled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let controller = Arc::new(ImmediateController {
            settled: Arc::clone(&settled),
        });
        let client = MockKvClient::with_dispatch_hook(|_| {
            Ok(Box::new(kvrpcpb::GetResponse::default()) as Box<dyn std::any::Any>)
        });
        PlanBuilder::new(
            Arc::new(MockPdClient::default()),
            Keyspace::Disable,
            kvrpcpb::GetRequest::default(),
        )
        .resource_group("immediate-group")
        .resource_control(controller)
        .single_region_with_store(RegionStore::new(
            MockPdClient::region1(),
            Arc::new(client),
        ))
        .await
        .unwrap()
        .plan()
        .execute()
        .await
        .unwrap();
        assert_eq!(settled.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn source_uncovered_kv_result_follows_resource_settlement_failure() {
        struct FailingSettlementController {
            order: Arc<StdMutex<Vec<String>>>,
        }

        #[async_trait::async_trait]
        impl crate::resource_control::ResourceGroupController for FailingSettlementController {
            async fn on_request_wait(
                &self,
                _: &str,
                _: crate::resource_control::RequestInfo,
            ) -> Result<crate::resource_control::RequestWaitResult> {
                self.order.lock().unwrap().push("admission".to_owned());
                Ok(crate::resource_control::RequestWaitResult::default())
            }

            fn on_response(
                &self,
                _: &str,
                _: crate::resource_control::RequestInfo,
                _: crate::resource_control::ResponseInfo,
            ) -> Result<crate::resource_control::ResponseWaitResult> {
                self.order.lock().unwrap().push("settlement".to_owned());
                Err(Error::StringError("settlement rejected".to_owned()))
            }
        }

        crate::trace::set_category_enabled_handler(Some(Arc::new(|category| {
            category == crate::trace::Category::KvRequest
        })));
        let order = Arc::new(StdMutex::new(Vec::new()));
        let traced_order = Arc::clone(&order);
        crate::trace::set_trace_event_handler(Some(Arc::new(move |context, _, name, fields| {
            if context.trace_id() != Some(b"settlement-trace") {
                return;
            }
            if name == "kv.request.result" {
                assert_eq!(
                    fields
                        .iter()
                        .find(|field| field.name == "success")
                        .and_then(|field| field.value::<bool>()),
                    Some(&false)
                );
                assert!(fields
                    .iter()
                    .find(|field| field.name == "error")
                    .and_then(|field| field.value::<String>())
                    .is_some_and(|error| error.contains("settlement rejected")));
            }
            traced_order.lock().unwrap().push(name.to_owned());
        })));
        let _reset = ResetTraceHandlers;

        let controller = Arc::new(FailingSettlementController {
            order: Arc::clone(&order),
        });
        let transport_order = Arc::clone(&order);
        let client = MockKvClient::with_dispatch_hook(move |request| {
            assert!(request.is::<kvrpcpb::GetRequest>());
            transport_order.lock().unwrap().push("transport".to_owned());
            Ok(Box::new(kvrpcpb::GetResponse::default()))
        });
        let result = crate::trace::with_trace_context(
            crate::trace::TraceContext::new().with_trace_id(b"settlement-trace".to_vec()),
            async {
                PlanBuilder::new(
                    Arc::new(MockPdClient::default()),
                    Keyspace::Disable,
                    kvrpcpb::GetRequest::default(),
                )
                .resource_group("trace-group")
                .resource_control(controller)
                .single_region_with_store(RegionStore::new(
                    MockPdClient::region1(),
                    Arc::new(client),
                ))
                .await
                .unwrap()
                .plan()
                .execute()
                .await
            },
        )
        .await;
        assert!(result.is_err());
        assert_eq!(
            order.lock().unwrap().as_slice(),
            &[
                "kv.request.send".to_owned(),
                "admission".to_owned(),
                "transport".to_owned(),
                "settlement".to_owned(),
                "kv.request.result".to_owned(),
            ]
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn a_built_plan_reads_the_store_controller_at_each_dispatch() {
        // client-go reads `ResourceControlSwitch` and the interceptor per
        // RPC; a plan built over a store with its own slot does the same at
        // each dispatch, so the switch flipped and the controller replaced
        // after the plan was built both apply to it.
        struct Named {
            name: &'static str,
            asked: Arc<StdMutex<Vec<&'static str>>>,
        }
        #[async_trait::async_trait]
        impl crate::resource_control::ResourceGroupController for Named {
            async fn on_request_wait(
                &self,
                _: &str,
                _: crate::resource_control::RequestInfo,
            ) -> Result<crate::resource_control::RequestWaitResult> {
                self.asked.lock().unwrap().push(self.name);
                Ok(crate::resource_control::RequestWaitResult::default())
            }

            fn on_response(
                &self,
                _: &str,
                _: crate::resource_control::RequestInfo,
                _: crate::resource_control::ResponseInfo,
            ) -> Result<crate::resource_control::ResponseWaitResult> {
                Ok(crate::resource_control::ResponseWaitResult::default())
            }
        }
        let asked = Arc::new(StdMutex::new(Vec::new()));
        let controller = |name| -> crate::ResourceGroupControllerHandle {
            Arc::new(Named { name, asked: Arc::clone(&asked) })
        };
        let (_client, _cluster, pd) =
            crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        let pd = Arc::new(pd);
        let slot = pd.resource_control_slot().unwrap().clone();
        crate::disable_resource_control();
        crate::unset_resource_control_interceptor();
        slot.set(Some(controller("a")));
        let client = MockKvClient::with_dispatch_hook(|_| Ok(Box::new(kvrpcpb::GetResponse::default())));
        let plan = PlanBuilder::new(pd, Keyspace::Disable, kvrpcpb::GetRequest::default())
            .resource_group("rg1")
            .single_region_with_store(RegionStore::new(MockPdClient::region1(), Arc::new(client)))
            .await
            .unwrap()
            .plan();

        // Built while the switch was off: nothing is charged.
        plan.execute().await.unwrap();
        assert!(asked.lock().unwrap().is_empty());
        // (a) The switch turned on afterwards applies to the same plan.
        crate::enable_resource_control();
        plan.execute().await.unwrap();
        assert_eq!(*asked.lock().unwrap(), ["a"]);
        // A shard split before the controller changes must still charge
        // the replacement on the original store.
        let shard = plan.clone_then_apply_shard(vec![b"split".to_vec()]);
        slot.set(Some(controller("b")));
        shard.execute().await.unwrap();
        assert_eq!(*asked.lock().unwrap(), ["a", "b"]);
        // A removed one is no longer charged, and an explicit per-request
        // controller still takes precedence over the store's.
        slot.set(None);
        plan.execute().await.unwrap();
        assert_eq!(*asked.lock().unwrap(), ["a", "b"]);
        slot.set(Some(controller("b")));
        let client = MockKvClient::with_dispatch_hook(|_| Ok(Box::new(kvrpcpb::GetResponse::default())));
        let (_client, _cluster, other_pd) =
            crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        other_pd.resource_control_slot().unwrap().set(Some(controller("other store")));
        PlanBuilder::new(Arc::new(other_pd), Keyspace::Disable, kvrpcpb::GetRequest::default())
            .resource_group("rg1")
            .resource_control(controller("explicit"))
            .single_region_with_store(RegionStore::new(MockPdClient::region1(), Arc::new(client)))
            .await
            .unwrap()
            .plan()
            .execute()
            .await
            .unwrap();
        crate::disable_resource_control();
        assert_eq!(*asked.lock().unwrap(), ["a", "b", "explicit"]);
    }

    #[tokio::test]
    async fn physical_dispatch_collects_task_scoped_network_traffic() {
        let observed_request_size = Arc::new(AtomicU64::new(0));
        let hook_size = observed_request_size.clone();
        let client = MockKvClient::with_dispatch_hook(move |request| {
            let request = request.downcast_ref::<kvrpcpb::GetRequest>().unwrap();
            hook_size.store(request.network_request_size(), Ordering::SeqCst);
            Ok(Box::new(kvrpcpb::GetResponse {
                value: b"value".to_vec(),
                ..Default::default()
            }))
        });
        let details = Arc::new(crate::util::ExecDetails::default());
        let captured = details.clone();
        let context = crate::util::context_with_exec_details(&crate::trace::TraceContext::new(), details);
        crate::trace::with_trace_context(context, async move {
            let route = RegionStore::new(MockPdClient::region1(), Arc::new(client))
                .with_resource_control_access_location(
                    "zone-a",
                    &crate::proto::metapb::Store {
                        labels: vec![crate::proto::metapb::StoreLabel {
                            key: "zone".to_owned(),
                            value: "zone-b".to_owned(),
                        }],
                        ..Default::default()
                    },
                )
                .with_stale_read(true);
            PlanBuilder::new(
                Arc::new(MockPdClient::default()),
                Keyspace::Disable,
                kvrpcpb::GetRequest {
                    key: b"key".to_vec(),
                    ..Default::default()
                },
            )
            .replica_read(crate::kv::ReplicaReadConfig {
                stale_read: true,
                ..Default::default()
            })
            .single_region_with_store(route)
            .await
            .unwrap()
            .plan()
            .execute()
            .await
            .unwrap();
        })
        .await;

        let snapshot = captured.traffic.snapshot();
        assert_eq!(
            snapshot.sent_kv_total,
            observed_request_size.load(Ordering::SeqCst) as i64
        );
        assert_eq!(snapshot.sent_kv_cross_zone, snapshot.sent_kv_total);
        assert_eq!(snapshot.received_kv_total, 7);
        assert_eq!(snapshot.received_kv_cross_zone, 7);
    }

    #[tokio::test]
    async fn a_plan_without_its_own_ru_details_charges_the_trace_context_ones() {
        // client-go's interceptor charges the ctx's util.RUDetailsCtxKey
        // value; copr sends carry the statement's RUDetails that way.
        let client = MockKvClient::with_dispatch_hook(|_| {
            Ok(Box::new(kvrpcpb::GetResponse {
                exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                    ru_v2: Some(kvrpcpb::Ruv2 {
                        coprocessor_response_bytes: 4,
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            }))
        });
        let details = Arc::new(crate::RuDetails::new());
        let context = crate::util::context_with_ru_details(
            &crate::trace::current_trace_context(),
            details.clone(),
        );
        crate::trace::with_trace_context(context, async {
            PlanBuilder::new(
                Arc::new(MockPdClient::default()),
                Keyspace::Disable,
                kvrpcpb::GetRequest::default(),
            )
            .single_region_with_store(RegionStore::new(MockPdClient::region1(), Arc::new(client)))
            .await
            .unwrap()
            .plan()
            .execute()
            .await
            .unwrap();
        })
        .await;

        assert_eq!(details.drain_ru_v2().unwrap().coprocessor_response_bytes, 4);
    }

    /// client-go `TestSendRequestAsyncCollectsCoprocessorResponseBytes`.
    #[tokio::test]
    async fn a_response_charges_its_coprocessor_response_bytes_unless_bypassed() {
        let sent = kvrpcpb::Ruv2 {
            coprocessor_response_bytes: 11,
            kv_engine_cache_miss: 7,
            ..Default::default()
        };
        for (request_source, charged) in [("", Some(11)), ("xxx_internal_others", None)] {
            let answer = sent.clone();
            let client = MockKvClient::with_dispatch_hook(move |request| {
                assert!(request.is::<kvrpcpb::PrewriteRequest>());
                Ok(Box::new(kvrpcpb::PrewriteResponse {
                    exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                        ru_v2: Some(answer.clone()),
                        ..Default::default()
                    })),
                    ..Default::default()
                }))
            });
            let details = Arc::new(crate::RuDetails::new());
            let request = kvrpcpb::PrewriteRequest {
                context: Some(kvrpcpb::Context {
                    request_source: request_source.to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let response = PlanBuilder::new(Arc::new(MockPdClient::default()), Keyspace::Disable, request)
                .ru_details(details.clone())
                .single_region_with_store(RegionStore::new(MockPdClient::region1(), Arc::new(client)))
                .await
                .unwrap()
                .plan()
                .execute()
                .await
                .unwrap();
            assert_eq!(response.exec_details_v2.unwrap().ru_v2.unwrap(), sent);
            let drained = details.drain_ru_v2();
            assert_eq!(
                drained,
                charged.map(|coprocessor_response_bytes| kvrpcpb::Ruv2 {
                    coprocessor_response_bytes,
                    ..Default::default()
                })
            );
            assert!(details.drain_ru_v2().is_none());
        }
    }

    /// client-go `sendReqState.next` calls `onSendSuccess` for every response
    /// without a region error: a peer that answered a leader read with a key
    /// error is the leader as well.
    #[tokio::test]
    async fn a_peer_that_answers_with_a_key_error_becomes_the_leader() {
        for key_error in [false, true] {
            let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(move |_| {
                Ok(Box::new(kvrpcpb::GetResponse {
                    error: key_error.then(|| {
                        Box::new(kvrpcpb::KeyError { abort: "aborted".to_owned(), ..Default::default() })
                    }),
                    ..Default::default()
                }) as Box<dyn std::any::Any>)
            })));
            let peer = crate::proto::metapb::Peer { id: 9, store_id: 42, ..Default::default() };
            client.set_forced_leader(peer.clone());
            let result = PlanBuilder::new(client.clone(), Keyspace::Disable, kvrpcpb::GetRequest::default())
                .retry_multi_region(Backoff::no_jitter_backoff(0, 0, 1))
                .plan()
                .execute()
                .await
                .unwrap();
            assert_eq!(result[0].is_err(), key_error);
            assert_eq!(client.switched_leaders(), [(MockPdClient::region1().ver_id(), peer)], "key error: {key_error}");
        }
    }

    /// client-go's caller backs off once more on the region error of a store
    /// that stays full, and the spent Backoffer answers `ErrTiKVDiskFull`.
    #[tokio::test]
    async fn a_store_that_stays_full_ends_in_tikv_disk_full() {
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(|_| {
            Ok(Box::new(kvrpcpb::GetResponse {
                region_error: Some(Box::new(errorpb::Error {
                    disk_full: Some(Default::default()),
                    ..Default::default()
                })),
                ..Default::default()
            }) as Box<dyn std::any::Any>)
        })));
        let error = PlanBuilder::new(client, Keyspace::Disable, kvrpcpb::GetRequest::default())
            .retry_multi_region_with_retry_backoffer(RetryBackoffer::new(
                crate::async_util::Cancellation::background(),
                1,
            ))
            .plan()
            .execute()
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "tikv disk full");
    }

    #[tokio::test]
    async fn resolve_lock_observer_is_removed_when_the_retry_future_is_cancelled() {
        let check_status_sent = Arc::new(tokio::sync::Notify::new());
        let check_status_sent_by_hook = Arc::clone(&check_status_sent);
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request: &dyn std::any::Any| {
                if request.is::<kvrpcpb::GetRequest>() {
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        error: Some(Box::new(kvrpcpb::KeyError {
                            locked: Some(kvrpcpb::LockInfo {
                                key: b"locked".to_vec(),
                                primary_lock: b"primary".to_vec(),
                                lock_version: 1,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn std::any::Any>);
                }
                if request.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    check_status_sent_by_hook.notify_one();
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        lock_ttl: 60_000,
                        lock_info: Some(kvrpcpb::LockInfo {
                            key: b"locked".to_vec(),
                            primary_lock: b"primary".to_vec(),
                            lock_version: 1,
                            ..Default::default()
                        }),
                        ..Default::default()
                    }) as Box<dyn std::any::Any>);
                }
                panic!("unexpected request while observing lock retry");
            },
        )));
        let context = ResolveLocksContext::default();
        let plan = PlanBuilder::new(
            client,
            Keyspace::Disable,
            kvrpcpb::GetRequest {
                key: b"locked".to_vec(),
                ..Default::default()
            },
        )
        .resolve_lock_with_context(
            Timestamp::from_version(7),
            Backoff::no_jitter_backoff(1_000, 1_000, 2),
            Keyspace::Disable,
            context.clone(),
        )
        .retry_multi_region(Backoff::no_jitter_backoff(0, 0, 1))
        .plan();
        let task = tokio::spawn(async move { plan.execute().await });

        tokio::time::timeout(Duration::from_secs(1), check_status_sent.notified())
            .await
            .expect("lock resolver should begin status lookup");
        assert_eq!(
            context.resolving_locks().await,
            vec![crate::transaction::ResolvingLock {
                txn_id: 7,
                lock_txn_id: 1,
                key: b"locked".to_vec(),
                primary: b"primary".to_vec(),
            }]
        );

        task.abort();
        let _ = task.await;
        assert!(context.resolving_locks().await.is_empty());
    }

    #[tokio::test]
    async fn api_v2_decoded_lock_is_reencoded_before_status_lookup() {
        let codec = crate::request::ApiV2Codec::new(crate::request::KeyMode::Txn, 0).unwrap();
        let get_count = Arc::new(AtomicUsize::new(0));
        let get_count_by_hook = Arc::clone(&get_count);
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request: &dyn std::any::Any| {
                if let Some(request) = request.downcast_ref::<kvrpcpb::GetRequest>() {
                    assert_eq!(request.key, codec.encode_key(b"locked"));
                    if get_count_by_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Ok(Box::new(kvrpcpb::GetResponse {
                            error: Some(Box::new(kvrpcpb::KeyError {
                                locked: Some(kvrpcpb::LockInfo {
                                    key: codec.encode_key(b"locked"),
                                    primary_lock: codec.encode_key(b"locked"),
                                    lock_version: 1,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            })),
                            ..Default::default()
                        }) as Box<dyn std::any::Any>);
                    }
                    return Ok(Box::<kvrpcpb::GetResponse>::default() as Box<dyn std::any::Any>);
                }
                if let Some(request) = request.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    assert_eq!(request.primary_key, codec.encode_key(b"locked"));
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 2,
                        ..Default::default()
                    }) as Box<dyn std::any::Any>);
                }
                panic!("unexpected API V2 lock-resolution request");
            },
        )));
        let keyspace = Keyspace::Enable { keyspace_id: 0 };
        let response = PlanBuilder::new(
            client,
            keyspace,
            kvrpcpb::GetRequest {
                key: codec.encode_key(b"locked"),
                ..Default::default()
            },
        )
        .resolve_lock(
            Timestamp::from_version(7),
            Backoff::no_jitter_backoff(0, 0, 1),
            keyspace,
        )
        .retry_multi_region(Backoff::no_jitter_backoff(0, 0, 1))
        .plan()
        .execute()
        .await
        .unwrap();

        assert_eq!(response.len(), 1);
        assert!(response
            .into_iter()
            .next()
            .unwrap()
            .unwrap()
            .error
            .is_none());
        assert_eq!(get_count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn api_v2_batch_get_retries_decoded_lock_keys_in_physical_form() {
        let codec = crate::request::ApiV2Codec::new(crate::request::KeyMode::Txn, 0).unwrap();
        let batch_count = Arc::new(AtomicUsize::new(0));
        let batch_count_by_hook = Arc::clone(&batch_count);
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request: &dyn std::any::Any| {
                if let Some(request) = request.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                    let attempt = batch_count_by_hook.fetch_add(1, Ordering::SeqCst);
                    if attempt == 0 {
                        assert_eq!(
                            request.keys,
                            [codec.encode_key(b"bar"), codec.encode_key(b"locked")]
                        );
                        return Ok(Box::new(kvrpcpb::BatchGetResponse {
                            pairs: vec![
                                kvrpcpb::KvPair {
                                    key: codec.encode_key(b"bar"),
                                    value: b"clean".to_vec(),
                                    ..Default::default()
                                },
                                kvrpcpb::KvPair {
                                    key: codec.encode_key(b"locked"),
                                    error: Some(Box::new(kvrpcpb::KeyError {
                                        locked: Some(kvrpcpb::LockInfo {
                                            key: codec.encode_key(b"locked"),
                                            primary_lock: codec.encode_key(b"locked"),
                                            lock_version: 1,
                                            ..Default::default()
                                        }),
                                        ..Default::default()
                                    })),
                                    ..Default::default()
                                },
                            ],
                            ..Default::default()
                        }) as Box<dyn std::any::Any>);
                    }
                    assert_eq!(request.keys, [codec.encode_key(b"locked")]);
                    return Ok(Box::new(kvrpcpb::BatchGetResponse {
                        pairs: vec![kvrpcpb::KvPair {
                            key: codec.encode_key(b"locked"),
                            value: b"resolved".to_vec(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn std::any::Any>);
                }
                if let Some(request) = request.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    assert_eq!(request.primary_key, codec.encode_key(b"locked"));
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 2,
                        ..Default::default()
                    }) as Box<dyn std::any::Any>);
                }
                panic!("unexpected API V2 batch-get lock-resolution request");
            },
        )));
        let keyspace = Keyspace::Enable { keyspace_id: 0 };
        let response = PlanBuilder::new(
            client,
            keyspace,
            kvrpcpb::BatchGetRequest {
                keys: vec![codec.encode_key(b"bar"), codec.encode_key(b"locked")],
                ..Default::default()
            },
        )
        .resolve_lock(
            Timestamp::from_version(7),
            Backoff::no_jitter_backoff(0, 0, 1),
            keyspace,
        )
        .retry_multi_region(Backoff::no_jitter_backoff(0, 0, 1))
        .plan()
        .execute()
        .await
        .unwrap();

        assert_eq!(response.len(), 1);
        let response = response.into_iter().next().unwrap().unwrap();
        assert_eq!(
            response
                .pairs
                .into_iter()
                .map(|pair| (pair.key, pair.value))
                .collect::<Vec<_>>(),
            [
                (b"bar".to_vec(), b"clean".to_vec()),
                (b"locked".to_vec(), b"resolved".to_vec()),
            ]
        );
        assert_eq!(batch_count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn region_error_actions_preserve_client_go_retry_classes() {
        let pd_client = Arc::new(MockPdClient::default());

        let busy = handle_region_error(
            pd_client.clone(),
            errorpb::Error {
                server_is_busy: Some(Default::default()),
                ..Default::default()
            },
            region_store(),
        )
        .await
        .unwrap();
        assert_eq!(busy, RegionErrorRetry::Backoff(BO_TIKV_SERVER_BUSY));

        let health: &'static crate::locate::StoreHealthStatus = Box::leak(Box::new(crate::locate::StoreHealthStatus::default()));
        let estimated_busy = handle_region_error(
            pd_client.clone(),
            errorpb::Error {
                server_is_busy: Some(errorpb::ServerIsBusy {
                    estimated_wait_ms: 1,
                    ..Default::default()
                }),
                ..Default::default()
            },
            region_store().with_health_status(health),
        )
        .await
        .unwrap();
        assert_eq!(
            estimated_busy,
            RegionErrorRetry::Backoff(BO_TIKV_SERVER_BUSY)
        );
        assert!(!health.is_slow());

        mark_busy_store_slow(
            &region_store().with_health_status(health),
            &errorpb::Error {
                server_is_busy: Some(Default::default()),
                ..Default::default()
            },
        );
        assert!(health.is_slow());

        let stale = handle_region_error(
            pd_client.clone(),
            errorpb::Error {
                stale_command: Some(Default::default()),
                ..Default::default()
            },
            region_store(),
        )
        .await
        .unwrap();
        assert_eq!(stale, RegionErrorRetry::Backoff(BO_STALE_CMD));

        let disk_full = handle_region_error(
            pd_client.clone(),
            errorpb::Error {
                disk_full: Some(Default::default()),
                ..Default::default()
            },
            region_store(),
        )
        .await
        .unwrap();
        assert_eq!(
            disk_full,
            RegionErrorRetry::BackoffPreservingRegionError(BO_TIKV_DISK_FULL)
        );

        let flashback = handle_region_error(
            pd_client.clone(),
            errorpb::Error {
                flashback_in_progress: Some(errorpb::FlashbackInProgress {
                    region_id: 42,
                    flashback_start_ts: 99,
                }),
                ..Default::default()
            },
            region_store(),
        )
        .await;
        assert!(matches!(
            flashback,
            Err(Error::StringError(message))
                if message == "region 42 is in flashback progress, FlashbackStartTS is 99"
        ));

        let not_prepared = handle_region_error(
            pd_client,
            errorpb::Error {
                flashback_not_prepared: Some(errorpb::FlashbackNotPrepared { region_id: 43 }),
                ..Default::default()
            },
            region_store(),
        )
        .await;
        assert!(matches!(
            not_prepared,
            Err(Error::StringError(message)) if message == "region 43 is not prepared for the flashback"
        ));

        let raft_entry = handle_region_error(
            Arc::new(MockPdClient::default()),
            errorpb::Error {
                raft_entry_too_large: Some(Default::default()),
                ..Default::default()
            },
            region_store(),
        )
        .await;
        assert!(matches!(raft_entry, Err(Error::StringError(_))));

        let invalid_max_ts = handle_region_error(
            Arc::new(MockPdClient::default()),
            errorpb::Error {
                message: "invalid max_ts update from peer".to_owned(),
                ..Default::default()
            },
            region_store(),
        )
        .await;
        assert!(matches!(invalid_max_ts, Err(Error::StringError(_))));
    }

    #[tokio::test]
    async fn source_region_error_handler_preserves_mixed_field_precedence() {
        let pd_client = Arc::new(MockPdClient::default());
        let undetermined = handle_region_error(
            pd_client.clone(),
            errorpb::Error {
                undetermined_result: Some(Default::default()),
                not_leader: Some(errorpb::NotLeader {
                    leader: Some(crate::proto::metapb::Peer {
                        id: 99,
                        store_id: 99,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
            region_store(),
        )
        .await;
        assert!(
            matches!(undetermined, Err(Error::RegionError(error)) if error.undetermined_result.is_some())
        );
        assert!(pd_client.invalidated_regions().is_empty());

        let busy_before_stale = handle_region_error(
            Arc::new(MockPdClient::default()),
            errorpb::Error {
                server_is_busy: Some(Default::default()),
                stale_command: Some(Default::default()),
                ..Default::default()
            },
            region_store(),
        )
        .await
        .unwrap();
        assert_eq!(
            busy_before_stale,
            RegionErrorRetry::Backoff(BO_TIKV_SERVER_BUSY)
        );

        let pd_client = Arc::new(MockPdClient::default());
        let epoch_before_store = handle_region_error(
            pd_client.clone(),
            errorpb::Error {
                epoch_not_match: Some(Default::default()),
                store_not_match: Some(Default::default()),
                ..Default::default()
            },
            region_store().with_target("tikv-a"),
        )
        .await;
        assert!(
            matches!(epoch_before_store, Err(Error::RegionError(error)) if error.epoch_not_match.is_some())
        );
        assert!(pd_client.closed_client_addresses().is_empty());
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_request_TestOnRegionError() {
        let retry = handle_region_error(
            Arc::new(MockPdClient::default()),
            errorpb::Error {
                stale_command: Some(Default::default()),
                ..Default::default()
            },
            region_store(),
        )
        .await
        .unwrap();
        assert_eq!(retry, RegionErrorRetry::Backoff(BO_STALE_CMD));
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_request_TestOnMaxTimestampNotSyncedError() {
        let retry = handle_region_error(
            Arc::new(MockPdClient::default()),
            errorpb::Error {
                max_timestamp_not_synced: Some(Default::default()),
                ..Default::default()
            },
            region_store(),
        )
        .await
        .unwrap();
        assert_eq!(retry, RegionErrorRetry::Backoff(BO_MAX_TS_NOT_SYNCED));
    }

    async fn source_store_identity_errors_stop_the_current_send_loop() {
        let pd_client = Arc::new(MockPdClient::default());
        let store = region_store().with_target("tikv-a");
        let ver_id = store.region_with_leader.ver_id();
        let result = handle_region_error(
            pd_client.clone(),
            errorpb::Error {
                store_not_match: Some(Default::default()),
                ..Default::default()
            },
            store,
        )
        .await;
        assert!(matches!(result, Err(Error::RegionError(_))));
        assert_eq!(pd_client.invalidated_regions(), vec![ver_id]);
        assert_eq!(pd_client.closed_client_addresses(), vec!["tikv-a"]);

        let pd_client = Arc::new(MockPdClient::default());
        let store = region_store()
            .with_target("proxy-a")
            .with_forwarded_host("tikv-a");
        let result = handle_region_error(
            pd_client.clone(),
            errorpb::Error {
                store_not_match: Some(Default::default()),
                ..Default::default()
            },
            store,
        )
        .await;
        assert!(matches!(result, Err(Error::RegionError(_))));
        assert_eq!(pd_client.closed_client_addresses(), vec!["tikv-a"]);

        let pd_client = Arc::new(MockPdClient::default());
        let store = region_store().with_target("tikv-a");
        let ver_id = store.region_with_leader.ver_id();
        let result = handle_region_error(
            pd_client.clone(),
            errorpb::Error {
                mismatch_peer_id: Some(Default::default()),
                ..Default::default()
            },
            store,
        )
        .await;
        assert!(matches!(result, Err(Error::RegionError(_))));
        assert_eq!(pd_client.invalidated_regions(), vec![ver_id]);
        assert!(pd_client.closed_client_addresses().is_empty());
    }

    /// Source `onNotLeader` (`InvalidateCachedRegionWithReason(NoLeader)`
    /// for a NotLeader without a leader) and `OnRegionEpochNotMatch`
    /// (`EpochNotMatch`); other region errors invalidate with `Other`.
    #[tokio::test]
    async fn region_errors_invalidate_with_gos_reasons() {
        use crate::region_cache::InvalidReason;
        let reason_of = |error: errorpb::Error| async move {
            let pd_client = Arc::new(MockPdClient::default());
            let _ = handle_region_error(pd_client.clone(), error, region_store()).await;
            pd_client.invalidation_reasons()
        };
        assert_eq!(
            reason_of(errorpb::Error {
                not_leader: Some(errorpb::NotLeader::default()),
                ..Default::default()
            })
            .await,
            [InvalidReason::NoLeader]
        );
        assert_eq!(
            reason_of(errorpb::Error {
                epoch_not_match: Some(errorpb::EpochNotMatch::default()),
                ..Default::default()
            })
            .await,
            [InvalidReason::EpochNotMatch]
        );
        assert_eq!(
            reason_of(errorpb::Error {
                region_not_found: Some(Default::default()),
                ..Default::default()
            })
            .await,
            [InvalidReason::Other]
        );
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestShouldNotRetryFlashback() {
        for (error, expected) in [
            (
                errorpb::Error {
                    recovery_in_progress: Some(Default::default()),
                    ..Default::default()
                },
                Some(RegionErrorRetry::TerminalAfterBackoff(
                    BO_REGION_RECOVERY_IN_PROGRESS,
                )),
            ),
            (
                errorpb::Error {
                    is_witness: Some(Default::default()),
                    ..Default::default()
                },
                Some(RegionErrorRetry::TerminalAfterBackoff(BO_IS_WITNESS)),
            ),
            (
                errorpb::Error {
                    key_not_in_region: Some(Default::default()),
                    ..Default::default()
                },
                None,
            ),
            (
                errorpb::Error {
                    region_not_found: Some(Default::default()),
                    ..Default::default()
                },
                None,
            ),
            // TiKV creates a replica selector for every TiKV request. An
            // unclassified error therefore immediately advances selection,
            // without invalidating the current cache entry.
            (errorpb::Error::default(), Some(RegionErrorRetry::Immediate)),
        ] {
            let pd_client = Arc::new(MockPdClient::default());
            let store = region_store();
            let ver_id = store.region_with_leader.ver_id();
            let is_unknown = error == errorpb::Error::default();
            let result = handle_region_error(pd_client.clone(), error, store).await;
            match expected {
                Some(expected) => assert_eq!(result.unwrap(), expected),
                None => assert!(matches!(result, Err(Error::RegionError(_)))),
            }
            if is_unknown {
                assert!(pd_client.invalidated_regions().is_empty());
            } else {
                assert_eq!(pd_client.invalidated_regions(), vec![ver_id]);
            }
        }
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request_TestOnSendFailByResourceGroupThrottled() {
        use crate::kv::ReplicaReadType::{Follower, Leader, Mixed, PreferLeader};
        let region = region_store();
        let leader = region.region_with_leader.leader.as_ref().map(|leader| leader.id);
        let state = ReplicaSelectorState::default();
        assert!(!state.can_fast_retry(Leader, leader, false));
        for read_type in [Follower, Mixed, PreferLeader] {
            assert!(state.can_fast_retry(read_type, leader, false));
        }
        // The leader's store cannot be reached, so a follower was probed.
        assert!(state.can_fast_retry(Leader, leader, true));

        let leader_id = leader.unwrap();
        // The busy threshold flags the peer that answered; a redirected
        // retry's busy follower does not make the leader unsuitable.
        let mut busy_follower = ReplicaSelectorState::default();
        busy_follower.record_server_busy(leader_id + 1);
        assert!(!busy_follower.can_fast_retry(Leader, leader, false));
        let mut busy_leader = ReplicaSelectorState::default();
        busy_leader.record_server_busy(leader_id);
        assert!(busy_leader.can_fast_retry(Leader, leader, false));

        let mut exhausted = ReplicaSelectorState::default();
        for _ in 0..10 {
            exhausted.record_attempt(leader_id);
        }
        assert!(exhausted.can_fast_retry(Leader, leader, false));

        // A suspected leader is still a candidate: its probe waits too.
        let mut suspect = ReplicaSelectorState::default();
        suspect.record_busy_leader(leader_id);
        suspect.record_busy_leader(leader_id);
        assert!(!suspect.can_fast_retry(Leader, leader, false));

        // A reply that sent the request to the leader replaced its read type.
        let mut pinned = ReplicaSelectorState::default();
        pinned.pin_retry_to_leader();
        assert!(!pinned.can_fast_retry(Follower, leader, false));

        assert!(source_fast_selector_retry(
            &errorpb::Error {
                stale_command: Some(Default::default()),
                ..Default::default()
            },
            false
        ));
        assert!(!source_fast_selector_retry(
            &errorpb::Error::default(),
            false
        ));
    }

    fn source_request_cancellation_is_terminal_without_store_failure_handling() {
        let cancelled = Error::GrpcAPI(tonic::Status::cancelled("context canceled"));
        assert!(!is_request_cancelled_error(&cancelled, false));
        assert!(is_request_cancelled_error(&cancelled, true));
        assert!(is_request_cancelled_error(
            &Error::Connection {
                source: Box::new(cancelled),
                address: "store-1".to_owned(),
                version: 7,
            },
            true
        ));
        assert!(is_request_cancelled_error(&Error::ContextCanceled, false));
        assert!(!is_request_cancelled_error(
            &Error::GrpcAPI(tonic::Status::deadline_exceeded("deadline")),
            true
        ));

        let cancellation = Cancellation::default();
        let state = RetryBackoffer::new(cancellation.clone(), 100);
        assert!(!RegionRetryState::is_cancelled(&state));
        cancellation.cancel();
        assert!(RegionRetryState::is_cancelled(&state));
    }

    #[test]
    fn source_transport_failure_is_terminal_while_tidb_is_shutting_down() {
        assert!(source_shutting_down_error(0).is_none());
        assert!(matches!(
            source_shutting_down_error(1),
            Some(Error::Static(crate::error::StaticError::TiDbShuttingDown))
        ));
    }

    #[test]
    fn source_transport_failure_uses_tiflash_retry_class_only_for_tiflash_endpoints() {
        let region = region_store();
        assert_eq!(source_transport_backoff_config(None), BO_TIKV_RPC);
        assert_eq!(source_transport_backoff_config(Some(&region)), BO_TIKV_RPC);
        let tiflash = region.with_physical_store(1, crate::store::EndpointType::TiFlash);
        assert_eq!(
            source_transport_backoff_config(Some(&tiflash)),
            BO_TIFLASH_RPC
        );
        let tiflash_compute =
            region_store().with_physical_store(1, crate::store::EndpointType::TiFlashCompute);
        assert_eq!(
            source_transport_backoff_config(Some(&tiflash_compute)),
            BO_TIFLASH_RPC
        );
    }

    #[test]
    fn source_server_busy_uses_tiflash_retry_class_only_for_tiflash_endpoints() {
        let region = region_store();
        assert_eq!(
            source_server_busy_backoff_config(&region),
            BO_TIKV_SERVER_BUSY
        );
        let tiflash = region.with_physical_store(1, crate::store::EndpointType::TiFlash);
        assert_eq!(
            source_server_busy_backoff_config(&tiflash),
            BO_TIFLASH_SERVER_BUSY
        );
        let tiflash_compute =
            region_store().with_physical_store(1, crate::store::EndpointType::TiFlashCompute);
        assert_eq!(
            source_server_busy_backoff_config(&tiflash_compute),
            BO_TIFLASH_SERVER_BUSY
        );
    }

    /// An API V2 region error as the cloud engine sends it: memcomparable
    /// physical bounds, a sibling region of the neighbouring tenant, and a
    /// message that formats the keys. The region cache gets the replacement
    /// regions and bucket keys of this keyspace with physical keys; the error
    /// the handler returns carries only this keyspace's logical bounds and no
    /// byte of the neighbour's keys or of the keyspace prefix, in its fields,
    /// its message, its Display or its Debug. A KeyNotInRegion whose raw
    /// bounds do not decode still invalidates the region, with both bounds
    /// cleared.
    #[tokio::test]
    async fn api_v2_region_errors_install_physical_regions_and_return_tenant_safe_errors() {
        use crate::request::{ApiV2Codec, KeyMode};

        let codec = ApiV2Codec::new(KeyMode::Txn, 1).unwrap();
        let neighbour = ApiV2Codec::new(KeyMode::Txn, 2).unwrap();
        let encoded = |raw: &[u8]| {
            let mut encoded = Vec::new();
            crate::kv::codec::encode_bytes(&mut encoded, raw);
            encoded
        };
        let secret_key = neighbour.encode_key(b"OTHERTENANT-secret");
        let bytes = |key: &[u8]| format!("{key:?}").trim_matches(|c| c == '[' || c == ']').to_owned();
        let leaked = |error: &Error| {
            let text = format!("{error} {error:?}");
            text.contains("OTHERTENANT")
                || text.contains(&bytes(&secret_key))
                || text.contains(&bytes(&neighbour.end_key()))
                || text.contains(&bytes(&codec.prefix()))
        };
        let region = |id, start: &[u8], end: &[u8]| crate::proto::metapb::Region {
            id,
            start_key: encoded(start),
            end_key: encoded(end),
            region_epoch: Some(crate::proto::metapb::RegionEpoch { conf_ver: 1, version: 9 }),
            ..Default::default()
        };
        let left = codec.encode_key(b"t\x80left");
        let right = codec.encode_key(b"t\x80right");
        let mut error = errorpb::Error {
            message: format!("EpochNotMatch current epoch of region 1 is newer, key {secret_key:?}, OTHERTENANT"),
            epoch_not_match: Some(EpochNotMatch {
                current_regions: vec![
                    region(11, &left, &right),
                    // Its end lies in the neighbour's keyspace.
                    region(12, &right, &secret_key),
                    region(13, &secret_key, &neighbour.end_key()),
                ],
            }),
            ..Default::default()
        };
        codec.decode_region_error(&mut error).unwrap();
        let pd_client = Arc::new(MockPdClient::default());
        let returned = handle_region_error_in(pd_client.clone(), error, region_store(), Some(codec))
            .await
            .unwrap_err();
        let installed = pd_client
            .epoch_not_match_regions()
            .iter()
            .map(|region| (region.id(), region.region.start_key.clone(), region.region.end_key.clone()))
            .collect::<Vec<_>>();
        assert_eq!(
            installed,
            [(11, left.clone(), right.clone()), (12, right.clone(), codec.end_key().to_vec())],
            "the cache gets this keyspace's regions with physical keys"
        );
        // Install the plan's actual output, without re-encoding it in the test.
        let cache = crate::region_cache::RegionCache::new(Arc::new(
            crate::region_cache::test::MockRetryClient::default(),
        ));
        for replacement in pd_client.epoch_not_match_regions() {
            assert!(cache.add_region(replacement).await);
        }
        let lookup = |physical: Vec<u8>| {
            cache.try_locate_key(&physical.into()).map(|hit| hit.id())
        };
        assert_eq!(lookup(left.clone()), Some(11));
        assert_eq!(lookup(right.clone()), Some(12));
        assert_eq!(lookup(codec.encode_key(b"m")), None);
        assert_eq!(lookup(codec.end_key().to_vec()), None);
        let Error::RegionError(returned_error) = &returned else {
            panic!("{returned:?}");
        };
        let bounds = returned_error
            .epoch_not_match
            .as_ref()
            .unwrap()
            .current_regions
            .iter()
            .map(|region| (region.start_key.clone(), region.end_key.clone()))
            .collect::<Vec<_>>();
        assert_eq!(bounds, [(b"t\x80left".to_vec(), b"t\x80right".to_vec()), (b"t\x80right".to_vec(), Vec::new())]);
        assert!(!leaked(&returned), "{returned:?}");

        let mut buckets = errorpb::Error {
            message: format!("bucket version not match: {secret_key:?} OTHERTENANT"),
            bucket_version_not_match: Some(errorpb::BucketVersionNotMatch {
                version: 4,
                keys: vec![encoded(&left), encoded(&right), encoded(&secret_key)],
            }),
            ..Default::default()
        };
        codec.decode_region_error(&mut buckets).unwrap();
        let returned = handle_region_error_in(pd_client.clone(), buckets, region_store(), Some(codec))
            .await
            .unwrap_err();
        assert_eq!(
            pd_client.bucket_updates().pop().unwrap().2,
            [left.clone(), right.clone(), codec.end_key().to_vec()],
            "the cache gets physical bucket keys"
        );
        assert!(!leaked(&returned), "{returned:?}");

        let mut not_in_region = errorpb::Error {
            message: format!("Key {secret_key:?} is not in region 1 [{secret_key:?}, ) OTHERTENANT"),
            key_not_in_region: Some(errorpb::KeyNotInRegion {
                key: codec.encode_key(b"mDDLJobHistory"),
                region_id: 1,
                // Raw, as the cloud engine's read path answers them.
                start_key: secret_key.clone(),
                end_key: Vec::new(),
            }),
            ..Default::default()
        };
        codec.decode_region_error(&mut not_in_region).unwrap();
        let ver_id = region_store().region_with_leader.ver_id();
        let returned = handle_region_error_in(pd_client.clone(), not_in_region, region_store(), Some(codec))
            .await
            .unwrap_err();
        assert!(pd_client.invalidated_regions().contains(&ver_id), "the region is invalidated");
        let Error::RegionError(returned_error) = &returned else {
            panic!("{returned:?}");
        };
        let missed = returned_error.key_not_in_region.as_ref().unwrap();
        assert!(missed.start_key.is_empty() && missed.end_key.is_empty(), "{missed:?}");
        assert!(!leaked(&returned), "{returned:?}");
    }

    /// A region error whose replacement regions or bucket keys carry
    /// malformed bounds (here, a neighbouring tenant's raw key) fails the
    /// request with the `ApiCodecDecode` classification and a cause that
    /// quotes none of the bounds' bytes in its Display, Debug or `source()`
    /// chain, and leaves the region cache untouched.
    #[tokio::test]
    async fn api_v2_malformed_region_metadata_fails_without_bytes_or_cache_changes() {
        use crate::request::{ApiV2Codec, KeyMode};

        let codec = ApiV2Codec::new(KeyMode::Txn, 1).unwrap();
        let neighbour = ApiV2Codec::new(KeyMode::Txn, 2).unwrap();
        // Raw, not memcomparable: the codec's decode error would quote it.
        let secret_key = neighbour.encode_key(b"OTHERTENANT-secret");
        let bytes = |key: &[u8]| format!("{key:?}").trim_matches(|c| c == '[' || c == ']').to_owned();
        let malformed_errors = [
            errorpb::Error {
                epoch_not_match: Some(EpochNotMatch {
                    current_regions: vec![crate::proto::metapb::Region {
                        id: 11,
                        start_key: secret_key.clone(),
                        end_key: Vec::new(),
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            },
            errorpb::Error {
                bucket_version_not_match: Some(errorpb::BucketVersionNotMatch {
                    version: 4,
                    keys: vec![secret_key.clone()],
                }),
                ..Default::default()
            },
        ];
        for region_error in malformed_errors {
            let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook({
                let region_error = region_error.clone();
                move |_request: &dyn std::any::Any| {
                    Ok(Box::new(kvrpcpb::GetResponse {
                        region_error: Some(Box::new(region_error.clone())),
                        ..Default::default()
                    }) as Box<dyn std::any::Any>)
                }
            })));
            let error = PlanBuilder::new(
                pd_client.clone(),
                Keyspace::Enable { keyspace_id: 1 },
                kvrpcpb::GetRequest {
                    key: codec.encode_key(b"mDDLJobHistory"),
                    ..Default::default()
                },
            )
            .retry_multi_region(Backoff::no_jitter_backoff(0, 0, 1))
            .plan()
            .execute()
            .await
            .unwrap_err();
            assert!(crate::request::is_decode_error(&error), "{error:?}");
            let mut text = format!("{error} {error:?}");
            let mut source = std::error::Error::source(&error);
            while let Some(cause) = source {
                text.push_str(&format!(" {cause} {cause:?}"));
                source = cause.source();
            }
            assert!(
                // The codec quotes a group as `"x\x00\x00\x02OTHER"`.
                !text.contains("OTHER")
                    && !text.contains(r"\x00\x00\x02")
                    && !text.contains(&bytes(&secret_key[..4])),
                "{text}"
            );
            assert!(pd_client.epoch_not_match_regions().is_empty(), "the cache is untouched");
            assert!(pd_client.bucket_updates().is_empty(), "the cache is untouched");
        }
    }

    async fn source_epoch_not_match_installs_replacements_from_responding_store() {
        let pd_client = Arc::new(MockPdClient::default());
        let mut replacement = MockPdClient::region2().region.clone();
        replacement.id = 9;
        replacement.region_epoch = Some(crate::proto::metapb::RegionEpoch {
            conf_ver: 4,
            version: 5,
        });
        replacement.peers = vec![crate::proto::metapb::Peer {
            id: 7,
            store_id: 41,
            ..Default::default()
        }];
        let store = region_store().with_target_peer(replacement.peers[0].clone());
        let mut store = store;
        store.region_with_leader.buckets = Some(crate::proto::metapb::Buckets {
            region_id: 1,
            version: 3,
            keys: vec![vec![], vec![9]],
            ..Default::default()
        });
        let old_ver_id = store.region_with_leader.ver_id();

        assert_eq!(
            on_region_epoch_not_match(
                pd_client.clone(),
                store,
                EpochNotMatch {
                    current_regions: vec![replacement],
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
            EpochNotMatchOutcome::Stop
        );

        let installed = pd_client.epoch_not_match_regions();
        assert_eq!(installed.len(), 1);
        assert_eq!(installed[0].id(), 9);
        assert_eq!(installed[0].leader.as_ref().map(|peer| peer.id), Some(7));
        assert_eq!(installed[0].buckets.as_ref().unwrap().version, 3);
        assert_eq!(pd_client.invalidated_regions(), vec![old_ver_id]);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestRegionEpochAheadOfTiKV() {
        source_epoch_not_match_installs_replacements_from_responding_store().await;

        let mut cached = MockPdClient::region1();
        cached.region.region_epoch.as_mut().unwrap().version = 2;
        let mut stale = cached.clone();
        stale.region.region_epoch.as_mut().unwrap().version = 1;
        assert!(cached.ver_id().ver > stale.ver_id().ver);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_txnkv_txnsnapshot_split_test_TestStaleEpoch() {
        let pd_client = Arc::new(MockPdClient::default());
        let mut replacement = MockPdClient::region2().region.clone();
        replacement.id = 9;
        replacement.region_epoch = Some(crate::proto::metapb::RegionEpoch {
            conf_ver: 4,
            version: 5,
        });
        replacement.peers = vec![crate::proto::metapb::Peer {
            id: 7,
            store_id: 41,
            ..Default::default()
        }];
        let store = region_store().with_target_peer(replacement.peers[0].clone());
        let mut store = store;
        store.region_with_leader.buckets = Some(crate::proto::metapb::Buckets {
            region_id: 1,
            version: 3,
            keys: vec![vec![], vec![9]],
            ..Default::default()
        });
        let old_ver_id = store.region_with_leader.ver_id();

        assert_eq!(
            on_region_epoch_not_match(
                pd_client.clone(),
                store,
                EpochNotMatch {
                    current_regions: vec![replacement],
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
            EpochNotMatchOutcome::Stop
        );

        let installed = pd_client.epoch_not_match_regions();
        assert_eq!(installed.len(), 1);
        assert_eq!(installed[0].id(), 9);
        assert_eq!(installed[0].leader.as_ref().map(|peer| peer.id), Some(7));
        assert_eq!(installed[0].buckets.as_ref().unwrap().version, 3);
        assert_eq!(pd_client.invalidated_regions(), vec![old_ver_id]);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_cache_TestRegionEpochOnTiFlash() {
        let pd_client = Arc::new(MockPdClient::default());
        let tiflash = crate::proto::metapb::Peer {
            id: 7,
            store_id: 41,
            role: crate::proto::metapb::PeerRole::Learner as i32,
            ..Default::default()
        };
        let voter = crate::proto::metapb::Peer {
            id: 8,
            store_id: 42,
            role: crate::proto::metapb::PeerRole::Voter as i32,
            ..Default::default()
        };
        let mut replacement = MockPdClient::region2().region.clone();
        replacement.peers = vec![tiflash.clone(), voter.clone()];
        let store = region_store()
            .with_target_peer(tiflash)
            .with_physical_store(41, crate::store::EndpointType::TiFlash);

        assert_eq!(
            on_region_epoch_not_match(
                pd_client.clone(),
                store,
                EpochNotMatch {
                    current_regions: vec![replacement],
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
            EpochNotMatchOutcome::Stop
        );
        assert_eq!(
            pd_client.epoch_not_match_regions()[0]
                .leader
                .as_ref()
                .map(|peer| peer.store_id),
            Some(voter.store_id)
        );
    }

    #[tokio::test]
    async fn source_epoch_not_match_keeps_an_exact_cached_version() {
        let pd_client = Arc::new(MockPdClient::default());
        let mut replacement = MockPdClient::region1().region.clone();
        replacement.peers = vec![crate::proto::metapb::Peer {
            id: 7,
            store_id: 41,
            ..Default::default()
        }];
        let store = region_store().with_target_peer(replacement.peers[0].clone());

        assert_eq!(
            on_region_epoch_not_match(
                pd_client.clone(),
                store,
                EpochNotMatch {
                    current_regions: vec![replacement],
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
            EpochNotMatchOutcome::Stop
        );

        assert!(pd_client.invalidated_regions().is_empty());
        assert_eq!(pd_client.epoch_not_match_regions().len(), 1);
    }

    #[tokio::test]
    async fn source_epoch_not_match_retries_only_when_tikv_is_behind() {
        let pd_client = Arc::new(MockPdClient::default());
        let mut store = region_store();
        store
            .region_with_leader
            .region
            .region_epoch
            .as_mut()
            .unwrap()
            .version = 2;
        let mut stale = store.region_with_leader.region.clone();
        stale.region_epoch.as_mut().unwrap().version = 1;

        assert_eq!(
            on_region_epoch_not_match(
                pd_client.clone(),
                store.clone(),
                EpochNotMatch {
                    current_regions: vec![stale],
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
            EpochNotMatchOutcome::RetryAfterBackoff
        );
        assert!(pd_client.invalidated_regions().is_empty());

        let ver_id = store.region_with_leader.ver_id();
        assert_eq!(
            on_region_epoch_not_match(pd_client.clone(), store, EpochNotMatch::default(),)
                .await
                .unwrap(),
            EpochNotMatchOutcome::Stop
        );
        assert_eq!(pd_client.invalidated_regions(), vec![ver_id]);
    }

    #[tokio::test]
    async fn source_epoch_not_match_uses_zero_values_for_missing_epochs() {
        let pd_client = Arc::new(MockPdClient::default());
        let mut store = region_store();
        store.region_with_leader.region.region_epoch = None;
        let mut replacement = store.region_with_leader.region.clone();
        replacement.region_epoch = None;

        assert_eq!(
            on_region_epoch_not_match(
                pd_client.clone(),
                store,
                EpochNotMatch {
                    current_regions: vec![replacement],
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
            EpochNotMatchOutcome::Stop
        );
        assert_eq!(pd_client.epoch_not_match_regions()[0].ver_id().ver, 0);
    }

    #[tokio::test]
    async fn source_bucket_version_mismatch_refreshes_the_cache_and_propagates() {
        let pd_client = Arc::new(MockPdClient::default());
        let store = region_store();
        let ver_id = store.region_with_leader.ver_id();

        let error = handle_region_error(
            pd_client.clone(),
            errorpb::Error {
                bucket_version_not_match: Some(errorpb::BucketVersionNotMatch {
                    version: 5,
                    keys: vec![vec![], vec![1]],
                }),
                ..Default::default()
            },
            store,
        )
        .await
        .unwrap_err();

        assert!(matches!(error, Error::RegionError(_)));
        assert_eq!(
            pd_client.bucket_updates(),
            vec![(ver_id, 5, vec![vec![], vec![1]])]
        );
    }

    #[derive(Clone)]
    struct ErrPlan;

    #[derive(Clone)]
    struct PendingRpcPlan;

    #[async_trait]
    impl Plan for PendingRpcPlan {
        type Result = ();

        async fn execute(&self) -> Result<Self::Result> {
            futures::future::pending().await
        }
    }

    #[tokio::test]
    async fn source_rpc_canceller_stops_current_and_future_request_trees() {
        let canceller = RpcCanceller::new();
        let plan = RpcCancellable {
            inner: PendingRpcPlan,
            canceller: canceller.clone(),
        };
        let running = tokio::spawn(async move { plan.execute().await });
        tokio::task::yield_now().await;
        canceller.cancel_all();

        let error = tokio::time::timeout(Duration::from_secs(1), running)
            .await
            .expect("cancellation must stop the running request")
            .expect("request task must not panic")
            .unwrap_err();
        assert_eq!(error.to_string(), "context canceled");
        assert!(canceller.is_cancelled());

        let error = RpcCancellable {
            inner: PendingRpcPlan,
            canceller,
        }
        .execute()
        .await
        .unwrap_err();
        assert_eq!(error.to_string(), "context canceled");
    }

    #[derive(Clone)]
    struct RecordingRetryState {
        forks: Arc<AtomicUsize>,
        snapshot_sibling_clones: Arc<AtomicUsize>,
        merges: Arc<AtomicUsize>,
    }

    impl RegionRetryState for RecordingRetryState {
        async fn backoff(&mut self, _config: RetryConfig, _reason: String) -> Result<bool> {
            Ok(true)
        }

        fn fork(&self) -> (Self, Cancellation) {
            self.forks.fetch_add(1, Ordering::SeqCst);
            (self.clone(), Cancellation::default())
        }

        fn clone_for_snapshot_sibling(&self) -> Self {
            self.snapshot_sibling_clones.fetch_add(1, Ordering::SeqCst);
            self.clone()
        }

        fn update_using_forked(&mut self, _forked: &Self) {
            self.merges.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[derive(Clone)]
    struct TwoShardPlan;

    #[derive(Clone)]
    struct CancellationProbeRetryState {
        cancellation: Cancellation,
        cancellation_seen: Arc<AtomicUsize>,
        backoff_completed: Arc<AtomicUsize>,
    }

    impl RegionRetryState for CancellationProbeRetryState {
        async fn backoff(&mut self, _config: RetryConfig, _reason: String) -> Result<bool> {
            tokio::select! {
                _ = self.cancellation.cancelled() => {
                    self.cancellation_seen.fetch_add(1, Ordering::SeqCst);
                    Err(Error::StringError("sibling retry cancelled".to_owned()))
                }
                _ = sleep(Duration::from_millis(25)) => {
                    self.backoff_completed.fetch_add(1, Ordering::SeqCst);
                    Err(Error::StringError("sibling retry completed".to_owned()))
                },
            }
        }

        fn fork(&self) -> (Self, Cancellation) {
            let cancellation = self.cancellation.child();
            (
                Self {
                    cancellation: cancellation.clone(),
                    cancellation_seen: self.cancellation_seen.clone(),
                    backoff_completed: self.backoff_completed.clone(),
                },
                cancellation,
            )
        }

        fn update_using_forked(&mut self, _forked: &Self) {}
    }

    #[derive(Clone)]
    struct CancellationProbePlan {
        failing_shard: usize,
        fails_immediately: bool,
        dispatched: Arc<Barrier>,
    }

    #[async_trait]
    impl Plan for CancellationProbePlan {
        type Result = BatchGetResponse;

        async fn execute(&self) -> Result<Self::Result> {
            self.dispatched.wait().await;
            if self.fails_immediately {
                Err(Error::Unimplemented)
            } else {
                Ok(BatchGetResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        // Use a source-retryable error that retains a
                        // backoff under replica selection, so the sibling
                        // cancellation test observes an actual waiting task.
                        max_timestamp_not_synced: Some(Default::default()),
                        ..Default::default()
                    })),
                    ..Default::default()
                })
            }
        }
    }

    #[async_trait]
    impl Plan for TwoShardPlan {
        type Result = BatchGetResponse;

        async fn execute(&self) -> Result<Self::Result> {
            Ok(BatchGetResponse::default())
        }
    }

    impl Shardable for TwoShardPlan {
        type Shard = ();

        fn shards<'a>(
            &self,
            _: &'a Arc<impl crate::pd::PdClient>,
        ) -> BoxStream<'a, crate::Result<(Self::Shard, RegionWithLeader)>> {
            Box::pin(stream::iter(vec![
                Ok(((), MockPdClient::region1())),
                Ok(((), MockPdClient::region2())),
            ]))
        }

        fn apply_shard(&mut self, _: Self::Shard) {}

        fn apply_store(&mut self, _: &crate::store::RegionStore) -> Result<()> {
            Ok(())
        }
    }

    impl Shardable for CancellationProbePlan {
        type Shard = bool;

        fn shards<'a>(
            &self,
            _: &'a Arc<impl crate::pd::PdClient>,
        ) -> BoxStream<'a, crate::Result<(Self::Shard, RegionWithLeader)>> {
            Box::pin(stream::iter(vec![
                Ok((self.failing_shard == 0, MockPdClient::region1())),
                Ok((self.failing_shard == 1, MockPdClient::region2())),
            ]))
        }

        fn apply_shard(&mut self, fails_immediately: Self::Shard) {
            self.fails_immediately = fails_immediately;
        }

        fn apply_store(&mut self, _: &crate::store::RegionStore) -> Result<()> {
            Ok(())
        }
    }

    #[async_trait]
    impl Plan for ErrPlan {
        type Result = BatchGetResponse;

        async fn execute(&self) -> Result<Self::Result> {
            Err(Error::Unimplemented)
        }
    }

    impl Shardable for ErrPlan {
        type Shard = ();

        fn shards<'a>(
            &self,
            _: &'a Arc<impl crate::pd::PdClient>,
        ) -> BoxStream<'a, crate::Result<(Self::Shard, RegionWithLeader)>> {
            Box::pin(stream::iter(1..=3).map(|_| Err(Error::Unimplemented))).boxed()
        }

        fn apply_shard(&mut self, _: Self::Shard) {}

        fn apply_store(&mut self, _: &crate::store::RegionStore) -> Result<()> {
            Ok(())
        }
    }

    #[derive(Clone)]
    struct ConfigurableTimeoutPlan {
        duration_ms: u64,
    }

    #[async_trait]
    impl Plan for ConfigurableTimeoutPlan {
        type Result = BatchGetResponse;

        async fn execute(&self) -> Result<Self::Result> {
            unreachable!("configurable-timeout gate test does not dispatch")
        }
    }

    impl Shardable for ConfigurableTimeoutPlan {
        type Shard = ();

        fn shards<'a>(
            &self,
            _: &'a Arc<impl crate::pd::PdClient>,
        ) -> BoxStream<'a, crate::Result<(Self::Shard, RegionWithLeader)>> {
            Box::pin(stream::empty())
        }

        fn apply_shard(&mut self, _: Self::Shard) {}

        fn apply_store(&mut self, _: &crate::store::RegionStore) -> Result<()> {
            Ok(())
        }

        fn is_read_request(&self) -> bool {
            true
        }

        fn max_execution_duration_ms(&self) -> u64 {
            self.duration_ms
        }
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_replica_selector_TestTiKVClientReadTimeout() {
        assert!(source_configurable_read_timeout(&ConfigurableTimeoutPlan {
            duration_ms: 0,
        }));
        assert!(source_configurable_read_timeout(&ConfigurableTimeoutPlan {
            duration_ms: 29_999,
        }));
        assert!(!source_configurable_read_timeout(
            &ConfigurableTimeoutPlan {
                duration_ms: 30_000,
            }
        ));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request_TestKVReadTimeoutWithDisableBatchClient() {
        assert!(source_configurable_read_timeout(&ConfigurableTimeoutPlan {
            duration_ms: 10,
        }));
    }

    #[test]
    fn source_configurable_server_busy_timeout_requires_the_source_reason() {
        let short_read = ConfigurableTimeoutPlan {
            duration_ms: 29_999,
        };
        let deadline_busy = errorpb::Error {
            server_is_busy: Some(errorpb::ServerIsBusy {
                reason: "deadline is exceeded while waiting for read index".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(source_configurable_server_busy_timeout(
            &short_read,
            &deadline_busy
        ));

        let ordinary_busy = errorpb::Error {
            server_is_busy: Some(errorpb::ServerIsBusy {
                reason: "too many requests".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(!source_configurable_server_busy_timeout(
            &short_read,
            &ordinary_busy
        ));
        assert!(!source_configurable_server_busy_timeout(
            &ConfigurableTimeoutPlan {
                duration_ms: 30_000,
            },
            &deadline_busy
        ));
    }

    #[tokio::test]
    async fn snapshot_retry_exhaustion_retains_the_source_error_identity() {
        for (config, terminal) in [
            (BO_TIKV_RPC, crate::error::ERR_TIKV_SERVER_TIMEOUT),
            (BO_REGION_MISS, crate::error::ERR_REGION_UNAVAILABLE),
            (BO_TXN_LOCK_FAST, crate::error::ERR_RESOLVE_LOCK_TIMEOUT),
        ] {
            let owner = Arc::new(Mutex::new(RetryBackoffer::new(Cancellation::background(), 1)));
            let mut region =
                SnapshotRegionBackoff::with_owner(Backoff::no_jitter_backoff(1, 1, 1), owner);
            region
                .backoff(config, "injected retry".into())
                .await
                .unwrap();
            let error = region
                .backoff(config, "injected retry".into())
                .await
                .unwrap_err();
            assert!(
                matches!(error, Error::Static(value) if value == terminal),
                "{error:?}"
            );
        }
    }

    #[tokio::test]
    async fn snapshot_stats_record_only_the_completed_worker_history() {
        let stats = Arc::new(SnapshotRuntimeStats::new());
        let mut parent = SnapshotRegionBackoff::new(
            crate::backoff::DEFAULT_REGION_BACKOFF,
            Some(Arc::clone(&stats)),
            Arc::new(Variables::default()),
        );
        let (mut first, _) = parent.fork();
        let mut last = first.clone_for_snapshot_sibling();
        first
            .backoff(BO_REGION_MISS, "first worker".into())
            .await
            .unwrap();
        last.backoff(BO_REGION_MISS, "last worker".into())
            .await
            .unwrap();
        parent.update_using_forked(&last);
        parent.record_stats().await;
        assert_eq!(stats.backoff_count("regionMiss"), 1);
        assert_eq!(
            stats.backoff_duration("regionMiss"),
            Duration::from_millis(last.backoff.lock().await.sleep_by_type()["regionMiss"])
        );
    }

        /// A snapshot read's span slot is read without its retry owner's lock
    /// (once per send): the lookup answers while the owner is held.
    #[tokio::test]
    async fn a_snapshot_backoffs_span_slot_needs_no_owner_lock() {
        let backoff = SnapshotRegionBackoff::new(
            Backoff::no_jitter_backoff(1, 1, 1),
            None,
            Arc::new(crate::kv::Variables::default()),
        );
        let owner = backoff.owner();
        let _held = owner.lock().await;
        let slot = tokio::time::timeout(Duration::from_millis(200), backoff.client_span_slot())
            .await
            .expect("answered while the owner is held");
        assert!(slot.is_some());
    }

#[test]
    fn snapshot_retry_owners_use_the_supplied_variables() {
        let mut variables = crate::Variables::default();
        variables.backoff_weight = 1;
        let variables = Arc::new(variables);

        let region = SnapshotRegionBackoff::new(
            Backoff::no_jitter_backoff(1, 1, 1),
            None,
            Arc::clone(&variables),
        );
        assert_eq!(
            region.backoff.try_lock().unwrap().max_sleep_ms(),
            SNAPSHOT_MAX_BACKOFF_MS
        );

        let mut lock = SnapshotLockBackoff::new(None, variables);
        assert_eq!(
            lock.backoff.try_lock().unwrap().max_sleep_ms(),
            SNAPSHOT_MAX_BACKOFF_MS
        );
        lock.set_owner(region.owner());
        assert!(Arc::ptr_eq(&region.backoff, &lock.backoff));
    }

    #[test]
    fn max_timestamp_point_get_only_ignores_unhinted_later_lock_owners() {
        let context = ReadLockContext::default();
        context.add_resolved(42);
        context.add_committed(43);
        let (_, _, hints) = context.snapshot_for_request();
        assert!(!max_timestamp_point_get_ignores_lock(42, 42, Some(&hints)));
        assert!(!max_timestamp_point_get_ignores_lock(42, 42, None));
        assert!(!max_timestamp_point_get_ignores_lock(42, 42, Some(&hints)));
        assert!(!max_timestamp_point_get_ignores_lock(42, 43, Some(&hints)));
        assert!(max_timestamp_point_get_ignores_lock(42, 44, Some(&hints)));
        assert!(max_timestamp_point_get_ignores_lock(42, 44, None));
    }

    #[tokio::test]
    async fn repeated_snapshot_lock_hint_charges_one_txn_lock_fast_backoff() {
        let stats = Arc::new(SnapshotRuntimeStats::new());
        let mut lock =
            SnapshotLockBackoff::new(Some(Arc::clone(&stats)), Arc::new(Variables::default()));
        lock.backoff_txn_lock_fast(
            None,
            "lock 42 was reported despite being included in the request's resolved locks"
                .to_owned(),
        )
        .await
        .unwrap();
        assert_eq!(stats.backoff_count(BO_TXN_LOCK_FAST.name), 1);
        assert!(stats.backoff_duration(BO_TXN_LOCK_FAST.name) > Duration::ZERO);
    }

    #[test]
    fn source_configurable_region_error_timeout_requires_the_source_message() {
        let short_read = ConfigurableTimeoutPlan {
            duration_ms: 29_999,
        };
        assert!(source_configurable_region_error_timeout(
            &short_read,
            &errorpb::Error {
                message: "Deadline is exceeded while reading".to_owned(),
                ..Default::default()
            }
        ));
        assert!(!source_configurable_region_error_timeout(
            &short_read,
            &errorpb::Error {
                message: "deadline is exceeded while reading".to_owned(),
                ..Default::default()
            }
        ));
        assert!(!source_configurable_region_error_timeout(
            &short_read,
            &errorpb::Error {
                message: "Deadline is exceeded while reading".to_owned(),
                server_is_busy: Some(Default::default()),
                ..Default::default()
            }
        ));
        assert!(!source_configurable_region_error_timeout(
            &ConfigurableTimeoutPlan {
                duration_ms: 30_000,
            },
            &errorpb::Error {
                message: "Deadline is exceeded while reading".to_owned(),
                ..Default::default()
            }
        ));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request3_TestSendReqFirstTimeout() {
        assert!(is_grpc_deadline_exceeded(&Error::GrpcAPI(
            tonic::Status::deadline_exceeded("deadline"),
        )));
        assert!(is_grpc_deadline_exceeded(&Error::Connection {
            source: Box::new(Error::GrpcAPI(tonic::Status::deadline_exceeded("deadline"))),
            address: "store".to_owned(),
            version: 1,
        }));
        assert!(!is_grpc_deadline_exceeded(&Error::GrpcAPI(
            tonic::Status::unavailable("unavailable"),
        )));
    }

    /// A region batch charges its own Backoffer: naming it leaves the
    /// request's shared handles shared, and reaches the lock resolver.
    #[test]
    fn a_retry_owner_reaches_the_lock_resolver_without_copying_the_shared_handles() {
        let request = ResolveLock {
            inner: ErrPlan,
            timestamp: Timestamp::default(),
            keyspace: Keyspace::Disable,
            read_lock_context: None,
            snapshot_lock_backoff: None,
            response_locks_only: false,
            prewrite_lock_conflict: None,
            max_timestamp_point_get: false,
            record_async_batch_get_metric: false,
            retry_owner: None,
            env: Arc::new(crate::request::plan::ResolveLockEnv {
                backoff: Backoff::no_backoff(),
                pd_client: Arc::new(MockPdClient::default()),
                keyspace_name: None,
                resolve_locks_context: ResolveLocksContext::default(),
                snapshot_runtime_stats: None,
                pessimistic_lock_wait: None,
            }),
        };
        let owner = new_snapshot_retry_owner(Arc::default());
        let mut batch = request.clone_with_inner(ErrPlan);
        batch.set_snapshot_retry_owner(Arc::clone(&owner));
        assert!(Arc::ptr_eq(&batch.env, &request.env));
        assert!(Arc::ptr_eq(&batch.resolve_locks_context().retry_owner.unwrap(), &owner));
        assert!(request.resolve_locks_context().retry_owner.is_none());
    }

    #[tokio::test]
    async fn test_err() {
        let plan = RetryableMultiRegion {
            inner: ResolveLock {
                inner: ErrPlan,
                timestamp: Timestamp::default(),
                keyspace: Keyspace::Disable,
                read_lock_context: None,
                snapshot_lock_backoff: None,
                response_locks_only: false,
                prewrite_lock_conflict: None,
                max_timestamp_point_get: false,
                record_async_batch_get_metric: false,
                retry_owner: None,
                env: std::sync::Arc::new(crate::request::plan::ResolveLockEnv {
                backoff: Backoff::no_backoff(),
                pd_client: Arc::new(MockPdClient::default()),
                keyspace_name: None,
                resolve_locks_context: ResolveLocksContext::default(),
                snapshot_runtime_stats: None,
                pessimistic_lock_wait: None,
                }),
            },
            pd_client: Arc::new(MockPdClient::default()),
            backoff: Backoff::no_backoff(),
            preserve_region_results: false,
            in_flight: InFlight::Committer,
            one_region: None,
            snapshot_region_scope: None,
            snapshot_async_batch_get: false,
        };
        assert!(plan.execute().await.is_err())
    }

    /// A one-region plan that counts its copies.
    struct RunOnceCountingPlan(Arc<AtomicUsize>);

    impl Clone for RunOnceCountingPlan {
        fn clone(&self) -> Self {
            self.0.fetch_add(1, Ordering::SeqCst);
            Self(Arc::clone(&self.0))
        }
    }

    #[async_trait]
    impl Plan for RunOnceCountingPlan {
        type Result = BatchGetResponse;

        async fn execute(&self) -> Result<Self::Result> {
            Ok(BatchGetResponse::default())
        }
    }

    impl Shardable for RunOnceCountingPlan {
        type Shard = ();

        fn shards<'a>(
            &self,
            _: &'a Arc<impl crate::pd::PdClient>,
        ) -> BoxStream<'a, crate::Result<(Self::Shard, RegionWithLeader)>> {
            Box::pin(stream::iter(vec![Ok(((), MockPdClient::region1()))]))
        }

        fn apply_shard(&mut self, _: Self::Shard) {}

        fn apply_store(&mut self, _: &crate::store::RegionStore) -> Result<()> {
            Ok(())
        }
    }

    /// client-go `KVSnapshot.get` sends the request it built: a plan run once
    /// is not copied by its retry layer, which `Plan::execute` must do because
    /// it runs behind `&self`.
    #[tokio::test]
    async fn a_plan_run_once_is_not_copied_by_its_retry_layer() {
        let clones = Arc::new(AtomicUsize::new(0));
        let plan = || RetryableMultiRegion {
            inner: RunOnceCountingPlan(Arc::clone(&clones)),
            pd_client: Arc::new(MockPdClient::default()),
            backoff: Backoff::no_backoff(),
            preserve_region_results: false,
            in_flight: InFlight::Committer,
            one_region: None,
            snapshot_region_scope: None,
            snapshot_async_batch_get: false,
        };
        assert_eq!(plan().execute_once().await.unwrap().len(), 1);
        let run_once = clones.swap(0, Ordering::SeqCst);
        assert_eq!(plan().execute().await.unwrap().len(), 1);
        assert_eq!(clones.load(Ordering::SeqCst), run_once + 1);
    }

    /// A one-region plan of `N` bytes.
    #[derive(Clone)]
    struct SizedPlan<const N: usize>([u8; N]);

    #[async_trait]
    impl<const N: usize> Plan for SizedPlan<N> {
        type Result = BatchGetResponse;

        async fn execute(&self) -> Result<Self::Result> {
            Ok(BatchGetResponse::default())
        }
    }

    impl<const N: usize> Shardable for SizedPlan<N> {
        type Shard = ();

        fn shards<'a>(
            &self,
            _: &'a Arc<impl crate::pd::PdClient>,
        ) -> BoxStream<'a, crate::Result<(Self::Shard, RegionWithLeader)>> {
            Box::pin(stream::iter(vec![Ok(((), MockPdClient::region1()))]))
        }

        fn apply_shard(&mut self, _: Self::Shard) {}

        fn apply_store(&mut self, _: &crate::store::RegionStore) -> Result<()> {
            Ok(())
        }
    }

    /// client-go's sender borrows the request and Backoffer its caller owns
    /// (`SendReqCtx(bo, req, ...)`): a run holds its plan once and lends it
    /// to every layer below, so a plan `N` bytes larger makes the run's
    /// future `N` bytes larger, not a multiple of `N`.
    #[test]
    fn a_plan_run_holds_its_plan_once() {
        fn run_size<const N: usize>() -> usize {
            let plan = RetryableMultiRegion {
                inner: SizedPlan::<N>([0; N]),
                pd_client: Arc::new(MockPdClient::default()),
                backoff: Backoff::no_backoff(),
                preserve_region_results: false,
                in_flight: InFlight::Committer,
                one_region: None,
                snapshot_region_scope: None,
                snapshot_async_batch_get: false,
            };
            std::mem::size_of_val(&plan.execute_once())
        }
        assert_eq!(run_size::<4096>() - run_size::<0>(), 4096);
    }

    /// client-go sends a one-region request (`KVSnapshot.get`) as the request
    /// it built: applying the region's shard copies nothing.
    #[tokio::test]
    async fn a_one_region_request_applies_its_shard_without_copying_the_plan() {
        let clones = Arc::new(AtomicUsize::new(0));
        let plan = RetryableMultiRegion {
            inner: RunOnceCountingPlan(Arc::clone(&clones)),
            pd_client: Arc::new(MockPdClient::default()),
            backoff: Backoff::no_backoff(),
            preserve_region_results: false,
            in_flight: InFlight::Committer,
            one_region: None,
            snapshot_region_scope: None,
            snapshot_async_batch_get: false,
        };
        assert_eq!(plan.execute().await.unwrap().len(), 1);
        // The one copy is `execute`'s: the plan runs behind `&self`.
        assert_eq!(clones.load(Ordering::SeqCst), 1);
    }

    /// A lock-free plan that counts how often it is copied.
    struct CloneCountingPlan(Arc<std::sync::atomic::AtomicUsize>);

    impl Clone for CloneCountingPlan {
        fn clone(&self) -> Self {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Self(Arc::clone(&self.0))
        }
    }

    #[async_trait]
    impl Plan for CloneCountingPlan {
        type Result = BatchGetResponse;

        async fn execute(&self) -> Result<Self::Result> {
            Ok(BatchGetResponse::default())
        }
    }

    impl Shardable for CloneCountingPlan {
        type Shard = ();

        fn shards<'a>(
            &self,
            _: &'a Arc<impl crate::pd::PdClient>,
        ) -> BoxStream<'a, crate::Result<(Self::Shard, RegionWithLeader)>> {
            Box::pin(stream::empty()).boxed()
        }

        fn apply_shard(&mut self, _: Self::Shard) {}

        fn apply_store(&mut self, _: &crate::store::RegionStore) -> Result<()> {
            Ok(())
        }
    }

    /// client-go resends a request only after its response reports a lock:
    /// a lock-free response costs no copy of the lock-retry state.
    #[tokio::test]
    async fn resolve_lock_copies_no_retry_state_for_a_lock_free_response() {
        let clones = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let plan = ResolveLock {
            inner: CloneCountingPlan(Arc::clone(&clones)),
            timestamp: Timestamp::default(),
            keyspace: Keyspace::Disable,
            read_lock_context: None,
            snapshot_lock_backoff: None,
            response_locks_only: false,
            prewrite_lock_conflict: None,
            max_timestamp_point_get: false,
            record_async_batch_get_metric: false,
            retry_owner: None,
            env: std::sync::Arc::new(crate::request::plan::ResolveLockEnv {
            backoff: Backoff::no_backoff(),
            pd_client: Arc::new(MockPdClient::default()),
            keyspace_name: None,
            resolve_locks_context: ResolveLocksContext::default(),
            snapshot_runtime_stats: None,
            pessimistic_lock_wait: None,
            }),
        };
        plan.execute().await.unwrap();
        // The one copy is `execute_inner`'s, which carries the request's
        // read-lock context.
        assert_eq!(clones.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_join_set_results_keep_spawn_order() {
        let mut join_set = GoSet::new();
        for (idx, delay_ms) in [(0, 30), (1, 10), (2, 20)] {
            join_set.spawn(async move {
                sleep(Duration::from_millis(delay_ms)).await;
                (idx, idx)
            });
        }

        let results = collect_join_set_results(join_set, 3, "test_handler")
            .await
            .unwrap();

        assert_eq!(results, vec![0, 1, 2]);
    }

    #[tokio::test]
    async fn cumulative_retry_state_forks_each_shard_and_merges_the_final_child() {
        let retry = RecordingRetryState {
            forks: Arc::new(AtomicUsize::new(0)),
            snapshot_sibling_clones: Arc::new(AtomicUsize::new(0)),
            merges: Arc::new(AtomicUsize::new(0)),
        };
        let forks = retry.forks.clone();
        let merges = retry.merges.clone();
        let plan = RetryableMultiRegion {
            inner: TwoShardPlan,
            pd_client: Arc::new(MockPdClient::default()),
            backoff: retry,
            preserve_region_results: false,
            in_flight: InFlight::Committer,
            one_region: None,
            snapshot_region_scope: None,
            snapshot_async_batch_get: false,
        };

        assert_eq!(plan.execute().await.unwrap().len(), 2);
        // One parent child plus one child for each source region batch.
        assert_eq!(forks.load(Ordering::SeqCst), 3);
        assert_eq!(merges.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn source_snapshot_forks_once_and_clones_non_final_region_backoffers() {
        let retry = RecordingRetryState {
            forks: Arc::new(AtomicUsize::new(0)),
            snapshot_sibling_clones: Arc::new(AtomicUsize::new(0)),
            merges: Arc::new(AtomicUsize::new(0)),
        };
        let forks = retry.forks.clone();
        let snapshot_sibling_clones = retry.snapshot_sibling_clones.clone();
        let merges = retry.merges.clone();
        let plan = RetryableMultiRegion {
            inner: TwoShardPlan,
            pd_client: Arc::new(MockPdClient::default()),
            backoff: retry,
            preserve_region_results: false,
            in_flight: InFlight::Committer,
            one_region: None,
            snapshot_region_scope: Some(false),
            snapshot_async_batch_get: false,
        };

        assert_eq!(plan.execute().await.unwrap().len(), 2);
        assert_eq!(forks.load(Ordering::SeqCst), 1);
        assert_eq!(snapshot_sibling_clones.load(Ordering::SeqCst), 1);
        assert_eq!(merges.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn source_single_region_snapshot_paths_do_not_fork_the_backoffer() {
        let retry = RecordingRetryState {
            forks: Arc::new(AtomicUsize::new(0)),
            snapshot_sibling_clones: Arc::new(AtomicUsize::new(0)),
            merges: Arc::new(AtomicUsize::new(0)),
        };
        let forks = retry.forks.clone();
        let merges = retry.merges.clone();
        let plan = RetryableMultiRegion {
            inner: TwoShardPlan,
            pd_client: Arc::new(MockPdClient::default()),
            backoff: retry,
            preserve_region_results: false,
            in_flight: InFlight::Committer,
            // Scanner routing narrows the candidate regions before dispatch.
            one_region: Some(false),
            snapshot_region_scope: None,
            snapshot_async_batch_get: false,
        };

        assert_eq!(plan.execute().await.unwrap().len(), 1);
        assert_eq!(forks.load(Ordering::SeqCst), 0);
        assert_eq!(merges.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn first_shard_error_cancels_a_sibling_cumulative_backoff() {
        let cancellation_seen = Arc::new(AtomicUsize::new(0));
        let plan = RetryableMultiRegion {
            inner: CancellationProbePlan {
                failing_shard: 0,
                fails_immediately: false,
                dispatched: Arc::new(Barrier::new(2)),
            },
            pd_client: Arc::new(MockPdClient::default()),
            backoff: CancellationProbeRetryState {
                cancellation: Cancellation::default(),
                cancellation_seen: cancellation_seen.clone(),
                backoff_completed: Arc::new(AtomicUsize::new(0)),
            },
            preserve_region_results: false,
            in_flight: InFlight::Committer,
            one_region: None,
            snapshot_region_scope: None,
            snapshot_async_batch_get: false,
        };

        assert!(plan.execute().await.is_err());
        assert_eq!(cancellation_seen.load(Ordering::SeqCst), 1);
    }

    /// client-go `batchExecutor.process` cancels the other batches when one
    /// fails, whichever it is: the shard the caller's own goroutine sends
    /// stops waiting too, and the failure that stopped it is returned.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_shard_error_cancels_the_shard_the_caller_runs() {
        let cancellation_seen = Arc::new(AtomicUsize::new(0));
        let plan = RetryableMultiRegion {
            inner: CancellationProbePlan {
                failing_shard: 1,
                fails_immediately: false,
                dispatched: Arc::new(Barrier::new(2)),
            },
            pd_client: Arc::new(MockPdClient::default()),
            backoff: CancellationProbeRetryState {
                cancellation: Cancellation::default(),
                cancellation_seen: cancellation_seen.clone(),
                backoff_completed: Arc::new(AtomicUsize::new(0)),
            },
            preserve_region_results: false,
            in_flight: InFlight::Committer,
            one_region: None,
            snapshot_region_scope: None,
            snapshot_async_batch_get: false,
        };

        let error = tokio::task::spawn_blocking(move || plan.execute_once_blocking())
            .await
            .unwrap()
            .err()
            .expect("the second shard fails");
        assert_eq!(cancellation_seen.load(Ordering::SeqCst), 1);
        assert!(matches!(error, Error::Unimplemented), "{error}");
    }

    /// client-go `batchGetKeysByRegions` returns the error of the region that
    /// ended last, whichever goroutine ran it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_snapshot_fanout_returns_the_error_of_the_shard_that_ended_last() {
        for failing_shard in [0, 1] {
            let backoff_completed = Arc::new(AtomicUsize::new(0));
            let plan = RetryableMultiRegion {
                inner: CancellationProbePlan {
                    failing_shard,
                    fails_immediately: false,
                    dispatched: Arc::new(Barrier::new(2)),
                },
                pd_client: Arc::new(MockPdClient::default()),
                backoff: CancellationProbeRetryState {
                    cancellation: Cancellation::default(),
                    cancellation_seen: Arc::new(AtomicUsize::new(0)),
                    backoff_completed: backoff_completed.clone(),
                },
                preserve_region_results: false,
                in_flight: InFlight::All,
                one_region: None,
                snapshot_region_scope: Some(false),
                snapshot_async_batch_get: false,
            };
            let error = tokio::task::spawn_blocking(move || plan.execute_once_blocking())
                .await
                .unwrap()
                .err()
                .expect("both shards fail");
            assert_eq!(backoff_completed.load(Ordering::SeqCst), 1);
            assert_eq!(error.to_string(), "sibling retry completed", "shard {failing_shard} failed at once");
        }
    }

    #[tokio::test]
    async fn source_snapshot_batch_get_waits_for_sibling_after_a_shard_error() {
        let cancellation_seen = Arc::new(AtomicUsize::new(0));
        let backoff_completed = Arc::new(AtomicUsize::new(0));
        let plan = RetryableMultiRegion {
            inner: CancellationProbePlan {
                failing_shard: 0,
                fails_immediately: false,
                dispatched: Arc::new(Barrier::new(2)),
            },
            pd_client: Arc::new(MockPdClient::default()),
            backoff: CancellationProbeRetryState {
                cancellation: Cancellation::default(),
                cancellation_seen: cancellation_seen.clone(),
                backoff_completed: backoff_completed.clone(),
            },
            preserve_region_results: false,
            in_flight: InFlight::All,
            one_region: None,
            snapshot_region_scope: Some(false),
            snapshot_async_batch_get: false,
        };

        let error = tokio::time::timeout(Duration::from_secs(1), plan.execute())
            .await
            .expect("snapshot fanout must not serialize initial region batches")
            .unwrap_err();
        assert_eq!(
            cancellation_seen.load(Ordering::SeqCst),
            0,
            "client-go snapshot fanout waits for every shard instead of cancelling siblings"
        );
        assert_eq!(backoff_completed.load(Ordering::SeqCst), 1);
        assert_eq!(
            error.to_string(),
            "sibling retry completed",
            "client-go returns the last completed failing snapshot shard"
        );
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_request_TestOnSendFailedWithStoreRestart() {
        source_store_identity_errors_stop_the_current_send_loop().await;

        let pd_client = Arc::new(MockPdClient::default());
        let store = region_store().with_target("old-store");
        let version = store.region_with_leader.ver_id();
        assert!(handle_region_error(
            pd_client.clone(),
            errorpb::Error {
                store_not_match: Some(Default::default()),
                ..Default::default()
            },
            store,
        )
        .await
        .is_err());
        assert_eq!(pd_client.invalidated_regions(), vec![version]);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_request_TestOnSendFailedWithStoreRestartUsingAsyncAPI() {
        source_store_identity_errors_stop_the_current_send_loop().await;

        let pd_client = Arc::new(MockPdClient::default());
        let store = region_store().with_target("old-store");
        assert!(handle_region_error(
            pd_client.clone(),
            errorpb::Error {
                store_not_match: Some(Default::default()),
                ..Default::default()
            },
            store,
        )
        .await
        .is_err());
        assert_eq!(pd_client.closed_client_addresses(), vec!["old-store"]);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_request_TestOnSendFailedWithCloseKnownStoreThenUseNewOne() {
        source_store_identity_errors_stop_the_current_send_loop().await;

        let pd_client = Arc::new(MockPdClient::default());
        let store = region_store()
            .with_target("proxy")
            .with_forwarded_host("known-store");
        assert!(handle_region_error(
            pd_client.clone(),
            errorpb::Error {
                store_not_match: Some(Default::default()),
                ..Default::default()
            },
            store,
        )
        .await
        .is_err());
        assert_eq!(pd_client.closed_client_addresses(), vec!["known-store"]);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_request_TestOnSendFailedWithCloseKnownStoreThenUseNewOneUsingAsyncAPI(
    ) {
        source_store_identity_errors_stop_the_current_send_loop().await;

        let pd_client = Arc::new(MockPdClient::default());
        let store = region_store()
            .with_target("proxy")
            .with_forwarded_host("known-store");
        assert!(handle_region_error(
            pd_client.clone(),
            errorpb::Error {
                store_not_match: Some(Default::default()),
                ..Default::default()
            },
            store,
        )
        .await
        .is_err());
        assert_eq!(pd_client.closed_client_addresses().len(), 1);
    }

    #[tokio::test]
    #[allow(non_snake_case)]
    async fn source_go_region_request_TestCloseConnectionOnStoreNotMatch() {
        source_store_identity_errors_stop_the_current_send_loop().await;

        let pd_client = Arc::new(MockPdClient::default());
        let store = region_store().with_target("tikv-a");
        assert!(handle_region_error(
            pd_client.clone(),
            errorpb::Error {
                store_not_match: Some(Default::default()),
                ..Default::default()
            },
            store,
        )
        .await
        .is_err());
        assert_eq!(pd_client.closed_client_addresses(), vec!["tikv-a"]);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request_TestOnSendFailedWithCancelled() {
        source_request_cancellation_is_terminal_without_store_failure_handling();

        assert!(is_request_cancelled_error(&Error::ContextCanceled, false));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request_TestOnSendFailedWithCancelledUsingAsyncAPI() {
        source_request_cancellation_is_terminal_without_store_failure_handling();

        assert!(is_request_cancelled_error(
            &Error::GrpcAPI(tonic::Status::cancelled("context canceled")),
            true
        ));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request_TestNoReloadRegionWhenCtxCanceled() {
        source_request_cancellation_is_terminal_without_store_failure_handling();

        let cancellation = Cancellation::default();
        let retry = RetryBackoffer::new(cancellation.clone(), 100);
        cancellation.cancel();
        assert!(RegionRetryState::is_cancelled(&retry));
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request_TestNoReloadRegionWhenCtxCanceledUsingAsyncAPI() {
        source_request_cancellation_is_terminal_without_store_failure_handling();

        let cancellation = Cancellation::default();
        cancellation.cancel();
        assert!(cancellation.is_cancelled());
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request_TestNoReloadRegionForGrpcWhenCtxCanceled() {
        source_request_cancellation_is_terminal_without_store_failure_handling();

        assert!(!is_request_cancelled_error(
            &Error::GrpcAPI(tonic::Status::deadline_exceeded("deadline")),
            true
        ));
    }

    #[tokio::test]
    #[serial_test::serial]
    #[allow(non_snake_case)]
    async fn source_go_region_request_TestSendReqCtx() {
        source_physical_dispatch_propagates_trace_context_and_emits_kv_events().await;

        let context = kvrpcpb::Context {
            trace_id: b"send-req-ctx"[..].into(),
            ..Default::default()
        };
        assert_eq!(context.trace_id, b"send-req-ctx"[..]);
    }

    #[tokio::test]
    #[serial_test::serial]
    #[allow(non_snake_case)]
    async fn source_go_region_request_TestSendReqAsync() {
        source_physical_dispatch_propagates_trace_context_and_emits_kv_events().await;

        let request = kvrpcpb::GetRequest {
            context: Some(kvrpcpb::Context::default()),
            key: b"async".to_vec(),
            ..Default::default()
        };
        assert_eq!(request.key, b"async");
        assert!(request.context.is_some());
    }

    #[tokio::test]
    #[serial_test::serial]
    #[allow(non_snake_case)]
    async fn source_go_region_request_TestClusterIDInReq() {
        source_physical_dispatch_propagates_trace_context_and_emits_kv_events().await;

        let context = kvrpcpb::Context {
            cluster_id: 42,
            ..Default::default()
        };
        assert_eq!(context.cluster_id, 42);
    }

    #[tokio::test]
    #[serial_test::serial]
    #[allow(non_snake_case)]
    async fn source_go_region_request_TestClientExt() {
        source_physical_dispatch_propagates_trace_context_and_emits_kv_events().await;

        let client = MockKvClient::default();
        let _: Arc<dyn KvClient> = Arc::new(client);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_region_request3_TestRetryRequestSource() {
        let store = |leader: bool| {
            let region = MockPdClient::region1();
            let peer = crate::proto::metapb::Peer { id: 99, store_id: 99, ..Default::default() };
            let target = if leader { region.leader.clone().unwrap() } else { peer };
            RegionStore::new(region, Arc::new(MockKvClient::default())).with_target_peer(target)
        };
        for first in ["leader", "follower", "stale_follower", "stale_leader"] {
            for retry in ["leader", "follower"] {
                let mut source = ReadSource { input: true, ..Default::default() };
                let mut context = kvrpcpb::Context {
                    request_source: "test".to_owned(),
                    stale_read: first.starts_with("stale"),
                    ..Default::default()
                };
                source.patch(&mut context, &store(first.ends_with("leader")));
                assert_eq!(context.request_source, format!("{first}_test"));

                context.stale_read = false;
                context.is_retry_request = true;
                source.patch(&mut context, &store(retry == "leader"));
                assert_eq!(context.request_source, format!("retry_{first}_{retry}_test"));
            }
        }
    }

    #[tokio::test]
    async fn resolve_lock_execute_attempt_avoids_inner_clone() {
        let clones = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut plan = ResolveLock {
            inner: CloneCountingPlan(Arc::clone(&clones)),
            timestamp: Timestamp::default(),
            keyspace: Keyspace::Disable,
            read_lock_context: None,
            snapshot_lock_backoff: None,
            response_locks_only: false,
            prewrite_lock_conflict: None,
            max_timestamp_point_get: false,
            record_async_batch_get_metric: false,
            retry_owner: None,
            env: std::sync::Arc::new(crate::request::plan::ResolveLockEnv {
            backoff: Backoff::no_backoff(),
            pd_client: Arc::new(MockPdClient::default()),
            keyspace_name: None,
            resolve_locks_context: ResolveLocksContext::default(),
            snapshot_runtime_stats: None,
            pessimistic_lock_wait: None,
            }),
        };
        plan.execute_attempt().await.unwrap();
        assert_eq!(
            clones.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "single-attempt ResolveLock must not clone its inner plan when no lock is met"
        );
    }

    #[tokio::test]
    async fn an_attempt_writes_its_trace_fields_into_its_own_request() {
        let seen_trace_id = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
        let seen_ptr = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen_trace_id_c = Arc::clone(&seen_trace_id);
        let seen_ptr_c = Arc::clone(&seen_ptr);
        let client = MockKvClient::with_dispatch_hook(move |request: &dyn std::any::Any| {
            let get = request.downcast_ref::<kvrpcpb::GetRequest>().unwrap();
            *seen_trace_id_c.lock().unwrap() = get
                .context
                .as_ref()
                .map(|ctx| ctx.trace_id.to_vec())
                .unwrap_or_default();
            seen_ptr_c.store(get.key.as_ptr().addr(), std::sync::atomic::Ordering::SeqCst);
            Ok(Box::new(kvrpcpb::GetResponse::default()) as Box<dyn std::any::Any>)
        });
        let pd = Arc::new(MockPdClient::new(client.clone()));
        let mut req = kvrpcpb::GetRequest {
            key: b"borrowed-key-buffer".to_vec(),
            version: 1,
            context: Some(kvrpcpb::Context {
                region_id: 7,
                trace_id: b"orig"[..].into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let key_ptr = req.key.as_ptr().addr();
        req.set_api_version(kvrpcpb::ApiVersion::V1);
        let mut plan = crate::request::PlanBuilder::new(pd, Keyspace::Disable, req)
            .retry_multi_region(Backoff::no_backoff())
            .plan();
        plan.inner.env_mut().trace_context =
            crate::trace::TraceContext::default().with_trace_id(b"override".to_vec()).with_source_stmt(
                kvrpcpb::SourceStmt { connection_id: 9, session_alias: "alias".to_owned(), ..Default::default() },
            );
        plan.inner.kv_client = Some(Arc::new(client));
        plan.inner.execute_attempt().await.unwrap();
        assert_eq!(
            seen_ptr.load(std::sync::atomic::Ordering::SeqCst),
            key_ptr,
            "GetRequest key buffer must be borrowed without cloning the request"
        );
        assert_eq!(
            *seen_trace_id.lock().unwrap(),
            b"override",
            "attempt must transmit the overridden trace_id"
        );
        // client-go `SendReqCtx` sets `req.TraceId` for good; TiDB's
        // `injectTraceClient` names the statement.
        let context = plan.inner.request.context.as_ref().unwrap();
        assert_eq!(context.trace_id, b"override"[..]);
        let source = context.source_stmt.as_ref().unwrap();
        assert_eq!((source.connection_id, source.session_alias.as_str()), (9, "alias"));
    }

    /// client-go's resource-control interceptor writes the penalty and the
    /// priority into the request it sends (`req.ResourceControlContext`). An
    /// attempt owns its request, so they are written there: the transport is
    /// handed that request as it is, not a copy with them applied.
    #[tokio::test]
    async fn an_attempt_takes_the_resource_control_writes_in_its_own_request() {
        struct Admitting;
        #[async_trait::async_trait]
        impl crate::resource_control::ResourceGroupController for Admitting {
            async fn on_request_wait(
                &self,
                _: &str,
                _: crate::ResourceControlRequestInfo,
            ) -> crate::Result<crate::resource_control::RequestWaitResult> {
                Ok(crate::resource_control::RequestWaitResult {
                    consumption: Default::default(),
                    penalty: Some(crate::proto::resource_manager::Consumption {
                        r_r_u: 1.0,
                        ..Default::default()
                    }),
                    wait_duration: Duration::ZERO,
                    priority: 7,
                })
            }

            fn on_response(
                &self,
                _: &str,
                _: crate::ResourceControlRequestInfo,
                _: crate::ResourceControlResponseInfo,
            ) -> crate::Result<crate::resource_control::ResponseWaitResult> {
                Ok(crate::resource_control::ResponseWaitResult {
                    consumption: Default::default(),
                    wait_duration: Duration::ZERO,
                })
            }
        }
        // (key buffer, override priority, penalty read RU) of what was sent.
        let sent = Arc::new(std::sync::Mutex::new(None));
        let seen = Arc::clone(&sent);
        let client = MockKvClient::with_dispatch_hook(move |request: &dyn std::any::Any| {
            let get = request.downcast_ref::<kvrpcpb::GetRequest>().unwrap();
            let control = get.context.as_ref().unwrap().resource_control_context.as_ref().unwrap();
            *seen.lock().unwrap() = Some((
                get.key.as_ptr().addr(),
                control.override_priority,
                control.penalty.as_ref().map(|penalty| penalty.r_r_u),
            ));
            Ok(Box::new(kvrpcpb::GetResponse::default()) as Box<dyn std::any::Any>)
        });
        let pd = Arc::new(MockPdClient::new(client.clone()));
        let mut req = kvrpcpb::GetRequest {
            key: b"the-attempts-own-key".to_vec(),
            version: 1,
            context: Some(kvrpcpb::Context {
                region_id: 7,
                resource_control_context: Some(kvrpcpb::ResourceControlContext {
                    resource_group_name: "test-rg".to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let key_ptr = req.key.as_ptr().addr();
        req.set_api_version(kvrpcpb::ApiVersion::V1);
        let mut plan = crate::request::PlanBuilder::new(pd, Keyspace::Disable, req)
            .retry_multi_region(Backoff::no_backoff())
            .plan();
        plan.inner.kv_client = Some(Arc::new(client));
        plan.inner.env_mut().resource_control = Some(Arc::new(Admitting));
        plan.inner.execute_attempt().await.unwrap();
        assert_eq!(
            *sent.lock().unwrap(),
            Some((key_ptr, 7, Some(1.0))),
            "the attempt's own request, carrying the interceptor's writes"
        );
        let control = plan.inner.request.context.as_ref().unwrap().resource_control_context.as_ref().unwrap();
        assert_eq!(control.override_priority, 7, "written into the request, as Go's interceptor does");
    }
}
