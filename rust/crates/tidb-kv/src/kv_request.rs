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

//! Go `pkg/kv`'s built `kv.Request` as it crosses `kv.Client.Send`: the
//! request metadata DistSQL's builder produces, and the explicit transport
//! binding that retains request-local cancellation, statement attribution and
//! the send timestamp. Region routing and wire encoding belong to the
//! concrete coprocessor transport and request envelope.

use std::ops::{Deref, DerefMut};
use std::{sync::Arc, time::Instant};

use tidb_paging::{MIN_ALLOWED_MAX_PAGING_SIZE, MIN_PAGING_SIZE};

use crate::{CancelHandle, Paging, Request, RequestSource, StatementKvContext};
use tidb_tiflash::ReplicaRead;

/// DistSQL-only metadata attached to the canonical `pkg/kv.Request`.
///
/// All KV request fields live in [`Request`]. This wrapper carries
/// only TiFlash's client-send selection policy, which is not a field of Go
/// `kv.Request`.
#[derive(Clone)]
pub struct KvRequestMetadata {
    request: Request,
    /// TiFlash node-selection policy projected into client-send metadata.
    pub tiflash_replica_read: ReplicaRead,
}

impl Default for KvRequestMetadata {
    fn default() -> Self {
        let mut request = Request::default();
        // Go `DefTiDBEnablePaging` and `pkg/util/paging`'s bounds, the
        // defaults of DistSQL's `PagingConfig`.
        request.paging = Paging {
            enabled: true,
            min_size: MIN_PAGING_SIZE,
            max_size: MIN_ALLOWED_MAX_PAGING_SIZE,
            size_bytes: 0,
        };
        Self {
            request,
            tiflash_replica_read: ReplicaRead::default(),
        }
    }
}

impl KvRequestMetadata {
    /// Wraps one canonical KV request with default DistSQL-only metadata.
    #[must_use]
    pub fn from_request(request: Request) -> Self {
        Self {
            request,
            tiflash_replica_read: ReplicaRead::default(),
        }
    }

    /// Consumes the wrapper and returns the canonical KV request.
    #[must_use]
    pub fn into_request(self) -> Request {
        self.request
    }
}

impl Deref for KvRequestMetadata {
    type Target = Request;

    fn deref(&self) -> &Self::Target {
        &self.request
    }
}

impl DerefMut for KvRequestMetadata {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.request
    }
}

impl std::fmt::Debug for KvRequestMetadata {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("KvRequestMetadata")
            .field("request_type", &self.request_type)
            .field("start_ts", &self.start_ts)
            .field(
                "range_count",
                &self
                    .key_ranges
                    .as_ref()
                    .map(|ranges| ranges.total_range_count()),
            )
            .field("store_type", &self.store_type)
            .field("connection_id", &self.connection_id)
            .finish_non_exhaustive()
    }
}

/// A proof that a caller owns a transport capable of taking this request.
///
/// This marker intentionally has no endpoint, region, protobuf, or RPC
/// fields.  Those belong to the TiKV client owner, not the DistSQL
/// request metadata leaf.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TransportBinding;

impl TransportBinding {
    /// Creates an opaque binding marker for a transport owner.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

/// Errors produced while claiming or consuming a transport request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransportRequestError {
    /// `bind` was called on a request that already has a transport owner.
    AlreadyBound,
    /// A send/consume operation was attempted before a transport owner was
    /// attached.
    Unbound,
    /// Supplied region/bucket topology is malformed or does not cover every
    /// request range.
    InvalidRegionTopology,
}

/// The session tracker a request carries, printed by its label.
#[derive(Clone)]
struct SessionMemTracker(Arc<tidb_memory::Tracker>);

impl std::fmt::Debug for SessionMemTracker {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "Tracker({})", self.0.label())
    }
}

/// Go `*tikvstore.Variables` as `SessionVars.KVVars` holds it: one value the
/// session's requests share.
#[derive(Clone, Default)]
pub struct KvVars(pub Arc<tikv_client::Variables>);

impl KvVars {
    /// Whether `vars` holds the same settings and kill signal.
    #[must_use]
    pub fn same(&self, vars: &tikv_client::Variables) -> bool {
        let kept = &self.0;
        kept.backoff_lock_fast == vars.backoff_lock_fast
            && kept.backoff_weight == vars.backoff_weight
            && kept.disable_txn_file == vars.disable_txn_file
            && kept.txn_file_min_mutation_size == vars.txn_file_min_mutation_size
            && Arc::ptr_eq(&kept.killed, &vars.killed)
    }
}

impl std::fmt::Debug for KvVars {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("KvVars")
            .field("backoff_lock_fast", &self.0.backoff_lock_fast)
            .field("backoff_weight", &self.0.backoff_weight)
            .finish_non_exhaustive()
    }
}

/// Immutable request metadata plus an explicit transport binding state.
///
/// `bind` returns a new snapshot rather than mutating the original request.
/// This mirrors the source ownership split: request construction is finished
/// before `kv.Client.Send` receives the request, and a client cannot
/// accidentally mutate the metadata while claiming transport ownership.
#[derive(Clone)]
pub struct TransportRequest {
    metadata: Arc<KvRequestMetadata>,
    rpc_interceptor: crate::option::RpcInterceptorOption,
    /// Go's statement ctx values (`util.RUDetailsCtxKey`,
    /// `util.ExecDetailsKey`) the copr worker's `bo.GetCtx()` carries to
    /// every send.
    kv_context: StatementKvContext,
    /// Go `kv.Client.Send` vars, retained by every region worker.
    variables: Option<Arc<tikv_client::Variables>>,
    cop_lite_worker: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// Go `kv.ClientSendOption.SessionMemTracker` and
    /// `EnabledRateLimitAction`: the tracker the coprocessor iterator's
    /// `rateLimitAction` joins, and whether that action may act.
    session_mem_tracker: Option<SessionMemTracker>,
    enabled_rate_limit_action: bool,
    /// Go `kv.ClientSendOption.AppendWarning`.
    append_warning: Option<AppendWarning>,
    execution_cancellation: Arc<CancelHandle>,
    request_cancellation: Option<Arc<CancelHandle>>,
    bound_at: Option<Instant>,
    binding: Option<TransportBinding>,
}

impl std::fmt::Debug for TransportRequest {
    /// Go `kv.Client.Send`: diagnostic metadata without opaque variable callbacks.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TransportRequest")
            .field("metadata", &self.metadata)
            .field("rpc_interceptor", &self.rpc_interceptor)
            .field("kv_context", &self.kv_context)
            .field(
                "backoff_weight",
                &self.variables.as_ref().map(|v| v.backoff_weight),
            )
            .field("cop_lite_worker", &self.cop_lite_worker)
            .field("session_mem_tracker", &self.session_mem_tracker)
            .field("enabled_rate_limit_action", &self.enabled_rate_limit_action)
            .field("append_warning", &self.append_warning)
            .field("execution_cancellation", &self.execution_cancellation)
            .field("request_cancellation", &self.request_cancellation)
            .field("bound_at", &self.bound_at)
            .field("binding", &self.binding)
            .finish()
    }
}

/// Go `kv.ClientSendOption.AppendWarning`: the statement's warning sink.
#[derive(Clone)]
pub struct AppendWarning(pub Arc<dyn Fn(String) + Send + Sync>);

impl std::fmt::Debug for AppendWarning {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("AppendWarning")
    }
}

impl TransportRequest {
    /// Creates an unbound transport request from built request metadata.
    #[must_use]
    pub fn new(metadata: KvRequestMetadata, execution_cancellation: Arc<CancelHandle>) -> Self {
        Self {
            metadata: Arc::new(metadata),
            rpc_interceptor: Default::default(),
            kv_context: StatementKvContext::default(),
            variables: None,
            cop_lite_worker: None,
            session_mem_tracker: None,
            enabled_rate_limit_action: false,
            append_warning: None,
            execution_cancellation,
            request_cancellation: None,
            bound_at: None,
            binding: None,
        }
    }

    /// Go `option.AppendWarning = dctx.AppendWarning` (a `kv.TiFlash`
    /// request's).
    #[must_use]
    pub fn with_append_warning(mut self, append_warning: AppendWarning) -> Self {
        self.append_warning = Some(append_warning);
        self
    }

    /// Go `option.AppendWarning(warn)`; nothing without a sink.
    pub fn append_warning(&self) -> Option<AppendWarning> {
        self.append_warning.clone()
    }

    /// Shares Go's statement-scoped TryCopLiteWorker across this statement's
    /// readers. It is local execution ownership, never serialized to TiKV.
    #[must_use]
    pub fn with_cop_lite_worker(mut self, token: Arc<std::sync::atomic::AtomicBool>) -> Self {
        self.cop_lite_worker = Some(token);
        self
    }

    /// Go `ClientSendOption{SessionMemTracker, EnabledRateLimitAction}`.
    #[must_use]
    pub fn with_session_mem_tracker(mut self, tracker: Arc<tidb_memory::Tracker>, enabled_rate_limit_action: bool) -> Self {
        self.session_mem_tracker = Some(SessionMemTracker(tracker));
        self.enabled_rate_limit_action = enabled_rate_limit_action;
        self
    }

    /// The session tracker and the rate-limit flag the send carries.
    #[must_use]
    pub fn session_mem_tracker(&self) -> (Option<Arc<tidb_memory::Tracker>>, bool) {
        (
            self.session_mem_tracker.as_ref().map(|tracker| Arc::clone(&tracker.0)),
            self.enabled_rate_limit_action,
        )
    }

    /// Go `WithSQLKvExecCounterInterceptor` on the request ctx: retains the
    /// statement interceptor through paging and worker copies.
    #[must_use]
    pub fn with_rpc_interceptor(mut self, interceptor: crate::option::RpcInterceptorOption) -> Self {
        self.rpc_interceptor = interceptor;
        self
    }

    /// The statement interceptor every send of this request runs under.
    #[must_use]
    pub fn rpc_interceptor(&self) -> crate::option::RpcInterceptorOption {
        self.rpc_interceptor.clone()
    }

    /// Carries the statement's ctx values -- its `RUDetails` and
    /// `ExecDetails` -- to every send of this request (Go `CopClient.Send`'s
    /// ctx, which `bo.GetCtx()` hands `SendReqCtx`).
    #[must_use]
    pub fn with_kv_context(mut self, kv_context: StatementKvContext) -> Self {
        self.kv_context = kv_context;
        self
    }

    /// Go `kv.Client.Send` vars: operation-specific client backoff parameters.
    #[must_use]
    pub fn with_variables(mut self, variables: Arc<tikv_client::Variables>) -> Self {
        self.variables = Some(variables);
        self
    }

    /// Go `kv.Client.Send` vars passed to each coprocessor worker.
    #[must_use]
    pub fn variables(&self) -> Option<Arc<tikv_client::Variables>> {
        self.variables.clone()
    }

    /// The statement's ctx values every send of this request carries.
    #[must_use]
    pub fn kv_context(&self) -> StatementKvContext {
        self.kv_context.clone()
    }

    /// The statement's shared TryCopLiteWorker token, when it has one.
    #[must_use]
    pub fn cop_lite_worker(&self) -> Option<Arc<std::sync::atomic::AtomicBool>> {
        self.cop_lite_worker.clone()
    }

    /// Returns the mandatory outer execution cancellation owner.
    #[must_use]
    pub const fn execution_cancellation(&self) -> &Arc<CancelHandle> {
        &self.execution_cancellation
    }

    /// Returns the one request-local authority minted at the send binding.
    pub fn request_cancellation(&self) -> Result<&Arc<CancelHandle>, TransportRequestError> {
        self.request_cancellation
            .as_ref()
            .ok_or(TransportRequestError::Unbound)
    }

    /// Returns the instant at which this request acquired its transport owner.
    pub fn bound_at(&self) -> Result<Instant, TransportRequestError> {
        self.bound_at.ok_or(TransportRequestError::Unbound)
    }

    /// Returns the immutable request metadata snapshot.
    #[must_use]
    pub fn metadata(&self) -> &KvRequestMetadata {
        &self.metadata
    }

    /// Builds the source resource-group tag from the first request key.
    ///
    /// This is a real pre-transport consumer of the canonical request
    /// envelope. It deliberately stops before `tikvrpc.Request`, which is
    /// encoded separately by the concrete transport.
    #[must_use]
    pub fn resource_group_tag(&self) -> Option<Vec<u8>> {
        let tagger = self.metadata.resource_group_tagger.as_ref()?;
        let first_key = self
            .metadata
            .key_ranges
            .as_ref()
            .and_then(|ranges| ranges.partitions().first())
            .and_then(|ranges| ranges.first())
            .map_or(&[][..], |range| range.start_key.as_slice());
        Some(tagger.encode_tag_with_key(first_key))
    }

    /// Returns whether a transport owner has been attached.
    #[must_use]
    pub const fn is_bound(&self) -> bool {
        self.binding.is_some()
    }

    /// Returns metadata only when a transport owner is attached.
    ///
    /// The error is deliberate: returning fake serialized bytes or silently
    /// treating an unbound request as sendable would bypass the query runtime
    /// transport boundary.
    pub fn metadata_for_send(&self) -> Result<&KvRequestMetadata, TransportRequestError> {
        if self.binding.is_some() {
            Ok(&self.metadata)
        } else {
            Err(TransportRequestError::Unbound)
        }
    }

    /// Retains the immutable metadata for a worker that outlives this bound request.
    ///
    /// # Errors
    /// Returns [`TransportRequestError::Unbound`] before the transport claims the request.
    pub fn shared_metadata_for_send(&self) -> Result<Arc<KvRequestMetadata>, TransportRequestError> {
        self.metadata_for_send()?;
        Ok(Arc::clone(&self.metadata))
    }

    /// Attaches an opaque transport owner without mutating this snapshot.
    pub fn bind(&self, binding: TransportBinding) -> Result<Self, TransportRequestError> {
        if self.binding.is_some() {
            return Err(TransportRequestError::AlreadyBound);
        }
        Ok(Self {
            metadata: Arc::clone(&self.metadata),
            rpc_interceptor: self.rpc_interceptor.clone(),
            kv_context: self.kv_context.clone(),
            variables: self.variables.clone(),
            cop_lite_worker: self.cop_lite_worker.clone(),
            session_mem_tracker: self.session_mem_tracker.clone(),
            enabled_rate_limit_action: self.enabled_rate_limit_action,
            append_warning: self.append_warning.clone(),
            execution_cancellation: Arc::clone(&self.execution_cancellation),
            request_cancellation: Some(self.execution_cancellation.request_child()),
            bound_at: Some(Instant::now()),
            binding: Some(binding),
        })
    }

    /// Binds a transport and atomically applies the source request-source
    /// mutation required by `Analyze` before the send boundary observes it.
    ///
    /// The original built request stays reusable, just as `bind` preserves
    /// immutable request ownership. A second binding remains an explicit
    /// error instead of silently replacing a transport's request source.
    pub fn bind_with_request_source(
        &self,
        binding: TransportBinding,
        request_source: RequestSource,
    ) -> Result<Self, TransportRequestError> {
        if self.binding.is_some() {
            return Err(TransportRequestError::AlreadyBound);
        }
        let mut metadata = self.metadata.as_ref().clone();
        metadata.request_source = request_source;
        Ok(Self {
            metadata: Arc::new(metadata),
            rpc_interceptor: self.rpc_interceptor.clone(),
            kv_context: self.kv_context.clone(),
            variables: self.variables.clone(),
            cop_lite_worker: self.cop_lite_worker.clone(),
            session_mem_tracker: self.session_mem_tracker.clone(),
            enabled_rate_limit_action: self.enabled_rate_limit_action,
            append_warning: self.append_warning.clone(),
            execution_cancellation: Arc::clone(&self.execution_cancellation),
            request_cancellation: Some(self.execution_cancellation.request_child()),
            bound_at: Some(Instant::now()),
            binding: Some(binding),
        })
    }
}
