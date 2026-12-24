// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use futures::stream::BoxStream;

use super::plan::PreserveShard;
use super::plan::ValidateSnapshotVisibility;
use crate::kv::ReplicaReadConfig;
use crate::locate::ReplicaSelectorState;
use crate::pd::PdClient;
use crate::region::RegionWithLeader;
use crate::request::plan::CleanupLocks;
use crate::request::plan::CountLockResolverAction;
use crate::request::Dispatch;
use crate::request::KvRequest;
use crate::request::Plan;
use crate::request::Process;
use crate::request::ProcessResponse;
use crate::request::ResolveLock;
use crate::retry::RetryConfig;
use crate::store::RegionStore;
use crate::store::Request;
use crate::Result;
use std::fmt::Debug;

macro_rules! impl_inner_shardable {
    () => {
        type Shard = P::Shard;

        fn request_source(&self) -> &str {
            self.inner.request_source()
        }

        fn shards<'a>(
            &self,
            pd_client: &'a Arc<impl PdClient>,
        ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
            self.inner.shards(pd_client)
        }

        fn take_shards<'a>(
            &mut self,
            pd_client: &'a Arc<impl PdClient>,
        ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
            self.inner.take_shards(pd_client)
        }

        fn take_shards_blocking(
            &mut self,
            pd_client: &Arc<impl PdClient>,
        ) -> Vec<Result<(Self::Shard, RegionWithLeader)>> {
            self.inner.take_shards_blocking(pd_client)
        }

        fn apply_shard(&mut self, shard: Self::Shard) {
            self.inner.apply_shard(shard);
        }

        /// Only the inner request differs per shard, and it builds its own
        /// shard copy without cloning what the shard replaces.
        fn clone_then_apply_shard(&self, shard: Self::Shard) -> Self
        where
            Self: Sized + Clone,
        {
            self.clone_with_inner(self.inner.clone_then_apply_shard(shard))
        }

        fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
            self.inner.apply_store(store)
        }

        fn point_key(&self) -> Option<&[u8]> {
            self.inner.point_key()
        }

        fn replica_read_config(&self) -> &ReplicaReadConfig {
            self.inner.replica_read_config()
        }

        fn replica_selector_state(&self) -> &ReplicaSelectorState {
            self.inner.replica_selector_state()
        }

        fn region_request_runtime_stats(&self) -> Option<Arc<$crate::RegionRequestRuntimeStats>> {
            self.inner.region_request_runtime_stats()
        }

        fn request_attempt_limiter(&self) -> Option<Arc<dyn $crate::RequestAttemptLimiter>> {
            self.inner.request_attempt_limiter()
        }

        fn set_region_request_runtime_stats(
            &mut self,
            stats: Option<Arc<$crate::RegionRequestRuntimeStats>>,
        ) {
            self.inner.set_region_request_runtime_stats(stats);
        }

        fn record_replica_attempt(&mut self, peer_id: u64) {
            self.inner.record_replica_attempt(peer_id);
        }

        fn record_replica_attempted_time(&mut self, peer_id: u64, duration: std::time::Duration) {
            self.inner.record_replica_attempted_time(peer_id, duration);
        }

        fn mark_replica_deadline_exceeded(&mut self, peer_id: u64) {
            self.inner.mark_replica_deadline_exceeded(peer_id);
        }

        fn add_pending_backoff(&mut self, store_id: u64, config: RetryConfig, reason: String) {
            self.inner.add_pending_backoff(store_id, config, reason);
        }

        fn take_pending_backoff(&mut self, store_id: u64) -> Option<(RetryConfig, String)> {
            self.inner.take_pending_backoff(store_id)
        }

        fn largest_pending_backoff(&self) -> Option<(RetryConfig, String)> {
            self.inner.largest_pending_backoff()
        }

        fn mark_retry_request(&mut self) {
            self.inner.mark_retry_request();
        }

        fn reset_replica_selector_state(&mut self) {
            self.inner.reset_replica_selector_state();
        }

        fn observe_grouping(&self, region_groups: usize, batches: usize, regroup: bool) {
            self.inner.observe_grouping(region_groups, batches, regroup);
        }

        fn observe_batch_backoff(&self, sleep_ms: u64, types: &[&'static str]) {
            self.inner.observe_batch_backoff(sleep_ms, types);
        }

        fn absorbs_forked_backoff(&self) -> bool {
            self.inner.absorbs_forked_backoff()
        }

        fn failure_cancels_others(&self) -> bool {
            self.inner.failure_cancels_others()
        }

        fn cancels_others(&self) {
            self.inner.cancels_others();
        }

        fn primary_goes_first(&self, shard: &Self::Shard) -> bool {
            self.inner.primary_goes_first(shard)
        }

        fn retries_undetermined_result(&self) -> bool {
            self.inner.retries_undetermined_result()
        }

        fn mark_replica_data_not_ready(&mut self, peer_id: u64) {
            self.inner.mark_replica_data_not_ready(peer_id);
        }

        fn record_busy_leader(
            &mut self,
            target_peer_id: u64,
            leader_peer_id: u64,
            estimated_wait_ms: u32,
        ) {
            self.inner
                .record_busy_leader(target_peer_id, leader_peer_id, estimated_wait_ms);
        }

        fn record_not_leader(&mut self, target_peer_id: u64, leader_peer_id: u64) {
            self.inner.record_not_leader(target_peer_id, leader_peer_id);
        }

        fn mark_replica_no_leader(&mut self, peer_id: u64) {
            self.inner.mark_replica_no_leader(peer_id);
        }

        fn record_server_busy(&mut self, peer_id: u64) {
            self.inner.record_server_busy(peer_id);
        }

        fn force_leader_after_flashback(&mut self) {
            self.inner.force_leader_after_flashback();
        }

        fn force_leader_after_region_not_found(&mut self, leader_peer_id: u64) -> bool {
            self.inner
                .force_leader_after_region_not_found(leader_peer_id)
        }

        fn is_read_request(&self) -> bool {
            self.inner.is_read_request()
        }

        fn is_interruptible(&self) -> bool {
            self.inner.is_interruptible()
        }

        fn max_execution_duration_ms(&self) -> u64 {
            self.inner.max_execution_duration_ms()
        }

        fn is_batched_coprocessor_read(&self) -> bool {
            self.inner.is_batched_coprocessor_read()
        }

        fn disable_stale_read_after_lock(&mut self) -> bool {
            self.inner.disable_stale_read_after_lock()
        }

        fn lock_retry_region(&self) -> Option<RegionWithLeader> {
            self.inner.lock_retry_region()
        }

        fn transaction_batch_trace(
            &self,
            region_id: u64,
        ) -> Option<$crate::trace::TransactionBatchTrace> {
            self.inner.transaction_batch_trace(region_id)
        }

        fn client_span_context(&self) -> Option<$crate::trace::ClientSpanContext> {
            self.inner.client_span_context()
        }
    };
}

pub trait Shardable {
    type Shard: Debug + Clone + Send + Sync;

    fn shards<'a>(
        &self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>>;

    /// Shards an owned single-use plan, allowing request implementations to
    /// move their key/mutation buffers directly into shard payloads without
    /// cloning when `apply_shard` / `clone_then_apply_shard` will replace them.
    fn take_shards<'a>(
        &mut self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        self.shards(pd_client)
    }

    /// [`Self::take_shards`] on the caller's goroutine: client-go groups a
    /// request's keys by region with a plain region-cache walk
    /// (`GroupSortedMutationsByRegion`). The default waits for the stream;
    /// the requests the synchronous 2PC sends group without it.
    fn take_shards_blocking(
        &mut self,
        pd_client: &Arc<impl PdClient>,
    ) -> Vec<Result<(Self::Shard, RegionWithLeader)>> {
        crate::go::block_on(futures::StreamExt::collect(self.take_shards(pd_client)))
    }

    fn apply_shard(&mut self, shard: Self::Shard);

    /// Implementation can skip unnecessary fields clone if fields will be overwritten by `apply_shard`.
    fn clone_then_apply_shard(&self, shard: Self::Shard) -> Self
    where
        Self: Sized + Clone,
    {
        let mut cloned = self.clone();
        cloned.apply_shard(shard);
        cloned
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()>;

    /// Logical request attribution carried through sharding wrappers to helper RPCs.
    fn request_source(&self) -> &str {
        ""
    }

    /// Stable source replica-selection settings retained across shard clones
    /// and retry wrappers. Attempt/error state remains selector-local.
    fn replica_read_config(&self) -> &ReplicaReadConfig {
        static DEFAULT: std::sync::LazyLock<ReplicaReadConfig> =
            std::sync::LazyLock::new(ReplicaReadConfig::default);
        &DEFAULT
    }

    /// The selector state a request's next route reads, borrowed: client-go's
    /// `replicaSelector` reads its own fields, it does not copy them per send.
    fn replica_selector_state(&self) -> &ReplicaSelectorState {
        static DEFAULT: std::sync::LazyLock<ReplicaSelectorState> =
            std::sync::LazyLock::new(ReplicaSelectorState::default);
        &DEFAULT
    }

    fn region_request_runtime_stats(&self) -> Option<Arc<crate::RegionRequestRuntimeStats>> {
        None
    }

    /// client-go `tikvrpc.Request.RequestAttemptLimiter`.
    fn request_attempt_limiter(&self) -> Option<Arc<dyn crate::RequestAttemptLimiter>> {
        None
    }

    fn set_region_request_runtime_stats(
        &mut self,
        _stats: Option<Arc<crate::RegionRequestRuntimeStats>>,
    ) {
    }

    fn record_replica_attempt(&mut self, _peer_id: u64) {}

    fn record_replica_attempted_time(&mut self, _peer_id: u64, _duration: std::time::Duration) {}

    fn mark_replica_deadline_exceeded(&mut self, _peer_id: u64) {}

    fn add_pending_backoff(&mut self, _store_id: u64, _config: RetryConfig, _reason: String) {}

    fn take_pending_backoff(&mut self, _store_id: u64) -> Option<(RetryConfig, String)> {
        None
    }

    fn largest_pending_backoff(&self) -> Option<(RetryConfig, String)> {
        None
    }

    /// Source `RegionRequestSender` marks every resend in the wire context.
    /// Plans without a TiKV request retain a no-op implementation.
    fn mark_retry_request(&mut self) {}

    /// Source `doActionOnMutations` builds a new `RegionRequestSender`, and
    /// with it a new replica selector, for every re-split batch. Plans that
    /// carry selector attempt state clear it here; the default carries none.
    fn reset_replica_selector_state(&mut self) {}

    /// client-go `doActionOnGroupMutations` grouped the request's keys into
    /// `region_groups` regions and `batches` batches: on the request's first
    /// grouping, and again (`regroup`) when a region error relocates a batch
    /// (`handleRegionError` running the action's `doActionOnMutations`).
    /// Only prewrite and pessimistic lock record it.
    fn observe_grouping(&self, _region_groups: usize, _batches: usize, _regroup: bool) {}

    /// client-go's batch executor finished one concurrent batch on its own
    /// Backoffer. Only prewrite records it.
    fn observe_batch_backoff(&self, _sleep_ms: u64, _types: &[&'static str]) {}

    /// Whether the caller's Backoffer takes over the final concurrent batch's
    /// forked one (client-go `UpdateUsingForked`); a 2PC action's batches do
    /// not.
    fn absorbs_forked_backoff(&self) -> bool {
        true
    }

    /// Whether the first shard to fail stops the others. Of the 2PC actions
    /// client-go's `batchExecutor.process` cancels only a prewrite's and a
    /// pipelined flush's batches; every batch of another action finishes.
    fn failure_cancels_others(&self) -> bool {
        true
    }

    /// This shard's failure is about to cancel the others: client-go stores
    /// `prewriteCancelled` before it calls `cancel`.
    fn cancels_others(&self) {}

    /// client-go `doActionOnGroupMutations`: whether `shard` holds the
    /// transaction's primary key and the action must finish there before it
    /// starts on the other batches.
    fn primary_goes_first(&self, _shard: &Self::Shard) -> bool {
        false
    }

    /// Whether the caller retries an `UndeterminedResult` region error like
    /// any other region miss (client-go's standard-2PC prewrite).
    fn retries_undetermined_result(&self) -> bool {
        false
    }

    fn mark_replica_data_not_ready(&mut self, _peer_id: u64) {}

    fn record_busy_leader(
        &mut self,
        _target_peer_id: u64,
        _leader_peer_id: u64,
        _estimated_wait_ms: u32,
    ) {
    }

    fn record_not_leader(&mut self, _target_peer_id: u64, _leader_peer_id: u64) {}

    fn mark_replica_no_leader(&mut self, _peer_id: u64) {}

    fn record_server_busy(&mut self, _peer_id: u64) {}

    fn force_leader_after_flashback(&mut self) {}

    fn force_leader_after_region_not_found(&mut self, _leader_peer_id: u64) -> bool {
        false
    }

    fn is_read_request(&self) -> bool {
        false
    }

    /// client-go `tikvrpc.Request.IsInterruptible` of the request this plan
    /// sends.
    fn is_interruptible(&self) -> bool {
        true
    }

    /// Source `MaxExecutionDurationMs` used to distinguish a caller's short
    /// configurable read timeout from an ordinary transport deadline.
    fn max_execution_duration_ms(&self) -> u64 {
        0
    }

    fn is_batched_coprocessor_read(&self) -> bool {
        false
    }

    /// Source `DisableStaleReadMeetLock` changes the next retry to a direct
    /// leader read. Plans without replica-routing state retain a no-op.
    fn disable_stale_read_after_lock(&mut self) -> bool {
        false
    }

    /// Region metadata used to rebuild a direct leader route after a stale
    /// read encounters a lock.
    fn lock_retry_region(&self) -> Option<RegionWithLeader> {
        None
    }

    #[doc(hidden)]
    fn transaction_batch_trace(
        &self,
        _region_id: u64,
    ) -> Option<crate::trace::TransactionBatchTrace> {
        None
    }

    /// Client span scope captured when the request was built, for shards
    /// that run in a task spawned outside that scope.
    #[doc(hidden)]
    fn client_span_context(&self) -> Option<crate::trace::ClientSpanContext> {
        None
    }

    /// Bind snapshot region and lock retries to one source Backoffer owner.
    #[doc(hidden)]
    fn set_snapshot_retry_owner(
        &mut self,
        _owner: Arc<tokio::sync::Mutex<crate::retry::RetryBackoffer>>,
    ) {
    }

    /// Narrow a source batch-get retry to keys whose item results were locked.
    fn retry_only_lock_keys(&mut self, _locks: &[crate::proto::kvrpcpb::LockInfo]) -> bool {
        false
    }

    /// Enable client-go async BatchGet outcome accounting for the first
    /// response of this initial concurrent shard.
    fn set_async_batch_get_metrics(&mut self, _enabled: bool) {}

    /// The one key a point request reads (client-go `KVSnapshot.get`'s `k`),
    /// which the retry loop locates directly instead of grouping keys by
    /// region.
    fn point_key(&self) -> Option<&[u8]> {
        None
    }
}

impl<P, Pr> Shardable for ProcessResponse<P, Pr>
where
    P: Plan + Shardable,
    Pr: Process<P::Result>,
{
    impl_inner_shardable!();

    fn set_snapshot_retry_owner(
        &mut self,
        owner: Arc<tokio::sync::Mutex<crate::retry::RetryBackoffer>>,
    ) {
        self.inner.set_snapshot_retry_owner(owner);
    }
}

impl<P> Shardable for CountLockResolverAction<P>
where
    P: Plan + Shardable,
{
    impl_inner_shardable!();

    fn set_snapshot_retry_owner(
        &mut self,
        owner: Arc<tokio::sync::Mutex<crate::retry::RetryBackoffer>>,
    ) {
        self.inner.set_snapshot_retry_owner(owner);
    }
}

pub trait Batchable {
    type Item;

    fn batches(items: Vec<Self::Item>, batch_size: u64) -> Vec<Vec<Self::Item>> {
        if items.is_empty() {
            return Vec::new();
        }
        if batch_size > 0 {
            let mut prefix_size = 0_u64;
            let mut fits_single_batch = true;
            for item in &items[..items.len() - 1] {
                prefix_size = prefix_size.saturating_add(Self::item_size(item));
                if prefix_size >= batch_size {
                    fits_single_batch = false;
                    break;
                }
            }
            if fits_single_batch {
                return vec![items];
            }
        }
        let mut batches: Vec<Vec<Self::Item>> = Vec::new();
        let mut batch: Vec<Self::Item> = Vec::new();
        let mut size = 0;

        for item in items {
            let item_size = Self::item_size(&item);
            if size >= batch_size {
                batches.push(batch);
                batch = Vec::new();
                size = 0;
            }
            size += item_size;
            batch.push(item);
        }
        if !batch.is_empty() {
            batches.push(batch)
        }
        batches
    }

    fn item_size(item: &Self::Item) -> u64;
}

pub(crate) fn key_batches<T>(items: Vec<T>, limit: isize) -> Vec<Vec<T>> {
    if items.is_empty() {
        return Vec::new();
    }
    if limit >= 0 && items.len() <= (limit as usize).saturating_add(1) {
        return vec![items];
    }
    let mut batches = Vec::new();
    let mut batch = Vec::new();
    let mut count = 0_isize;
    for item in items {
        if count > limit {
            batches.push(batch);
            batch = Vec::with_capacity(
                usize::try_from(limit).expect("key batch limit cannot be negative"),
            );
            count = 0;
        }
        batch.push(item);
        count += 1;
    }
    if !batch.is_empty() {
        batches.push(batch);
    }
    batches
}

// Use to iterate in a region for scan requests that have batch size limit.
// HasNextBatch use to get the next batch according to previous response.
pub trait HasNextBatch {
    fn has_next_batch(&self) -> Option<(Vec<u8>, Vec<u8>)>;
}

// NextBatch use to change start key of request by result of `has_next_batch`.
pub trait NextBatch {
    fn next_batch(&mut self, _range: (Vec<u8>, Vec<u8>));
}

impl<Req: KvRequest + Shardable> Shardable for Dispatch<Req> {
    type Shard = Req::Shard;

    fn client_span_context(&self) -> Option<crate::trace::ClientSpanContext> {
        self.env.client_span_context.clone()
    }

    fn request_source(&self) -> &str {
        self.request
            .tikv_context()
            .map_or("", |context| context.request_source.as_str())
    }

    fn shards<'a>(
        &self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        self.request.shards(pd_client)
    }

    fn take_shards<'a>(
        &mut self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        self.request.take_shards(pd_client)
    }

    fn take_shards_blocking(
        &mut self,
        pd_client: &Arc<impl PdClient>,
    ) -> Vec<Result<(Self::Shard, RegionWithLeader)>> {
        self.request.take_shards_blocking(pd_client)
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        self.request.apply_shard(shard);
        let identity = self
            .request_shard_identity
            .as_ref()
            .map(|identity| identity(&self.request));
        if identity != self.decorated_shard_identity {
            if let Some(decorate) = &self.env.request_shard_decorator {
                decorate(&mut self.request);
            }
        }
        self.decorated_shard_identity = identity;
        self.refresh_snapshot_replica_read_adjustment();
    }

    fn clone_then_apply_shard(&self, shard: Self::Shard) -> Self
    where
        Self: Sized + Clone,
    {
        let mut request = self.request.clone_then_apply_shard(shard);
        let decorated_shard_identity = self
            .request_shard_identity
            .as_ref()
            .map(|identity| identity(&request));
        if decorated_shard_identity != self.decorated_shard_identity {
            if let Some(decorate) = &self.env.request_shard_decorator {
                decorate(&mut request);
            }
        }
        let mut dispatch = Dispatch {
            request,
            request_shard_identity: self.request_shard_identity.clone(),
            decorated_shard_identity,
            kv_client: self.kv_client.clone(),
            target: self.target.clone(),
            forwarded_host: self.forwarded_host.clone(),
            replica_read_config: self.replica_read_config.clone(),
            snapshot_replica_read_base_config: self.snapshot_replica_read_base_config.clone(),
            region_with_leader: self.region_with_leader.clone(),
            replica_selector_state: self.replica_selector_state.clone(),
            store_health: self.store_health.clone(),
            record_client_side_slow_score: self.record_client_side_slow_score,
            physical_endpoint_type: self.physical_endpoint_type,
            resource_control_replica_number: self.resource_control_replica_number,
            resource_control_access_location: self.resource_control_access_location,
            predicted_read_bytes: self.predicted_read_bytes,
            store_token_count: self.store_token_count.clone(),
            store_token_store_id: self.store_token_store_id,
            proxy_store_id: self.proxy_store_id,
            logical_peer_id: self.logical_peer_id,
            logical_store_id: self.logical_store_id,
            request_stale_read: self.request_stale_read,
            request_replica_read: self.request_replica_read,
            network_stale_read: self.network_stale_read,
            v1_response_codec: self.v1_response_codec,
            last_dispatched_target: None,
            env: std::sync::Arc::clone(&self.env),
        };
        dispatch.refresh_snapshot_replica_read_adjustment();
        dispatch
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.region_with_leader = Some(store.region_with_leader.clone());
        self.kv_client = Some(store.client.clone());
        self.target = store.target.clone();
        self.forwarded_host = store.forwarded_host.clone();
        self.store_health = store.health_status.clone();
        self.record_client_side_slow_score = store.record_client_side_slow_score;
        self.physical_endpoint_type = store.physical_endpoint_type;
        self.resource_control_replica_number = store.resource_control_replica_number;
        self.resource_control_access_location = store.resource_control_access_location;
        self.store_token_count = store.store_token_count.clone();
        self.store_token_store_id = store.target_peer.as_ref().map_or(0, |peer| peer.store_id);
        self.proxy_store_id = store.proxy_store_id();
        self.logical_peer_id = store.target_peer.as_ref().map(|peer| peer.id);
        self.logical_store_id = store.target_peer.as_ref().map(|peer| peer.store_id);
        self.request_stale_read = store.stale_read;
        self.request_replica_read = store.is_replica_read();
        if store.busy_threshold_disabled {
            self.replica_selector_state.disable_busy_threshold();
        }
        if store.restores_suspect_leader {
            if let Some(leader) = store.region_with_leader.leader.as_ref() {
                self.replica_selector_state
                    .restore_suspect_leader(leader.id);
            }
        }
        self.request.apply_store(store).map(|()| {
            self.request
                .set_buckets_version(store.region_with_leader.buckets_version())
        })
    }

    fn transaction_batch_trace(
        &self,
        region_id: u64,
    ) -> Option<crate::trace::TransactionBatchTrace> {
        if let Some(request) = self
            .request
            .as_any()
            .downcast_ref::<crate::proto::kvrpcpb::PrewriteRequest>()
        {
            let is_primary = request
                .mutations
                .iter()
                .any(|mutation| mutation.key == request.primary_lock);
            return Some(crate::trace::TransactionBatchTrace {
                context: self.env.trace_context.clone(),
                kind: crate::trace::TransactionBatchKind::Prewrite,
                start_ts: request.start_version,
                commit_ts: 0,
                region_id,
                is_primary,
                key_count: request.mutations.len(),
            });
        }
        self.request
            .as_any()
            .downcast_ref::<crate::proto::kvrpcpb::CommitRequest>()
            .map(|request| crate::trace::TransactionBatchTrace {
                context: self.env.trace_context.clone(),
                kind: crate::trace::TransactionBatchKind::Commit,
                start_ts: request.start_version,
                commit_ts: request.commit_version,
                region_id,
                is_primary: request.keys.iter().any(|key| key == &request.primary_key),
                key_count: request.keys.len(),
            })
    }

    fn point_key(&self) -> Option<&[u8]> {
        self.request
            .as_any()
            .downcast_ref::<crate::proto::kvrpcpb::GetRequest>()
            .map(|request| request.key.as_slice())
    }

    fn replica_read_config(&self) -> &ReplicaReadConfig {
        &self.replica_read_config
    }

    fn replica_selector_state(&self) -> &ReplicaSelectorState {
        &self.replica_selector_state
    }

    fn reset_replica_selector_state(&mut self) {
        self.replica_selector_state.reset();
    }

    fn region_request_runtime_stats(&self) -> Option<Arc<crate::RegionRequestRuntimeStats>> {
        self.env.region_request_runtime_stats.clone()
    }

    fn request_attempt_limiter(&self) -> Option<Arc<dyn crate::RequestAttemptLimiter>> {
        self.env.request_attempt_limiter.clone()
    }

    fn set_region_request_runtime_stats(
        &mut self,
        stats: Option<Arc<crate::RegionRequestRuntimeStats>>,
    ) {
        self.env_mut().region_request_runtime_stats = stats;
    }

    fn record_replica_attempt(&mut self, peer_id: u64) {
        self.replica_selector_state.record_attempt(peer_id);
    }

    fn record_replica_attempted_time(&mut self, peer_id: u64, duration: std::time::Duration) {
        self.replica_selector_state
            .record_attempted_time(peer_id, duration);
    }

    fn mark_replica_deadline_exceeded(&mut self, peer_id: u64) {
        self.replica_selector_state.mark_deadline_exceeded(peer_id);
    }

    fn add_pending_backoff(&mut self, store_id: u64, config: RetryConfig, reason: String) {
        self.replica_selector_state
            .add_pending_backoff(store_id, config, reason);
    }

    fn take_pending_backoff(&mut self, store_id: u64) -> Option<(RetryConfig, String)> {
        self.replica_selector_state.take_pending_backoff(store_id)
    }

    fn largest_pending_backoff(&self) -> Option<(RetryConfig, String)> {
        self.replica_selector_state.largest_pending_backoff()
    }

    fn observe_grouping(&self, region_groups: usize, batches: usize, regroup: bool) {
        self.request.observe_grouping(region_groups, batches, regroup);
    }

    fn observe_batch_backoff(&self, sleep_ms: u64, types: &[&'static str]) {
        self.request.observe_batch_backoff(sleep_ms, types);
    }

    fn absorbs_forked_backoff(&self) -> bool {
        self.request.absorbs_forked_backoff()
    }

    fn failure_cancels_others(&self) -> bool {
        self.request.failure_cancels_others()
    }

    fn cancels_others(&self) {
        if let Some(hook) = self
            .env
            .interceptor
            .as_ref()
            .and_then(crate::interceptor::RpcInterceptorChain::prewrite_ambiguity)
        {
            hook.cancels_others(crate::store::Request::as_any(&self.request));
        }
    }

    fn primary_goes_first(&self, shard: &Self::Shard) -> bool {
        self.request.primary_goes_first(shard)
    }

    fn retries_undetermined_result(&self) -> bool {
        self.request.retries_undetermined_result()
    }

    fn mark_retry_request(&mut self) {
        self.request.set_is_retry_request();
        if let Some(timeout) = self.env.retry_request_timeout {
            self.env_mut().request_timeout = Some(timeout);
            self.request.set_max_execution_duration_ms(
                u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
            );
        }
    }

    fn mark_replica_data_not_ready(&mut self, peer_id: u64) {
        self.replica_selector_state.mark_data_is_not_ready(peer_id);
    }

    fn record_busy_leader(
        &mut self,
        target_peer_id: u64,
        leader_peer_id: u64,
        estimated_wait_ms: u32,
    ) {
        if estimated_wait_ms == 0
            && matches!(
                self.replica_read_config.read_type,
                crate::kv::ReplicaReadType::Leader
            )
            && !self.replica_read_config.stale_read
            && !self.replica_read_config.leader_only
            && target_peer_id == leader_peer_id
        {
            self.replica_selector_state
                .record_busy_leader(leader_peer_id);
        }
    }

    fn record_not_leader(&mut self, target_peer_id: u64, leader_peer_id: u64) {
        self.replica_selector_state
            .record_not_leader(target_peer_id, leader_peer_id);
    }

    fn mark_replica_no_leader(&mut self, peer_id: u64) {
        self.replica_selector_state.mark_no_leader(peer_id);
    }

    fn record_server_busy(&mut self, peer_id: u64) {
        self.replica_selector_state.record_server_busy(peer_id);
    }

    fn force_leader_after_flashback(&mut self) {
        self.replica_selector_state.force_leader_after_flashback();
    }

    fn force_leader_after_region_not_found(&mut self, leader_peer_id: u64) -> bool {
        self.replica_selector_state
            .force_leader_after_region_not_found(leader_peer_id)
    }

    fn is_read_request(&self) -> bool {
        KvRequest::is_read_request(&self.request)
    }

    fn is_interruptible(&self) -> bool {
        KvRequest::is_interruptible(&self.request)
    }

    fn max_execution_duration_ms(&self) -> u64 {
        Request::max_execution_duration_ms(&self.request)
    }

    fn is_batched_coprocessor_read(&self) -> bool {
        KvRequest::is_batched_coprocessor_read(&self.request)
    }

    fn disable_stale_read_after_lock(&mut self) -> bool {
        if !self.replica_read_config.stale_read {
            return false;
        }
        self.replica_read_config.stale_read = false;
        self.replica_read_config.read_type = crate::kv::ReplicaReadType::Leader;
        self.replica_read_config.busy_threshold_ms = 0;
        true
    }

    fn lock_retry_region(&self) -> Option<RegionWithLeader> {
        self.region_with_leader.clone()
    }

    fn retry_only_lock_keys(&mut self, locks: &[crate::proto::kvrpcpb::LockInfo]) -> bool {
        let keys = locks
            .iter()
            .map(|lock| lock.key.clone())
            .collect::<Vec<_>>();
        let request = self.request.as_any_mut();
        if let Some(request) = request.downcast_mut::<crate::proto::kvrpcpb::BatchGetRequest>() {
            request.keys = keys;
            self.refresh_snapshot_replica_read_adjustment();
            true
        } else if let Some(request) =
            request.downcast_mut::<crate::proto::kvrpcpb::BufferBatchGetRequest>()
        {
            request.keys = keys;
            self.refresh_snapshot_replica_read_adjustment();
            true
        } else {
            false
        }
    }
}

impl<Req: KvRequest + NextBatch> NextBatch for Dispatch<Req> {
    fn next_batch(&mut self, range: (Vec<u8>, Vec<u8>)) {
        self.request.next_batch(range);
    }
}

impl<P: Plan + Shardable> Shardable for PreserveShard<P> {
    type Shard = P::Shard;

    fn client_span_context(&self) -> Option<crate::trace::ClientSpanContext> {
        self.inner.client_span_context()
    }

    fn request_source(&self) -> &str {
        self.inner.request_source()
    }

    fn shards<'a>(
        &self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        self.inner.shards(pd_client)
    }

    fn take_shards<'a>(
        &mut self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        self.inner.take_shards(pd_client)
    }

    fn take_shards_blocking(
        &mut self,
        pd_client: &Arc<impl PdClient>,
    ) -> Vec<Result<(Self::Shard, RegionWithLeader)>> {
        self.inner.take_shards_blocking(pd_client)
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        self.shard = Some(shard.clone());
        self.inner.apply_shard(shard)
    }

    fn clone_then_apply_shard(&self, shard: Self::Shard) -> Self
    where
        Self: Sized + Clone,
    {
        PreserveShard {
            inner: self.inner.clone_then_apply_shard(shard.clone()),
            shard: Some(shard),
        }
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.inner.apply_store(store)
    }

    fn replica_read_config(&self) -> &ReplicaReadConfig {
        self.inner.replica_read_config()
    }

    fn replica_selector_state(&self) -> &ReplicaSelectorState {
        self.inner.replica_selector_state()
    }

    fn region_request_runtime_stats(&self) -> Option<Arc<crate::RegionRequestRuntimeStats>> {
        self.inner.region_request_runtime_stats()
    }

    fn request_attempt_limiter(&self) -> Option<Arc<dyn crate::RequestAttemptLimiter>> {
        self.inner.request_attempt_limiter()
    }

    fn set_region_request_runtime_stats(
        &mut self,
        stats: Option<Arc<crate::RegionRequestRuntimeStats>>,
    ) {
        self.inner.set_region_request_runtime_stats(stats);
    }

    fn record_replica_attempt(&mut self, peer_id: u64) {
        self.inner.record_replica_attempt(peer_id);
    }

    fn mark_retry_request(&mut self) {
        self.inner.mark_retry_request();
    }

    fn reset_replica_selector_state(&mut self) {
        self.inner.reset_replica_selector_state();
    }

    fn observe_grouping(&self, region_groups: usize, batches: usize, regroup: bool) {
        self.inner.observe_grouping(region_groups, batches, regroup);
    }

    fn observe_batch_backoff(&self, sleep_ms: u64, types: &[&'static str]) {
        self.inner.observe_batch_backoff(sleep_ms, types);
    }

    fn absorbs_forked_backoff(&self) -> bool {
        self.inner.absorbs_forked_backoff()
    }

    fn failure_cancels_others(&self) -> bool {
        self.inner.failure_cancels_others()
    }

    fn cancels_others(&self) {
        self.inner.cancels_others();
    }

    fn primary_goes_first(&self, shard: &Self::Shard) -> bool {
        self.inner.primary_goes_first(shard)
    }

    fn retries_undetermined_result(&self) -> bool {
        self.inner.retries_undetermined_result()
    }

    fn mark_replica_data_not_ready(&mut self, peer_id: u64) {
        self.inner.mark_replica_data_not_ready(peer_id);
    }

    fn record_busy_leader(
        &mut self,
        target_peer_id: u64,
        leader_peer_id: u64,
        estimated_wait_ms: u32,
    ) {
        self.inner
            .record_busy_leader(target_peer_id, leader_peer_id, estimated_wait_ms);
    }

    fn record_not_leader(&mut self, target_peer_id: u64, leader_peer_id: u64) {
        self.inner.record_not_leader(target_peer_id, leader_peer_id);
    }

    fn record_server_busy(&mut self, peer_id: u64) {
        self.inner.record_server_busy(peer_id);
    }

    fn force_leader_after_flashback(&mut self) {
        self.inner.force_leader_after_flashback();
    }

    fn force_leader_after_region_not_found(&mut self, leader_peer_id: u64) -> bool {
        self.inner
            .force_leader_after_region_not_found(leader_peer_id)
    }

    fn is_read_request(&self) -> bool {
        self.inner.is_read_request()
    }

    fn is_interruptible(&self) -> bool {
        self.inner.is_interruptible()
    }

    fn is_batched_coprocessor_read(&self) -> bool {
        self.inner.is_batched_coprocessor_read()
    }

    fn disable_stale_read_after_lock(&mut self) -> bool {
        self.inner.disable_stale_read_after_lock()
    }

    fn set_snapshot_retry_owner(
        &mut self,
        owner: Arc<tokio::sync::Mutex<crate::retry::RetryBackoffer>>,
    ) {
        self.inner.set_snapshot_retry_owner(owner);
    }
}

impl<P: Plan + Shardable> Shardable for ValidateSnapshotVisibility<P> {
    impl_inner_shardable!();
}

impl<P: Plan + NextBatch> NextBatch for ValidateSnapshotVisibility<P> {
    fn next_batch(&mut self, range: (Vec<u8>, Vec<u8>)) {
        self.inner.next_batch(range);
    }
}

impl<P: Plan + Shardable, PdC: PdClient> Shardable for ResolveLock<P, PdC> {
    impl_inner_shardable!();

    fn set_snapshot_retry_owner(
        &mut self,
        owner: Arc<tokio::sync::Mutex<crate::retry::RetryBackoffer>>,
    ) {
        self.inner.set_snapshot_retry_owner(Arc::clone(&owner));
        self.env_mut().resolve_locks_context.retry_owner = Some(Arc::clone(&owner));
        if let Some(backoff) = self.snapshot_lock_backoff.as_mut() {
            backoff.set_owner(owner);
            backoff.clear_stats();
        }
    }

    fn set_async_batch_get_metrics(&mut self, enabled: bool) {
        self.record_async_batch_get_metric = enabled;
    }
}

impl<P: Plan + Shardable, PdC: PdClient> Shardable for CleanupLocks<P, PdC> {
    type Shard = P::Shard;

    fn is_interruptible(&self) -> bool {
        self.inner.is_interruptible()
    }

    fn shards<'a>(
        &self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        self.inner.shards(pd_client)
    }

    fn take_shards<'a>(
        &mut self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        self.inner.take_shards(pd_client)
    }

    fn take_shards_blocking(
        &mut self,
        pd_client: &Arc<impl PdClient>,
    ) -> Vec<Result<(Self::Shard, RegionWithLeader)>> {
        self.inner.take_shards_blocking(pd_client)
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        self.inner.apply_shard(shard)
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.store = Some(store.clone());
        self.inner.apply_store(store)
    }

    fn mark_retry_request(&mut self) {
        self.inner.mark_retry_request();
    }

    fn reset_replica_selector_state(&mut self) {
        self.inner.reset_replica_selector_state();
    }

    fn observe_grouping(&self, region_groups: usize, batches: usize, regroup: bool) {
        self.inner.observe_grouping(region_groups, batches, regroup);
    }

    fn observe_batch_backoff(&self, sleep_ms: u64, types: &[&'static str]) {
        self.inner.observe_batch_backoff(sleep_ms, types);
    }

    fn absorbs_forked_backoff(&self) -> bool {
        self.inner.absorbs_forked_backoff()
    }

    fn failure_cancels_others(&self) -> bool {
        self.inner.failure_cancels_others()
    }

    fn cancels_others(&self) {
        self.inner.cancels_others();
    }

    fn primary_goes_first(&self, shard: &Self::Shard) -> bool {
        self.inner.primary_goes_first(shard)
    }

    fn retries_undetermined_result(&self) -> bool {
        self.inner.retries_undetermined_result()
    }

    fn region_request_runtime_stats(&self) -> Option<Arc<crate::RegionRequestRuntimeStats>> {
        self.inner.region_request_runtime_stats()
    }

    fn request_attempt_limiter(&self) -> Option<Arc<dyn crate::RequestAttemptLimiter>> {
        self.inner.request_attempt_limiter()
    }

    fn set_region_request_runtime_stats(
        &mut self,
        stats: Option<Arc<crate::RegionRequestRuntimeStats>>,
    ) {
        self.inner.set_region_request_runtime_stats(stats);
    }
}

#[doc(hidden)]
#[macro_export]
macro_rules! shardable_key {
    ($type_: ty) => {
        impl Shardable for $type_ {
            type Shard = Vec<Vec<u8>>;

            fn shards<'a>(
                &self,
                pd_client: &'a std::sync::Arc<impl $crate::pd::PdClient>,
            ) -> futures::stream::BoxStream<
                'a,
                $crate::Result<(Self::Shard, $crate::region::RegionWithLeader)>,
            > {
                $crate::store::region_stream_for_keys(
                    std::iter::once(self.key.clone()),
                    pd_client.as_ref(),
                )
            }

            fn apply_shard(&mut self, mut shard: Self::Shard) {
                assert!(shard.len() == 1);
                self.key = shard.pop().unwrap();
            }

            fn apply_store(&mut self, store: &$crate::store::RegionStore) -> $crate::Result<()> {
                self.set_region_from_store(store)?;
                self.set_replica_read(store.is_replica_read());
                self.set_stale_read(store.stale_read);
                self.set_busy_threshold_ms(store.busy_threshold_ms);
                Ok(())
            }
        }
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! shardable_keys {
    ($type_: ty) => {
        impl Shardable for $type_ {
            type Shard = Vec<Vec<u8>>;

            fn shards<'a>(
                &self,
                pd_client: &'a std::sync::Arc<impl $crate::pd::PdClient>,
            ) -> futures::stream::BoxStream<
                'a,
                $crate::Result<(Self::Shard, $crate::region::RegionWithLeader)>,
            > {
                let mut keys = self.keys.clone();
                keys.sort();
                $crate::store::region_stream_for_keys(keys.into_iter(), pd_client.as_ref())
            }

            fn apply_shard(&mut self, shard: Self::Shard) {
                self.keys = shard.into_iter().map(Into::into).collect();
            }

            fn apply_store(&mut self, store: &$crate::store::RegionStore) -> $crate::Result<()> {
                self.set_region_from_store(store)?;
                self.set_replica_read(store.is_replica_read());
                self.set_stale_read(store.stale_read);
                self.set_busy_threshold_ms(store.busy_threshold_ms);
                Ok(())
            }
        }
    };
}

pub trait RangeRequest: Request {
    fn is_reverse(&self) -> bool {
        false
    }
}

#[doc(hidden)]
#[macro_export]
macro_rules! range_request {
    ($type_: ty) => {
        impl RangeRequest for $type_ {}
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! reversible_range_request {
    ($type_: ty) => {
        impl RangeRequest for $type_ {
            fn is_reverse(&self) -> bool {
                self.reverse
            }
        }
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! shardable_range {
    ($type_: ty) => {
        impl Shardable for $type_ {
            type Shard = (Vec<u8>, Vec<u8>);

            fn shards<'a>(
                &self,
                pd_client: &'a Arc<impl $crate::pd::PdClient>,
            ) -> BoxStream<'a, $crate::Result<(Self::Shard, $crate::region::RegionWithLeader)>>
            {
                let mut start_key = self.start_key.clone().into();
                let mut end_key = self.end_key.clone().into();
                // In a reverse range request, the range is in the meaning of [end_key, start_key), i.e. end_key <= x < start_key.
                // Therefore, before fetching the regions from PD, it is necessary to swap the values of start_key and end_key.
                if self.is_reverse() {
                    std::mem::swap(&mut start_key, &mut end_key);
                }
                $crate::store::region_stream_for_range((start_key, end_key), pd_client.as_ref())
            }

            fn apply_shard(&mut self, shard: Self::Shard) {
                // In a reverse range request, the range is in the meaning of [end_key, start_key), i.e. end_key <= x < start_key.
                // As a result, after obtaining start_key and end_key from PD, we need to swap their values when assigning them to the request.
                self.start_key = shard.0;
                self.end_key = shard.1;
                if self.is_reverse() {
                    std::mem::swap(&mut self.start_key, &mut self.end_key);
                }
            }

            fn apply_store(&mut self, store: &$crate::store::RegionStore) -> $crate::Result<()> {
                self.set_region_from_store(store)?;
                self.set_replica_read(store.is_replica_read());
                self.set_stale_read(store.stale_read);
                self.set_busy_threshold_ms(store.busy_threshold_ms);
                Ok(())
            }
        }
    };
}

/// The shard of a request addressed to one region, as client-go's
/// `RegionRequestSender.SendReq(bo, req, regionID, timeout)` addresses it:
/// the region its context names (`region_id` and `region_epoch`). The sender
/// never re-splits it. When the cache no longer holds that region at that
/// epoch, the shard answers client-go's pseudo `EpochNotMatch` (`getRPCContext`
/// found no region), and the caller rebuilds its work over the new regions.
/// A request client-go sends with `SendReq` to one region: the sender
/// addresses it by setting its context's region id and epoch.
#[doc(hidden)]
pub trait RegionPinned: Shardable<Shard = ()> {
    fn pin_region(&mut self, region: &crate::region::RegionVerId);
}

#[doc(hidden)]
#[macro_export]
macro_rules! region_pinned {
    ($type_: ty) => {
        impl $crate::request::RegionPinned for $type_ {
            fn pin_region(&mut self, region: &$crate::region::RegionVerId) {
                let context = self.context.get_or_insert_with(Default::default);
                context.region_id = region.id;
                context.region_epoch = Some($crate::proto::metapb::RegionEpoch {
                    conf_ver: region.conf_ver,
                    version: region.ver,
                });
            }
        }

        impl Shardable for $type_ {
            type Shard = ();

            fn shards<'a>(
                &self,
                pd_client: &'a Arc<impl $crate::pd::PdClient>,
            ) -> BoxStream<'a, $crate::Result<(Self::Shard, $crate::region::RegionWithLeader)>>
            {
                let region_id = self.context.as_ref().map_or(0, |context| context.region_id);
                let region_epoch = self.context.as_ref().and_then(|context| context.region_epoch.clone());
                let pd_client = pd_client.clone();
                futures::stream::once(async move {
                    let region = pd_client.region_for_id(region_id).await?;
                    if region.region.region_epoch != region_epoch {
                        return Err($crate::Error::RegionError(Box::new(
                            $crate::proto::errorpb::Error {
                                message: "region missing in cache".to_owned(),
                                epoch_not_match: Some(
                                    $crate::proto::errorpb::EpochNotMatch::default(),
                                ),
                                ..Default::default()
                            },
                        )));
                    }
                    Ok(((), region))
                })
                .boxed()
            }

            fn apply_shard(&mut self, _shard: Self::Shard) {}

            fn apply_store(&mut self, store: &$crate::store::RegionStore) -> $crate::Result<()> {
                self.set_region_from_store(store)?;
                self.set_replica_read(store.is_replica_read());
                self.set_stale_read(store.stale_read);
                self.set_busy_threshold_ms(store.busy_threshold_ms);
                Ok(())
            }
        }
    };
}

#[cfg(test)]
mod test {
    use rand::RngExt;

    use super::{Batchable, Shardable};
    use crate::kv::{AccessLocationType, ReplicaReadConfig, ReplicaReadType};
    use crate::locate::ReplicaSelectorState;
    use crate::mock::MockKvClient;
    use crate::proto::kvrpcpb;
    use crate::proto::metapb;
    use crate::region::RegionWithLeader;
    use crate::request::plan::Dispatch;
    use crate::store::RegionStore;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[test]
    fn test_batches() {
        let mut rng = rand::rng();

        let items: Vec<_> = (0..3)
            .map(|_| (0..2).map(|_| rng.random::<u8>()).collect::<Vec<_>>())
            .collect();

        let batch_size = 5;

        let batches = BatchableTest::batches(items.clone(), batch_size);

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].len(), 3);
        assert_eq!(batches[0][0], items[0]);
        assert_eq!(batches[0][1], items[1]);
        assert_eq!(batches[0][2], items[2]);
    }

    #[test]
    fn resplit_starts_with_a_fresh_replica_selector() {
        let mut dispatch = Dispatch {
            request: kvrpcpb::GetRequest::default(),
            request_shard_identity: None,
            decorated_shard_identity: None,
            kv_client: None,
            target: crate::store::StoreAddr::default(),
            forwarded_host: String::new(),
            replica_read_config: ReplicaReadConfig {
                read_type: ReplicaReadType::Mixed,
                stale_read: true,
                busy_threshold_ms: 50,
                ..Default::default()
            },
            snapshot_replica_read_base_config: None,
            region_with_leader: None,
            replica_selector_state: Default::default(),
            store_health: None,
            record_client_side_slow_score: false,
            physical_endpoint_type: crate::store::EndpointType::TiKv,
            resource_control_replica_number: 1,
            resource_control_access_location: AccessLocationType::Unknown,
            predicted_read_bytes: 0,
            store_token_count: None,
            store_token_store_id: 0,
            proxy_store_id: None,
            logical_peer_id: None,
            logical_store_id: None,
            request_stale_read: false,
            request_replica_read: false,
            network_stale_read: false,
            v1_response_codec: None,
            last_dispatched_target: None,
            env: std::sync::Arc::new(crate::request::plan::DispatchEnv {
            request_shard_decorator: None,
            request_preparer: None,
            request_timeout: None,
            retry_request_timeout: None,
            read_timestamp_validation: None,
            snapshot_replica_read_adjuster: None,
            ru_details: None,
            region_request_runtime_stats: None,
            request_attempt_limiter: None,
            interceptor: None,
            execution_details_trace_handler: None,
            client_span_context: None,
            trace_context: crate::trace::TraceContext::new(),
            network_traffic_details: None,
            exec_details: None,
            resource_control: None,
            response_codec: None,
                ..Default::default()
            }),
        };
        dispatch.record_replica_attempt(1);
        dispatch.record_replica_attempt(2);
        dispatch.mark_replica_deadline_exceeded(1);
        assert_ne!(*dispatch.replica_selector_state(), ReplicaSelectorState::default());

        dispatch.reset_replica_selector_state();

        assert_eq!(*dispatch.replica_selector_state(), ReplicaSelectorState::default());
        // Only attempt state is per-sender; the read configuration stays.
        assert!(dispatch.replica_read_config().stale_read);
    }

    #[test]
    fn source_lock_on_stale_read_retries_a_threshold_free_leader() {
        let mut dispatch = Dispatch {
            request: kvrpcpb::GetRequest::default(),
            request_shard_identity: None,
            decorated_shard_identity: None,
            kv_client: None,
            target: crate::store::StoreAddr::default(),
            forwarded_host: String::new(),
            replica_read_config: ReplicaReadConfig {
                read_type: ReplicaReadType::Mixed,
                stale_read: true,
                busy_threshold_ms: 50,
                ..Default::default()
            },
            snapshot_replica_read_base_config: None,
            region_with_leader: None,
            replica_selector_state: Default::default(),
            store_health: None,
            record_client_side_slow_score: false,
            physical_endpoint_type: crate::store::EndpointType::TiKv,
            resource_control_replica_number: 1,
            resource_control_access_location: AccessLocationType::Unknown,
            predicted_read_bytes: 0,
            store_token_count: None,
            store_token_store_id: 0,
            proxy_store_id: None,
            logical_peer_id: None,
            logical_store_id: None,
            request_stale_read: false,
            request_replica_read: false,
            network_stale_read: false,
            v1_response_codec: None,
            last_dispatched_target: None,
            env: std::sync::Arc::new(crate::request::plan::DispatchEnv {
            request_shard_decorator: None,
            request_preparer: None,
            request_timeout: None,
            retry_request_timeout: None,
            read_timestamp_validation: None,
            snapshot_replica_read_adjuster: None,
            ru_details: None,
            region_request_runtime_stats: None,
            request_attempt_limiter: None,
            interceptor: None,
            execution_details_trace_handler: None,
            client_span_context: None,
            trace_context: crate::trace::TraceContext::new(),
            network_traffic_details: None,
            exec_details: None,
            resource_control: None,
            response_codec: None,
                ..Default::default()
            }),
        };
        assert!(dispatch.disable_stale_read_after_lock());
        assert_eq!(
            dispatch.replica_read_config.read_type,
            ReplicaReadType::Leader
        );
        assert!(!dispatch.replica_read_config.stale_read);
        assert_eq!(dispatch.replica_read_config.busy_threshold_ms, 0);
        assert!(!dispatch.disable_stale_read_after_lock());
    }

    #[test]
    fn source_dispatch_applies_route_metadata_and_restores_suspect_leader() {
        let mut region = RegionWithLeader::default();
        region.region.id = 1;
        region.region.region_epoch = Some(metapb::RegionEpoch {
            conf_ver: 1,
            version: 1,
        });
        region.leader = Some(metapb::Peer {
            id: 2,
            store_id: 3,
            ..Default::default()
        });
        region.buckets = Some(metapb::Buckets {
            region_id: 1,
            version: 9,
            ..Default::default()
        });
        let store = RegionStore::new(region, Arc::new(MockKvClient::default()))
            .with_target("proxy:20160")
            .with_forwarded_host("leader:20160")
            .with_store_token_count(Some(Box::leak(Box::new(std::sync::atomic::AtomicI64::new(0)))))
            .with_restored_suspect_leader();
        let mut dispatch = Dispatch {
            request: kvrpcpb::GetRequest::default(),
            request_shard_identity: None,
            decorated_shard_identity: None,
            kv_client: None,
            target: crate::store::StoreAddr::default(),
            forwarded_host: String::new(),
            replica_read_config: ReplicaReadConfig::default(),
            snapshot_replica_read_base_config: None,
            region_with_leader: None,
            replica_selector_state: Default::default(),
            store_health: None,
            record_client_side_slow_score: false,
            physical_endpoint_type: crate::store::EndpointType::TiKv,
            resource_control_replica_number: 1,
            resource_control_access_location: AccessLocationType::Unknown,
            predicted_read_bytes: 0,
            store_token_count: None,
            store_token_store_id: 0,
            proxy_store_id: None,
            logical_peer_id: None,
            logical_store_id: None,
            request_stale_read: false,
            request_replica_read: false,
            network_stale_read: false,
            v1_response_codec: None,
            last_dispatched_target: None,
            env: std::sync::Arc::new(crate::request::plan::DispatchEnv {
            request_shard_decorator: None,
            request_preparer: None,
            request_timeout: None,
            retry_request_timeout: None,
            read_timestamp_validation: None,
            snapshot_replica_read_adjuster: None,
            ru_details: None,
            region_request_runtime_stats: None,
            request_attempt_limiter: None,
            interceptor: None,
            execution_details_trace_handler: None,
            client_span_context: None,
            trace_context: crate::trace::TraceContext::new(),
            network_traffic_details: None,
            exec_details: None,
            resource_control: None,
            response_codec: None,
                ..Default::default()
            }),
        };

        dispatch.replica_selector_state.record_attempt(2);
        dispatch.replica_selector_state.record_attempt(2);
        dispatch.replica_selector_state.record_busy_leader(2);
        dispatch.replica_selector_state.record_busy_leader(2);
        assert!(dispatch.replica_selector_state.should_probe_busy_leader(2));

        dispatch.apply_store(&store).unwrap();
        assert_eq!(dispatch.request.context.unwrap().buckets_version, 9);
        assert_eq!(dispatch.target, "proxy:20160");
        assert_eq!(dispatch.forwarded_host, "leader:20160");
        assert_eq!(dispatch.store_token_store_id, 3);
        assert!(std::ptr::eq(
            dispatch.store_token_count.expect("store_token_count set"),
            store.store_token_count.expect("the route has its store's counter")
        ));
        assert!(dispatch.replica_selector_state.is_leader_selectable(2));
    }

    #[test]
    fn source_shard_decorator_runs_once_per_physical_identity() {
        let calls = Arc::new(AtomicUsize::new(0));
        let captured_calls = Arc::clone(&calls);
        let mut dispatch = Dispatch {
            request: kvrpcpb::GetRequest::default(),
            request_shard_identity: Some(Arc::new(|request| vec![request.key.clone()])),
            decorated_shard_identity: None,
            kv_client: None,
            target: crate::store::StoreAddr::default(),
            forwarded_host: String::new(),
            replica_read_config: ReplicaReadConfig::default(),
            snapshot_replica_read_base_config: None,
            region_with_leader: None,
            replica_selector_state: Default::default(),
            store_health: None,
            record_client_side_slow_score: false,
            physical_endpoint_type: crate::store::EndpointType::TiKv,
            resource_control_replica_number: 1,
            resource_control_access_location: AccessLocationType::Unknown,
            predicted_read_bytes: 0,
            store_token_count: None,
            store_token_store_id: 0,
            proxy_store_id: None,
            logical_peer_id: None,
            logical_store_id: None,
            request_stale_read: false,
            request_replica_read: false,
            network_stale_read: false,
            v1_response_codec: None,
            last_dispatched_target: None,
            env: std::sync::Arc::new(crate::request::plan::DispatchEnv {
            request_shard_decorator: Some(Arc::new(move |request| {
                let call = captured_calls.fetch_add(1, Ordering::SeqCst) + 1;
                request
                    .context
                    .get_or_insert_with(kvrpcpb::Context::default)
                    .resource_group_tag = vec![call as u8];
            })),
            request_preparer: None,
            request_timeout: None,
            retry_request_timeout: None,
            read_timestamp_validation: None,
            snapshot_replica_read_adjuster: None,
            ru_details: None,
            region_request_runtime_stats: None,
            request_attempt_limiter: None,
            interceptor: None,
            execution_details_trace_handler: None,
            client_span_context: None,
            trace_context: crate::trace::TraceContext::new(),
            network_traffic_details: None,
            exec_details: None,
            resource_control: None,
            response_codec: None,
                ..Default::default()
            }),
        };

        dispatch.apply_shard(vec![vec![1]]);
        assert_eq!(
            dispatch
                .request
                .context
                .as_ref()
                .unwrap()
                .resource_group_tag,
            [1]
        );
        dispatch.apply_shard(vec![vec![1]]);
        assert_eq!(
            dispatch
                .request
                .context
                .as_ref()
                .unwrap()
                .resource_group_tag,
            [1]
        );

        let same_batch_retry = dispatch.clone_then_apply_shard(vec![vec![1]]);
        assert_eq!(
            same_batch_retry
                .request
                .context
                .as_ref()
                .unwrap()
                .resource_group_tag,
            [1]
        );
        let split_batch = dispatch.clone_then_apply_shard(vec![vec![20]]);
        assert_eq!(
            split_batch
                .request
                .context
                .as_ref()
                .unwrap()
                .resource_group_tag,
            [2]
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn size_batches_split_before_the_item_after_the_limit_is_reached() {
        let items = vec![vec![1; 2], vec![2; 2], vec![3; 2], vec![4; 2]];
        let batches = BatchableTest::batches(items.clone(), 5);
        assert_eq!(batches, vec![items[..3].to_vec(), items[3..].to_vec()]);

        let zero_limit = BatchableTest::batches(vec![vec![1], vec![2]], 0);
        assert_eq!(zero_limit, vec![vec![], vec![vec![1]], vec![vec![2]]]);
    }

    #[test]
    fn key_count_batches_preserve_the_client_go_boundary() {
        let items = (0..514).collect::<Vec<_>>();
        let batches = super::key_batches(items.clone(), 512);
        assert_eq!(batches, vec![items[..513].to_vec(), items[513..].to_vec()]);

        assert_eq!(super::key_batches(vec![1, 2], 0), vec![vec![1], vec![2]]);
        assert!(super::key_batches::<i32>(Vec::new(), -1).is_empty());
        assert!(std::panic::catch_unwind(|| super::key_batches(vec![1], -1)).is_err());
    }

    #[test]
    fn test_batches_big_item() {
        let mut rng = rand::rng();

        let items: Vec<_> = (0..3)
            .map(|_| (0..3).map(|_| rng.random::<u8>()).collect::<Vec<_>>())
            .collect();

        let batch_size = 2;

        let batches = BatchableTest::batches(items.clone(), batch_size);

        assert_eq!(batches.len(), 3);
        for i in 0..items.len() {
            let batch = &batches[i];
            assert_eq!(batch.len(), 1);
            assert_eq!(batch[0], items[i]);
        }
    }

    struct BatchableTest;

    impl Batchable for BatchableTest {
        type Item = Vec<u8>;

        fn item_size(item: &Self::Item) -> u64 {
            item.len() as u64
        }
    }
}
