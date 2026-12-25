//! The requests of the synchronous 2PC under one type.
//!
//! client-go sends every command as a `tikvrpc.Request`: a command type and
//! a pointer to its protobuf, so `RegionRequestSender`, the resource-control
//! interceptor and the lock resolver are compiled once and serve them all.
//! A plan generic over the protobuf type is instead a copy of that whole path
//! per command, and a transaction runs the prewrite's and the commit's copies
//! once each: code the processor has to fetch anew every time.
//! [`TxnRequest`] is the `tikvrpc.Request` of the 2PC commands, and
//! [`TxnResponse`] its `tikvrpc.Response`.

use std::any::Any;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::StreamExt;
use futures::TryStreamExt;

use super::requests::{
    collect_pessimistic_lock, take_commit_shards_blocking, take_pessimistic_lock_shards_blocking,
    take_prewrite_shards_blocking, CollectPessimisticLock, PessimisticLockOutput,
};
use crate::go::transport::Channel;
use crate::pd::PdClient;
use crate::proto::kvrpcpb;
use crate::proto::tikvpb::tikv_client::TikvClient;
use crate::region::RegionWithLeader;
use crate::request::plan::{Merge, ResponseWithShard};
use crate::request::{ApiV1Codec, ApiV2Codec, KeyMode, KvRequest, Shardable};
use crate::store::{
    HasKeyErrors, HasRegionError, RegionStore, Request, ResourceControlPatch,
};
use crate::transaction::HasLocks;
use crate::{Error, Result};

type PrewriteShard = <kvrpcpb::PrewriteRequest as Shardable>::Shard;
type PessimisticLockShard = <kvrpcpb::PessimisticLockRequest as Shardable>::Shard;
type CommitShard = <kvrpcpb::CommitRequest as Shardable>::Shard;

/// A 2PC command's request (client-go `tikvrpc.Request`). Boxed, as Go's is a
/// pointer: a plan carrying it is moved without its protobuf.
#[derive(Clone, Debug)]
pub(crate) enum TxnRequest {
    PessimisticLock(Box<kvrpcpb::PessimisticLockRequest>),
    Prewrite(Box<kvrpcpb::PrewriteRequest>),
    Commit(Box<kvrpcpb::CommitRequest>),
}

/// The keys or mutations of one batch of a [`TxnRequest`].
#[derive(Clone, Debug)]
pub(crate) enum TxnShard {
    PessimisticLock(PessimisticLockShard),
    Prewrite(PrewriteShard),
    Commit(CommitShard),
}

/// A 2PC command's response (client-go `tikvrpc.Response`), in the
/// allocation the transport decoded it into.
#[derive(Clone, Debug)]
pub(crate) enum TxnResponse {
    PessimisticLock(Box<kvrpcpb::PessimisticLockResponse>),
    Prewrite(Box<kvrpcpb::PrewriteResponse>),
    Commit(Box<kvrpcpb::CommitResponse>),
}

const MISMATCH: &str = "a 2PC plan mixes the commands of its request, shard and response";

impl From<kvrpcpb::PessimisticLockRequest> for TxnRequest {
    fn from(request: kvrpcpb::PessimisticLockRequest) -> Self {
        Self::PessimisticLock(Box::new(request))
    }
}

impl From<kvrpcpb::PrewriteRequest> for TxnRequest {
    fn from(request: kvrpcpb::PrewriteRequest) -> Self {
        Self::Prewrite(Box::new(request))
    }
}

impl From<kvrpcpb::CommitRequest> for TxnRequest {
    fn from(request: kvrpcpb::CommitRequest) -> Self {
        Self::Commit(Box::new(request))
    }
}

/// `$body` with `$request` bound to the protobuf the enum holds.
macro_rules! with_command {
    ($self:expr, $command:ident => $body:expr) => {
        match $self {
            Self::PessimisticLock($command) => $body,
            Self::Prewrite($command) => $body,
            Self::Commit($command) => $body,
        }
    };
}

impl TxnRequest {
    fn wire(&self) -> &dyn Request {
        with_command!(self, request => request.as_ref())
    }

    fn wire_mut(&mut self) -> &mut dyn Request {
        with_command!(self, request => request.as_mut())
    }

    pub(crate) fn pessimistic_lock(&self) -> &kvrpcpb::PessimisticLockRequest {
        match self {
            Self::PessimisticLock(request) => request,
            _ => unreachable!("{MISMATCH}"),
        }
    }

    pub(crate) fn pessimistic_lock_mut(&mut self) -> &mut kvrpcpb::PessimisticLockRequest {
        match self {
            Self::PessimisticLock(request) => request,
            _ => unreachable!("{MISMATCH}"),
        }
    }

    /// The keys the request carries, the identity of the batch it is.
    pub(crate) fn keys(&self) -> Vec<Vec<u8>> {
        let keys_of = |mutations: &[kvrpcpb::Mutation]| mutations.iter().map(|mutation| mutation.key.clone()).collect();
        match self {
            Self::PessimisticLock(request) => keys_of(&request.mutations),
            Self::Prewrite(request) => keys_of(&request.mutations),
            Self::Commit(request) => request.keys.clone(),
        }
    }
}

impl TxnShard {
    fn into_pessimistic_lock(self) -> PessimisticLockShard {
        match self {
            Self::PessimisticLock(shard) => shard,
            _ => unreachable!("{MISMATCH}"),
        }
    }
}

impl TxnResponse {
    pub(crate) fn into_pessimistic_lock(self) -> kvrpcpb::PessimisticLockResponse {
        match self {
            Self::PessimisticLock(response) => *response,
            _ => unreachable!("{MISMATCH}"),
        }
    }

    pub(crate) fn into_prewrite(self) -> Box<kvrpcpb::PrewriteResponse> {
        match self {
            Self::Prewrite(response) => response,
            _ => unreachable!("{MISMATCH}"),
        }
    }

    /// Whether TiKV did all the request asked: no region error, no key error.
    pub(crate) fn is_clean(&self) -> bool {
        match self {
            Self::PessimisticLock(response) => response.region_error.is_none() && response.errors.is_empty(),
            Self::Prewrite(response) => response.region_error.is_none() && response.errors.is_empty(),
            Self::Commit(response) => response.region_error.is_none() && response.error.is_none(),
        }
    }
}

/// Every method is the inner request's own, `as_any` included: what looks for
/// a concrete protobuf (interceptors, resource control, the wire encoding)
/// finds it. A method left to its default would silently lose the request's
/// override, so the methods with a default are all forwarded too.
#[async_trait]
impl Request for TxnRequest {
    async fn dispatch(&self, client: &TikvClient<Channel>, timeout: Duration) -> Result<Box<dyn Any>> {
        self.wire().dispatch(client, timeout).await
    }

    async fn dispatch_with_forwarded_host(
        &self,
        client: &TikvClient<Channel>,
        timeout: Duration,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        self.wire().dispatch_with_forwarded_host(client, timeout, forwarded_host).await
    }

    fn label(&self) -> &'static str {
        self.wire().label()
    }

    fn command(&self) -> Option<crate::store::CommandType> {
        self.wire().command()
    }

    fn as_any(&self) -> &dyn Any {
        self.wire().as_any()
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self.wire_mut().as_any_mut()
    }

    fn set_leader(&mut self, leader: &RegionWithLeader) -> Result<()> {
        self.wire_mut().set_leader(leader)
    }

    fn set_region_from_store(&mut self, store: &RegionStore) -> Result<()> {
        self.wire_mut().set_region_from_store(store)
    }

    fn set_api_version(&mut self, api_version: kvrpcpb::ApiVersion) {
        self.wire_mut().set_api_version(api_version);
    }

    fn set_is_retry_request(&mut self) {
        self.wire_mut().set_is_retry_request();
    }

    fn set_keyspace_id(&mut self, keyspace_id: Option<u32>) {
        self.wire_mut().set_keyspace_id(keyspace_id);
    }

    fn set_keyspace_name(&mut self, keyspace_name: Option<&str>) {
        self.wire_mut().set_keyspace_name(keyspace_name);
    }

    fn set_priority(&mut self, priority: kvrpcpb::CommandPri) {
        self.wire_mut().set_priority(priority);
    }

    fn set_priority_value(&mut self, priority: i32) {
        self.wire_mut().set_priority_value(priority);
    }

    fn set_not_fill_cache(&mut self, not_fill_cache: bool) {
        self.wire_mut().set_not_fill_cache(not_fill_cache);
    }

    fn set_isolation_level(&mut self, isolation_level: kvrpcpb::IsolationLevel) {
        self.wire_mut().set_isolation_level(isolation_level);
    }

    fn set_task_id(&mut self, task_id: u64) {
        self.wire_mut().set_task_id(task_id);
    }

    fn set_resource_group_tag(&mut self, resource_group_tag: Vec<u8>) {
        self.wire_mut().set_resource_group_tag(resource_group_tag);
    }

    fn set_request_source(&mut self, request_source: String) {
        self.wire_mut().set_request_source(request_source);
    }

    fn set_replica_read(&mut self, replica_read: bool) {
        self.wire_mut().set_replica_read(replica_read);
    }

    fn set_stale_read(&mut self, stale_read: bool) {
        self.wire_mut().set_stale_read(stale_read);
    }

    fn set_busy_threshold_ms(&mut self, busy_threshold_ms: u32) {
        self.wire_mut().set_busy_threshold_ms(busy_threshold_ms);
    }

    fn set_buckets_version(&mut self, buckets_version: u64) {
        self.wire_mut().set_buckets_version(buckets_version);
    }

    fn batch_priority(&self) -> u64 {
        self.wire().batch_priority()
    }

    fn resource_group_name(&self) -> Option<&str> {
        self.wire().resource_group_name()
    }

    fn set_resource_group_name(&mut self, resource_group_name: &str) {
        self.wire_mut().set_resource_group_name(resource_group_name);
    }

    fn set_resource_control_penalty(&mut self, penalty: Option<crate::proto::resource_manager::Consumption>) {
        self.wire_mut().set_resource_control_penalty(penalty);
    }

    fn set_resource_control_priority_if_unset(&mut self, priority: u64) {
        self.wire_mut().set_resource_control_priority_if_unset(priority);
    }

    fn set_max_execution_duration_ms(&mut self, duration_ms: u64) {
        self.wire_mut().set_max_execution_duration_ms(duration_ms);
    }

    fn max_execution_duration_ms(&self) -> u64 {
        self.wire().max_execution_duration_ms()
    }

    fn has_read_lock_context(&self, resolved: &[u64], committed: &[u64]) -> bool {
        self.wire().has_read_lock_context(resolved, committed)
    }

    fn set_resolved_locks(&mut self, resolved_locks: Vec<u64>) {
        self.wire_mut().set_resolved_locks(resolved_locks);
    }

    fn set_committed_locks(&mut self, committed_locks: Vec<u64>) {
        self.wire_mut().set_committed_locks(committed_locks);
    }

    fn tikv_context(&self) -> Option<&kvrpcpb::Context> {
        self.wire().tikv_context()
    }

    fn tikv_context_mut(&mut self) -> Option<&mut Option<kvrpcpb::Context>> {
        self.wire_mut().tikv_context_mut()
    }

    fn dispatch_context_matches(&self, trace_id: Option<&[u8]>, trace_flags: u64) -> bool {
        self.wire().dispatch_context_matches(trace_id, trace_flags)
    }

    fn attach_context(&mut self, context: kvrpcpb::Context) -> bool {
        self.wire_mut().attach_context(context)
    }

    fn start_timestamp(&self) -> u64 {
        self.wire().start_timestamp()
    }

    fn encoded_request_size(&self) -> u64 {
        self.wire().encoded_request_size()
    }

    fn encoded_request_size_with_patch(&self, patch: &ResourceControlPatch) -> u64 {
        self.wire().encoded_request_size_with_patch(patch)
    }

    fn clone_request(&self) -> Option<Box<dyn Request>> {
        self.wire().clone_request()
    }

    fn apply_resource_control_patch(&mut self, patch: &ResourceControlPatch) {
        self.wire_mut().apply_resource_control_patch(patch);
    }

    fn network_request_size_with_patch(&self, patch: &ResourceControlPatch) -> u64 {
        self.wire().network_request_size_with_patch(patch)
    }

    fn counts_network_size(&self) -> bool {
        self.wire().counts_network_size()
    }

    fn network_request_size(&self) -> u64 {
        self.wire().network_request_size()
    }

    fn is_network_read_request(&self) -> bool {
        self.wire().is_network_read_request()
    }

    fn decode_transport_response(&self, response: &mut dyn Any) -> Result<()> {
        self.wire().decode_transport_response(response)
    }

    fn is_resource_control_write(&self) -> bool {
        self.wire().is_resource_control_write()
    }

    fn is_resource_control_coprocessor(&self) -> bool {
        self.wire().is_resource_control_coprocessor()
    }

    fn resource_control_coprocessor_type(&self) -> Option<i64> {
        self.wire().resource_control_coprocessor_type()
    }
}

impl KvRequest for TxnRequest {
    type Response = TxnResponse;

    fn key_mode(&self) -> Option<KeyMode> {
        with_command!(self, request => request.key_mode())
    }

    fn typed_response(&self, response: Box<dyn Any>) -> TxnResponse {
        const WRONG: &str = "Downcast failed: request and response type mismatch";
        match self {
            Self::PessimisticLock(_) => TxnResponse::PessimisticLock(response.downcast().expect(WRONG)),
            Self::Prewrite(_) => TxnResponse::Prewrite(response.downcast().expect(WRONG)),
            Self::Commit(_) => TxnResponse::Commit(response.downcast().expect(WRONG)),
        }
    }

    fn decode_response(&self, response: &mut TxnResponse, codec: Option<&ApiV2Codec>) -> Result<()> {
        match (self, response) {
            (Self::PessimisticLock(request), TxnResponse::PessimisticLock(response)) => {
                request.decode_response(response, codec)
            }
            (Self::Prewrite(request), TxnResponse::Prewrite(response)) => request.decode_response(response, codec),
            (Self::Commit(request), TxnResponse::Commit(response)) => request.decode_response(response, codec),
            _ => unreachable!("{MISMATCH}"),
        }
    }

    fn decode_v1_response(&self, response: &mut TxnResponse, codec: Option<&ApiV1Codec>) -> Result<()> {
        match (self, response) {
            (Self::PessimisticLock(request), TxnResponse::PessimisticLock(response)) => {
                request.decode_v1_response(response, codec)
            }
            (Self::Prewrite(request), TxnResponse::Prewrite(response)) => request.decode_v1_response(response, codec),
            (Self::Commit(request), TxnResponse::Commit(response)) => request.decode_v1_response(response, codec),
            _ => unreachable!("{MISMATCH}"),
        }
    }
}

impl Shardable for TxnRequest {
    type Shard = TxnShard;

    fn shards<'a>(
        &self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(TxnShard, RegionWithLeader)>> {
        match self {
            Self::PessimisticLock(request) => {
                request.shards(pd_client).map_ok(|(shard, region)| (TxnShard::PessimisticLock(shard), region)).boxed()
            }
            Self::Prewrite(request) => {
                request.shards(pd_client).map_ok(|(shard, region)| (TxnShard::Prewrite(shard), region)).boxed()
            }
            Self::Commit(request) => {
                request.shards(pd_client).map_ok(|(shard, region)| (TxnShard::Commit(shard), region)).boxed()
            }
        }
    }

    fn take_shards<'a>(
        &mut self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(TxnShard, RegionWithLeader)>> {
        match self {
            Self::PessimisticLock(request) => request
                .take_shards(pd_client)
                .map_ok(|(shard, region)| (TxnShard::PessimisticLock(shard), region))
                .boxed(),
            Self::Prewrite(request) => {
                request.take_shards(pd_client).map_ok(|(shard, region)| (TxnShard::Prewrite(shard), region)).boxed()
            }
            Self::Commit(request) => {
                request.take_shards(pd_client).map_ok(|(shard, region)| (TxnShard::Commit(shard), region)).boxed()
            }
        }
    }

    fn take_shards_blocking(
        &mut self,
        pd_client: &Arc<impl PdClient>,
    ) -> Vec<Result<(TxnShard, RegionWithLeader)>> {
        match self {
            Self::PessimisticLock(request) => {
                take_pessimistic_lock_shards_blocking(request, pd_client, TxnShard::PessimisticLock)
            }
            Self::Prewrite(request) => take_prewrite_shards_blocking(request, pd_client, TxnShard::Prewrite),
            Self::Commit(request) => take_commit_shards_blocking(request, pd_client, TxnShard::Commit),
        }
    }

    fn observe_grouping(&self, region_groups: usize, batches: usize, regroup: bool) {
        with_command!(self, request => request.observe_grouping(region_groups, batches, regroup));
    }

    fn observe_batch_backoff(&self, sleep_ms: u64, types: &[&'static str]) {
        with_command!(self, request => request.observe_batch_backoff(sleep_ms, types));
    }

    fn absorbs_forked_backoff(&self) -> bool {
        with_command!(self, request => request.absorbs_forked_backoff())
    }

    fn failure_cancels_others(&self) -> bool {
        with_command!(self, request => request.failure_cancels_others())
    }

    fn primary_goes_first(&self, shard: &TxnShard) -> bool {
        match (self, shard) {
            (Self::PessimisticLock(request), TxnShard::PessimisticLock(shard)) => request.primary_goes_first(shard),
            (Self::Prewrite(request), TxnShard::Prewrite(shard)) => request.primary_goes_first(shard),
            (Self::Commit(request), TxnShard::Commit(shard)) => request.primary_goes_first(shard),
            _ => unreachable!("{MISMATCH}"),
        }
    }

    fn retries_undetermined_result(&self) -> bool {
        with_command!(self, request => request.retries_undetermined_result())
    }

    fn apply_shard(&mut self, shard: TxnShard) {
        match (self, shard) {
            (Self::PessimisticLock(request), TxnShard::PessimisticLock(shard)) => request.apply_shard(shard),
            (Self::Prewrite(request), TxnShard::Prewrite(shard)) => request.apply_shard(shard),
            (Self::Commit(request), TxnShard::Commit(shard)) => request.apply_shard(shard),
            _ => unreachable!("{MISMATCH}"),
        }
    }

    fn clone_then_apply_shard(&self, shard: TxnShard) -> Self {
        match (self, shard) {
            (Self::PessimisticLock(request), TxnShard::PessimisticLock(shard)) => {
                request.as_ref().clone_then_apply_shard(shard).into()
            }
            (Self::Prewrite(request), TxnShard::Prewrite(shard)) => {
                request.as_ref().clone_then_apply_shard(shard).into()
            }
            (Self::Commit(request), TxnShard::Commit(shard)) => request.as_ref().clone_then_apply_shard(shard).into(),
            _ => unreachable!("{MISMATCH}"),
        }
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        with_command!(self, request => request.apply_store(store))
    }
}

impl HasRegionError for TxnResponse {
    fn region_error(&mut self) -> Option<crate::proto::errorpb::Error> {
        with_command!(self, response => response.region_error())
    }

    fn set_region_error(&mut self, error: crate::proto::errorpb::Error) {
        with_command!(self, response => response.set_region_error(error))
    }

    fn has_region_error(&self) -> bool {
        with_command!(self, response => response.has_region_error())
    }
}

impl HasKeyErrors for TxnResponse {
    fn key_errors(&mut self) -> Option<Vec<Error>> {
        with_command!(self, response => response.key_errors())
    }
}

/// None of the three commands answers item by item, so the item-level
/// defaults of [`HasLocks`] are theirs.
impl HasLocks for TxnResponse {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        with_command!(self, response => response.take_locks())
    }

    fn take_response_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        with_command!(self, response => response.take_response_locks())
    }
}

impl Merge<ResponseWithShard<TxnResponse, TxnShard>> for CollectPessimisticLock {
    type Out = PessimisticLockOutput;

    fn merge(&self, input: Vec<Result<ResponseWithShard<TxnResponse, TxnShard>>>) -> Result<Self::Out> {
        collect_pessimistic_lock(
            input
                .into_iter()
                .map(|answer| {
                    answer.map(|ResponseWithShard(response, shard)| {
                        ResponseWithShard(response.into_pessimistic_lock(), shard.into_pessimistic_lock())
                    })
                })
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    /// The names of the methods between `start` and the end of that item.
    fn methods(source: &str, start: &str) -> BTreeSet<String> {
        let from = source.find(start).unwrap_or_else(|| panic!("no `{start}`"));
        source[from..]
            .lines()
            .take_while(|line| *line != "}")
            .filter_map(|line| {
                let line = line.trim_start();
                let line = line.strip_prefix("async ").unwrap_or(line);
                let name = line.strip_prefix("fn ")?;
                Some(name[..name.find(['(', '<'])?].to_owned())
            })
            .collect()
    }

    /// A method left to its default answers for the wrapper, not for the
    /// request in it: every one the request can answer itself is forwarded.
    #[test]
    fn every_request_method_is_forwarded() {
        let this = include_str!("txn_request.rs");
        let declared = methods(include_str!("../store/request.rs"), "pub trait Request: Any");
        assert!(declared.len() > 40, "{declared:?}");
        let forwarded = methods(this, "impl Request for TxnRequest {");
        assert_eq!(declared.difference(&forwarded).collect::<Vec<_>>(), Vec::<&String>::new());

        let requests = include_str!("requests.rs");
        for (owner, wrapper) in [
            ("impl Shardable for kvrpcpb::PessimisticLockRequest {", "impl Shardable for TxnRequest {"),
            ("impl Shardable for kvrpcpb::PrewriteRequest {", "impl Shardable for TxnRequest {"),
            ("impl Shardable for kvrpcpb::CommitRequest {", "impl Shardable for TxnRequest {"),
        ] {
            let owned = methods(requests, owner);
            let forwarded = methods(this, wrapper);
            assert!(!owned.is_empty());
            assert_eq!(owned.difference(&forwarded).collect::<Vec<_>>(), Vec::<&String>::new(), "{owner}");
        }
    }

    /// What looks for the protobuf finds it, and a response comes back as the
    /// request's command.
    #[test]
    fn the_wrapped_request_is_the_one_seen() {
        let mut request = TxnRequest::from(kvrpcpb::PrewriteRequest { start_version: 7, ..Default::default() });
        request.set_is_retry_request();
        let wire = request.as_any().downcast_ref::<kvrpcpb::PrewriteRequest>().expect("the prewrite itself");
        assert!(wire.context.as_ref().unwrap().is_retry_request);
        assert_eq!(request.start_timestamp(), 7);
        assert_eq!(request.label(), wire.label());
        let copy = request.clone_request().expect("a prewrite can be copied");
        assert!(copy.as_any().is::<kvrpcpb::PrewriteRequest>());

        let response = kvrpcpb::PrewriteResponse { min_commit_ts: 9, ..Default::default() };
        let response = request.typed_response(Box::new(response));
        assert!(response.is_clean());
        assert_eq!(response.into_prewrite().min_commit_ts, 9);
    }

    /// A plan is moved at every layer it passes through; the request in it is
    /// a pointer, as client-go's is.
    #[test]
    fn the_request_moves_as_a_pointer() {
        assert_eq!(std::mem::size_of::<TxnRequest>(), 16);
        assert_eq!(std::mem::size_of::<TxnResponse>(), 16);
    }
}
