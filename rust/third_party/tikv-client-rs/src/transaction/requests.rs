// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::iter;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use futures::stream::BoxStream;
use futures::stream::{self};
use futures::StreamExt;

use crate::collect_single;
use crate::common::Error::PessimisticLockError;
use crate::kv::TXN_COMMIT_BATCH_SIZE;
use crate::pd::PdClient;
use crate::proto::kvrpcpb::LockInfo;
use crate::proto::kvrpcpb::TxnHeartBeatResponse;
use crate::proto::kvrpcpb::TxnInfo;
use crate::proto::kvrpcpb::{self};
use crate::range_request;
use crate::region::RegionWithLeader;
use crate::region_pinned;
use crate::request::Collect;
use crate::request::CollectSingle;
use crate::request::CollectWithShard;
use crate::request::DefaultProcessor;
use crate::request::KvRequest;
use crate::request::Merge;
use crate::request::Process;
use crate::request::RangeRequest;
use crate::request::ResponseWithShard;
use crate::request::Shardable;
use crate::request::SingleKey;
use crate::request::{Batchable, StoreRequest};
use crate::reversible_range_request;
use crate::shardable_key;
use crate::shardable_keys;
use crate::shardable_range;
use crate::store::RegionStore;
use crate::store::Request;
use crate::store::Store;
use crate::store::{region_stream_for_keys, region_stream_for_range};
use crate::store::{HasKeyErrors, HasRegionError};
use crate::transaction::requests::kvrpcpb::prewrite_request::PessimisticAction;
use crate::transaction::HasLocks;
use crate::util::iter::FlatMapOkIterExt;
use crate::Error;
use crate::Key;
use crate::KvPair;
use crate::Result;
use crate::Value;

// implement HasLocks for a response type that has a `pairs` field,
// where locks can be extracted from both the `pairs` and `error` fields
macro_rules! pair_locks {
    ($response_type:ty) => {
        impl HasLocks for $response_type {
            fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
                // A response-level key error means TiKV returned an
                // incomplete `pairs` list. client-go resolves that lock and
                // retries the original request; pair-level locks are only
                // meaningful when the response itself succeeded.
                if let Some(lock) = self.error.as_mut().and_then(|error| error.locked.take()) {
                    return vec![lock];
                }
                self.pairs
                    .iter_mut()
                    .filter_map(|pair| pair.error.as_mut().and_then(|error| error.locked.take()))
                    .collect()
            }

            fn take_response_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
                self.error
                    .as_mut()
                    .and_then(|error| error.locked.take())
                    .into_iter()
                    .collect()
            }

            fn take_clean_result_for_lock_retry(&mut self) -> Option<Self> {
                if self.error.is_some() {
                    return None;
                }
                let mut clean = Self::default();
                clean.pairs = std::mem::take(&mut self.pairs)
                    .into_iter()
                    .filter(|pair| pair.error.is_none())
                    .collect();
                Some(clean)
            }

            fn merge_clean_lock_retry_result(&mut self, mut clean: Self) {
                clean.pairs.append(&mut self.pairs);
                self.pairs = clean.pairs;
            }
        }
    };
}

// implement HasLocks for a response type that does not have a `pairs` field,
// where locks are only extracted from the `error` field
macro_rules! error_locks {
    ($response_type:ty) => {
        impl HasLocks for $response_type {
            fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
                self.error
                    .as_mut()
                    .and_then(|error| error.locked.take())
                    .into_iter()
                    .collect()
            }

            fn take_response_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
                self.take_locks()
            }
        }
    };
}

macro_rules! impl_txn_v2_response {
    ($request:ty, $response:ty, $decode:expr) => {
        impl KvRequest for $request {
            type Response = $response;

            fn key_mode(&self) -> Option<crate::request::KeyMode> {
                Some(crate::request::KeyMode::Txn)
            }

            fn decode_response(
                &self,
                response: &mut Self::Response,
                codec: Option<&crate::request::ApiV2Codec>,
            ) -> Result<()> {
                let Some(codec) = codec else {
                    return Ok(());
                };
                $decode(codec, response)
            }

            fn decode_v1_response(
                &self,
                response: &mut Self::Response,
                codec: Option<&crate::request::ApiV1Codec>,
            ) -> Result<()> {
                if let (Some(codec), Some(region_error)) = (codec, &mut response.region_error) {
                    codec.decode_region_error(region_error)?;
                }
                Ok(())
            }
        }
    };
}

/// API V2 commands added after the V1 response-codec command matrix.
///
/// `codec_v1.go` has no switch case for these responses, but its
/// `decodeRegionError` rewrites the response's region error in place before
/// the switch, so their region errors are decoded all the same.
macro_rules! impl_txn_v2_only_response {
    ($request:ty, $response:ty, $decode:expr) => {
        impl KvRequest for $request {
            type Response = $response;

            fn key_mode(&self) -> Option<crate::request::KeyMode> {
                Some(crate::request::KeyMode::Txn)
            }

            fn decode_response(
                &self,
                response: &mut Self::Response,
                codec: Option<&crate::request::ApiV2Codec>,
            ) -> Result<()> {
                let Some(codec) = codec else {
                    return Ok(());
                };
                $decode(codec, response)
            }

            fn decode_v1_response(
                &self,
                response: &mut Self::Response,
                codec: Option<&crate::request::ApiV1Codec>,
            ) -> Result<()> {
                if let (Some(codec), Some(region_error)) = (codec, &mut response.region_error) {
                    codec.decode_region_error(region_error)?;
                }
                Ok(())
            }
        }
    };
}

pub fn new_get_request(key: Vec<u8>, timestamp: u64) -> kvrpcpb::GetRequest {
    let mut req = kvrpcpb::GetRequest::default();
    req.key = key;
    req.version = timestamp;
    req
}

impl KvRequest for kvrpcpb::GetRequest {
    type Response = kvrpcpb::GetResponse;

    fn key_mode(&self) -> Option<crate::request::KeyMode> {
        Some(crate::request::KeyMode::Txn)
    }

    fn decode_response(
        &self,
        response: &mut Self::Response,
        codec: Option<&crate::request::ApiV2Codec>,
    ) -> Result<()> {
        let Some(codec) = codec else {
            return Ok(());
        };
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        if let Some(key_error) = &mut response.error {
            codec.decode_key_error(key_error)?;
        }
        Ok(())
    }

    fn decode_v1_response(
        &self,
        response: &mut Self::Response,
        codec: Option<&crate::request::ApiV1Codec>,
    ) -> Result<()> {
        if let (Some(codec), Some(region_error)) = (codec, &mut response.region_error) {
            codec.decode_region_error(region_error)?;
        }
        Ok(())
    }
}

shardable_key!(kvrpcpb::GetRequest);
collect_single!(kvrpcpb::GetResponse);
impl SingleKey for kvrpcpb::GetRequest {
    fn key(&self) -> &Vec<u8> {
        &self.key
    }
}

impl Process<kvrpcpb::GetResponse> for DefaultProcessor {
    type Out = Option<Value>;

    fn process(&self, input: Result<kvrpcpb::GetResponse>) -> Result<Self::Out> {
        let input = input?;
        // client-go's KVSnapshot.Get treats an empty ValueEntry as absent in
        // addition to TiKV's explicit not_found bit.
        Ok(if input.not_found || input.value.is_empty() {
            None
        } else {
            Some(input.value)
        })
    }
}

impl_txn_v2_response!(
    kvrpcpb::CleanupRequest,
    kvrpcpb::CleanupResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::CleanupResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        if let Some(error) = &mut response.error {
            codec.decode_key_error(error)?;
        }
        Ok(())
    }
);

shardable_key!(kvrpcpb::CleanupRequest);
collect_single!(kvrpcpb::CleanupResponse);
error_locks!(kvrpcpb::CleanupResponse);

pub fn new_batch_get_request(keys: Vec<Vec<u8>>, timestamp: u64) -> kvrpcpb::BatchGetRequest {
    let mut req = kvrpcpb::BatchGetRequest::default();
    req.keys = keys;
    req.version = timestamp;
    req
}

// client-go `txnkv/txnsnapshot.batchGetKeysByRegions` limits each physical
// BatchGet request to this many keys after grouping them by region.
const SNAPSHOT_BATCH_GET_SIZE: usize = 5120;

impl_txn_v2_response!(
    kvrpcpb::BatchGetRequest,
    kvrpcpb::BatchGetResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::BatchGetResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        codec.decode_pairs(&mut response.pairs)?;
        if let Some(error) = &mut response.error {
            codec.decode_key_error(error)?;
        }
        Ok(())
    }
);

/// The shards of one region's group of keys.
pub(super) type RegionShards<S> = Vec<Result<(S, RegionWithLeader)>>;

/// A request's shards: its sorted keys grouped by region (client-go
/// `GroupSortedMutationsByRegion`), each group expanded into the region's
/// batches by `expand`. A key whose region cannot be located fails the
/// shards with that error, as it fails client-go's action.
fn shard_stream<'a, K, S>(
    keys: Vec<K>,
    pd_client: &'a Arc<impl PdClient>,
    mut expand: impl FnMut(Vec<K>, RegionWithLeader) -> RegionShards<S> + Send + 'a,
) -> BoxStream<'a, Result<(S, RegionWithLeader)>>
where
    K: AsRef<Key> + Send + Sync + 'static,
    S: Send + 'a,
{
    region_stream_for_keys::<K, K, _>(keys.into_iter(), pd_client.as_ref())
        .flat_map(move |group| {
            stream::iter(match group {
                Ok((keys, region)) => expand(keys, region),
                Err(error) => vec![Err(error)],
            })
        })
        .boxed()
}

/// [`shard_stream`]'s shards on the caller's goroutine: the groups come
/// from the region cache without a wait (client-go's grouping is a plain
/// call), and only a cache miss waits for PD.
fn shards_blocking<K, S>(
    keys: Vec<K>,
    pd_client: &Arc<impl PdClient>,
    mut expand: impl FnMut(Vec<K>, RegionWithLeader) -> RegionShards<S>,
) -> RegionShards<S>
where
    K: AsRef<Key>,
{
    let mut shards = Vec::new();
    for group in pd_client.group_keys_by_region_blocking::<K, K>(keys.into_iter()) {
        match group {
            // Most requests stay in one region: its shards are the answer.
            Ok((keys, region)) if shards.is_empty() => shards = expand(keys, region),
            Ok((keys, region)) => shards.extend(expand(keys, region)),
            Err(error) => shards.push(Err(error)),
        }
    }
    shards
}

/// One region's batches of at most `batch_size` items from `batcher`, each
/// shard owning its region (the last takes it, the others clone it).
fn region_batches<T, S>(
    batches: Vec<Vec<T>>,
    region: RegionWithLeader,
    mut shard: impl FnMut(Vec<T>) -> S,
) -> RegionShards<S> {
    let batch_count = batches.len();
    let mut region = Some(region);
    let mut out = Vec::with_capacity(batch_count);
    for (idx, batch) in batches.into_iter().enumerate() {
        let batch_region = if idx + 1 == batch_count {
            region.take().expect("last batch owns region")
        } else {
            region.as_ref().expect("region available").clone()
        };
        out.push(Ok((shard(batch), batch_region)));
    }
    out
}

/// Go `batched.appendBatchMutationsBySize`'s batch size.
fn two_pc_batch_size() -> u64 {
    if crate::util::eval_failpoint("twoPCRequestBatchSizeLimit", crate::util::FailpointValue)
        .ok()
        .flatten()
        .is_some()
    {
        1
    } else {
        TXN_COMMIT_BATCH_SIZE.load(Ordering::Relaxed)
    }
}

/// Splits one region's sorted owned keys into batches of at most
/// `SNAPSHOT_BATCH_GET_SIZE` without cloning inner key byte vectors
/// (Go `client-go` `txnkv/txnsnapshot/snapshot.go` `batchGetKeysByRegions`
/// slices per-region keys into `keys[start:end]` without copying key bytes).
fn split_region_batch_get_keys(
    keys: Vec<Vec<u8>>,
    region: RegionWithLeader,
) -> Vec<Result<(Vec<Vec<u8>>, RegionWithLeader)>> {
    if keys.is_empty() {
        return Vec::new();
    }
    if keys.len() <= SNAPSHOT_BATCH_GET_SIZE {
        return vec![Ok((keys, region))];
    }
    let batch_count = keys.len().div_ceil(SNAPSHOT_BATCH_GET_SIZE);
    let mut batches = Vec::with_capacity(batch_count);
    let mut iter = keys.into_iter();
    let mut region = Some(region);
    for idx in 0..batch_count {
        let batch: Vec<Vec<u8>> = iter.by_ref().take(SNAPSHOT_BATCH_GET_SIZE).collect();
        let batch_region = if idx + 1 == batch_count {
            region.take().expect("last batch owns region")
        } else {
            region.as_ref().expect("region available").clone()
        };
        batches.push(Ok((batch, batch_region)));
    }
    batches
}

fn sorted_keys(mut keys: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    if !keys.windows(2).all(|pair| pair[0] <= pair[1]) {
        keys.sort();
    }
    keys
}

fn batch_get_shards_from_keys<'a>(
    keys: Vec<Vec<u8>>,
    pd_client: &'a Arc<impl PdClient>,
) -> BoxStream<'a, Result<(Vec<Vec<u8>>, RegionWithLeader)>> {
    shard_stream(sorted_keys(keys), pd_client, split_region_batch_get_keys)
}

impl Shardable for kvrpcpb::BatchGetRequest {
    type Shard = Vec<Vec<u8>>;

    fn shards<'a>(
        &self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        batch_get_shards_from_keys(self.keys.clone(), pd_client)
    }

    fn take_shards<'a>(
        &mut self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        batch_get_shards_from_keys(std::mem::take(&mut self.keys), pd_client)
    }

    fn take_shards_blocking(
        &mut self,
        pd_client: &Arc<impl PdClient>,
    ) -> Vec<Result<(Self::Shard, RegionWithLeader)>> {
        shards_blocking(sorted_keys(std::mem::take(&mut self.keys)), pd_client, split_region_batch_get_keys)
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        self.keys = shard;
    }

    /// The shard's copy, without cloning the vectors `apply_shard` replaces:
    /// re-cloning a whole transaction's keys for every region batch made a
    /// large commit quadratic. Every field is named, so a new one fails to
    /// compile here rather than being dropped.
    fn clone_then_apply_shard(&self, shard: Self::Shard) -> Self
    where
        Self: Sized + Clone,
    {
        let kvrpcpb::BatchGetRequest {
            context,
            keys: _,
            version,
            need_commit_ts,
        } = self;
        kvrpcpb::BatchGetRequest {
            context: context.clone(),
            keys: shard,
            version: *version,
            need_commit_ts: *need_commit_ts,
        }
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_region_from_store(store)?;
        self.set_replica_read(store.is_replica_read());
        self.set_stale_read(store.stale_read);
        self.set_busy_threshold_ms(store.busy_threshold_ms);
        Ok(())
    }
}

impl Merge<kvrpcpb::BatchGetResponse> for Collect {
    type Out = Vec<KvPair>;

    fn merge(&self, input: Vec<Result<kvrpcpb::BatchGetResponse>>) -> Result<Self::Out> {
        input
            .into_iter()
            .flat_map_ok(|resp| resp.pairs.into_iter().map(Into::into))
            .collect()
    }
}

pub fn new_scan_request(
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    timestamp: u64,
    limit: u32,
    key_only: bool,
    reverse: bool,
    sample_step: u32,
) -> kvrpcpb::ScanRequest {
    let mut req = kvrpcpb::ScanRequest::default();
    if !reverse {
        req.start_key = start_key;
        req.end_key = end_key;
    } else {
        req.start_key = end_key;
        req.end_key = start_key;
    }
    req.limit = limit;
    req.key_only = key_only;
    req.version = timestamp;
    req.reverse = reverse;
    req.sample_step = sample_step;
    req
}

impl_txn_v2_response!(
    kvrpcpb::ScanRequest,
    kvrpcpb::ScanResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::ScanResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        codec.decode_pairs(&mut response.pairs)?;
        if let Some(error) = &mut response.error {
            codec.decode_key_error(error)?;
        }
        Ok(())
    }
);

reversible_range_request!(kvrpcpb::ScanRequest);
shardable_range!(kvrpcpb::ScanRequest);

impl Merge<kvrpcpb::ScanResponse> for Collect {
    type Out = Vec<KvPair>;

    fn merge(&self, input: Vec<Result<kvrpcpb::ScanResponse>>) -> Result<Self::Out> {
        input
            .into_iter()
            .flat_map_ok(|resp| resp.pairs.into_iter().map(Into::into))
            .collect()
    }
}

/// Scan response whose pair errors remain available to the snapshot scanner.
/// Region retry may inspect only the response-level error; pair errors are
/// source-owned iterator entries and are recovered with point reads.
#[derive(Clone)]
pub(crate) struct ScannerBatchResponse {
    pub(crate) pairs: Vec<kvrpcpb::KvPair>,
    region_error: Option<crate::proto::errorpb::Error>,
    error: Option<kvrpcpb::KeyError>,
}

#[derive(Clone, Copy)]
pub(crate) struct PreserveScannerPairErrors;

impl Process<kvrpcpb::ScanResponse> for PreserveScannerPairErrors {
    type Out = ScannerBatchResponse;

    fn process(&self, input: Result<kvrpcpb::ScanResponse>) -> Result<Self::Out> {
        let response = input?;
        Ok(ScannerBatchResponse {
            pairs: response.pairs,
            region_error: response.region_error.map(|error| *error),
            error: response.error.map(|error| *error),
        })
    }
}

impl HasKeyErrors for ScannerBatchResponse {
    fn key_errors(&mut self) -> Option<Vec<Error>> {
        self.error.take().map(|error| vec![error.into()])
    }
}

impl HasRegionError for ScannerBatchResponse {
    fn region_error(&mut self) -> Option<crate::proto::errorpb::Error> {
        self.region_error.take()
    }

    fn set_region_error(&mut self, error: crate::proto::errorpb::Error) {
        self.region_error = Some(error);
    }

    fn has_region_error(&self) -> bool {
        self.region_error.is_some()
    }
}

#[cfg(test)]
#[derive(Clone, Copy)]
pub(crate) struct CollectScannerPairs;

#[cfg(test)]
impl Merge<ScannerBatchResponse> for CollectScannerPairs {
    type Out = Vec<kvrpcpb::KvPair>;

    fn merge(&self, input: Vec<Result<ScannerBatchResponse>>) -> Result<Self::Out> {
        input
            .into_iter()
            .flat_map_ok(|response| response.pairs)
            .collect()
    }
}

/// One source scanner refill together with the exact region shard selected by
/// the retry owner. The shard drives continuation across empty regions.
pub(crate) struct ScannerRegionBatch {
    pub(crate) pairs: Vec<kvrpcpb::KvPair>,
    pub(crate) range: (Vec<u8>, Vec<u8>),
}

#[derive(Clone, Copy)]
pub(crate) struct CollectScannerRegionBatch;

impl Merge<ResponseWithShard<ScannerBatchResponse, (Vec<u8>, Vec<u8>)>>
    for CollectScannerRegionBatch
{
    type Out = ScannerRegionBatch;

    fn merge(
        &self,
        input: Vec<Result<ResponseWithShard<ScannerBatchResponse, (Vec<u8>, Vec<u8>)>>>,
    ) -> Result<Self::Out> {
        let mut input = input.into_iter();
        let response = input
            .next()
            .ok_or_else(|| Error::StringError("scanner selected no region".to_owned()))??;
        if input.next().is_some() {
            return Err(Error::StringError(
                "scanner selected more than one region".to_owned(),
            ));
        }
        Ok(ScannerRegionBatch {
            pairs: response.0.pairs,
            range: response.1,
        })
    }
}

pub fn new_resolve_lock_request(
    start_version: u64,
    commit_version: u64,
    is_txn_file: bool,
) -> kvrpcpb::ResolveLockRequest {
    let mut req = kvrpcpb::ResolveLockRequest::default();
    req.start_version = start_version;
    req.commit_version = commit_version;
    req.is_txn_file = is_txn_file;
    req
}

pub fn new_batch_resolve_lock_request(txn_infos: Vec<TxnInfo>) -> kvrpcpb::ResolveLockRequest {
    let mut req = kvrpcpb::ResolveLockRequest::default();
    req.txn_infos = txn_infos;
    req
}

// A ResolveLockRequest goes to the region its caller names, with or without
// keys; the caller handles a region error, as client-go's do.
region_pinned!(kvrpcpb::ResolveLockRequest);

impl_txn_v2_response!(
    kvrpcpb::ResolveLockRequest,
    kvrpcpb::ResolveLockResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::ResolveLockResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        if let Some(error) = &mut response.error {
            codec.decode_key_error(error)?;
        }
        Ok(())
    }
);

pub fn new_prewrite_request(
    mutations: Vec<kvrpcpb::Mutation>,
    primary_lock: Vec<u8>,
    start_version: u64,
    lock_ttl: u64,
) -> kvrpcpb::PrewriteRequest {
    let mut req = kvrpcpb::PrewriteRequest::default();
    req.mutations = mutations;
    req.primary_lock = primary_lock;
    req.start_version = start_version;
    req.lock_ttl = lock_ttl;
    req.txn_size = req.mutations.len() as u64;

    req
}

pub fn new_pessimistic_prewrite_request(
    mutations: Vec<kvrpcpb::Mutation>,
    primary_lock: Vec<u8>,
    start_version: u64,
    lock_ttl: u64,
    for_update_ts: u64,
) -> kvrpcpb::PrewriteRequest {
    let len = mutations.len();
    let mut req = new_prewrite_request(mutations, primary_lock, start_version, lock_ttl);
    req.for_update_ts = for_update_ts;
    req.pessimistic_actions =
        iter::repeat_n(PessimisticAction::DoPessimisticCheck.into(), len).collect();
    req
}

impl_txn_v2_response!(
    kvrpcpb::PrewriteRequest,
    kvrpcpb::PrewriteResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::PrewriteResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        codec.decode_key_errors(&mut response.errors)
    }
);

struct PrewriteShardItem {
    mutation: kvrpcpb::Mutation,
    pessimistic_action: i32,
    for_update_ts_constraint: Option<u64>,
}

impl AsRef<Key> for PrewriteShardItem {
    fn as_ref(&self) -> &Key {
        self.mutation.as_ref()
    }
}

struct PrewriteShardBatcher;

impl Batchable for PrewriteShardBatcher {
    type Item = PrewriteShardItem;

    fn item_size(item: &Self::Item) -> u64 {
        kvrpcpb::PrewriteRequest::item_size(&item.mutation)
    }
}

/// A prewrite's sorted items and the expansion of one region's group into
/// its batches (client-go `doActionOnGroupMutations` over
/// `GroupSortedMutationsByRegion`).
#[allow(clippy::type_complexity)]
fn prewrite_shard_plan<S: 'static>(
    mutations: Vec<kvrpcpb::Mutation>,
    pessimistic_actions: &[i32],
    for_update_ts_constraints: &[kvrpcpb::prewrite_request::ForUpdateTsConstraint],
    retry: bool,
    shard: fn(<kvrpcpb::PrewriteRequest as Shardable>::Shard) -> S,
) -> (
    Vec<PrewriteShardItem>,
    impl FnMut(Vec<PrewriteShardItem>, RegionWithLeader) -> RegionShards<S> + Send + 'static,
) {
    let has_constraints = !for_update_ts_constraints.is_empty();
    let mut constraints_by_index = if has_constraints {
        let mut table = vec![None; mutations.len()];
        for constraint in for_update_ts_constraints {
            if let Some(slot) = table.get_mut(constraint.index as usize) {
                *slot = Some(constraint.expected_for_update_ts);
            }
        }
        table
    } else {
        Vec::new()
    };
    let mut items = Vec::with_capacity(mutations.len());
    for (index, mutation) in mutations.into_iter().enumerate() {
        let pessimistic_action = pessimistic_actions
            .get(index)
            .copied()
            .unwrap_or(PessimisticAction::SkipPessimisticCheck as i32);
        let for_update_ts_constraint = constraints_by_index.get_mut(index).and_then(Option::take);
        items.push(PrewriteShardItem {
            mutation,
            pessimistic_action,
            for_update_ts_constraint,
        });
    }
    if !items
        .windows(2)
        .all(|pair| pair[0].mutation.key <= pair[1].mutation.key)
    {
        items.sort_by(|a, b| a.mutation.key.cmp(&b.mutation.key));
    }
    let batch_size = two_pc_batch_size();
    let input_len = items.len();
    let expand = move |items: Vec<PrewriteShardItem>, region: RegionWithLeader| {
        let region_txn_size = if retry { u64::MAX } else { items.len() as u64 };
        let batches = PrewriteShardBatcher::batches(items, batch_size);
        region_batches(batches, region, |batch| {
            let len = batch.len();
            let mut batch_mutations = Vec::with_capacity(len);
            let mut batch_actions = Vec::with_capacity(len);
            let mut batch_constraints = if has_constraints { Vec::with_capacity(len) } else { Vec::new() };
            for item in batch {
                batch_mutations.push(item.mutation);
                batch_actions.push(item.pessimistic_action);
                if has_constraints {
                    batch_constraints.push(item.for_update_ts_constraint);
                }
            }
            let is_single_batch = batch_mutations.len() == input_len;
            shard((batch_mutations, batch_actions, batch_constraints, region_txn_size, is_single_batch))
        })
    };
    (items, expand)
}

fn prewrite_shards_from_parts<'a>(
    mutations: Vec<kvrpcpb::Mutation>,
    pessimistic_actions: &[i32],
    for_update_ts_constraints: &[kvrpcpb::prewrite_request::ForUpdateTsConstraint],
    retry: bool,
    pd_client: &'a Arc<impl PdClient>,
) -> BoxStream<'a, Result<(<kvrpcpb::PrewriteRequest as Shardable>::Shard, RegionWithLeader)>> {
    let (items, expand) = prewrite_shard_plan(mutations, pessimistic_actions, for_update_ts_constraints, retry, |shard| shard);
    shard_stream(items, pd_client, expand)
}

/// A prewrite's shards as `shard` makes them, taking its mutations.
pub(super) fn take_prewrite_shards_blocking<S: 'static>(
    request: &mut kvrpcpb::PrewriteRequest,
    pd_client: &Arc<impl PdClient>,
    shard: fn(<kvrpcpb::PrewriteRequest as Shardable>::Shard) -> S,
) -> RegionShards<S> {
    let retry = request
        .context
        .as_ref()
        .is_some_and(|context| context.is_retry_request);
    let (items, expand) = prewrite_shard_plan(
        std::mem::take(&mut request.mutations),
        &std::mem::take(&mut request.pessimistic_actions),
        &std::mem::take(&mut request.for_update_ts_constraints),
        retry,
        shard,
    );
    shards_blocking(items, pd_client, expand)
}

impl Shardable for kvrpcpb::PrewriteRequest {
    // The protobuf stores pessimistic actions and for-update constraints in
    // arrays parallel to `mutations`. Keep that metadata attached while keys
    // are sorted, grouped by region, and split into physical request batches.
    // The fourth element is the source `TxnSize`: the number of mutations in
    // the region, or `MaxUint64` when an already-sent batch is re-sharded.
    // The final bool records whether this shard still holds every mutation of
    // the request being sharded so single-region 1PC retries keep `try_one_pc`.
    type Shard = (Vec<kvrpcpb::Mutation>, Vec<i32>, Vec<Option<u64>>, u64, bool);

    fn shards<'a>(
        &self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        let retry = self
            .context
            .as_ref()
            .is_some_and(|context| context.is_retry_request);
        prewrite_shards_from_parts(
            self.mutations.clone(),
            &self.pessimistic_actions,
            &self.for_update_ts_constraints,
            retry,
            pd_client,
        )
    }

    fn take_shards<'a>(
        &mut self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        let retry = self
            .context
            .as_ref()
            .is_some_and(|context| context.is_retry_request);
        let mutations = std::mem::take(&mut self.mutations);
        let pessimistic_actions = std::mem::take(&mut self.pessimistic_actions);
        let for_update_ts_constraints = std::mem::take(&mut self.for_update_ts_constraints);
        prewrite_shards_from_parts(
            mutations,
            &pessimistic_actions,
            &for_update_ts_constraints,
            retry,
            pd_client,
        )
    }

    fn take_shards_blocking(
        &mut self,
        pd_client: &Arc<impl PdClient>,
    ) -> Vec<Result<(Self::Shard, RegionWithLeader)>> {
        take_prewrite_shards_blocking(self, pd_client, |shard| shard)
    }

    // client-go `doActionOnGroupMutations` for a prewrite: every grouping
    // adds its regions to `PrewriteRegionNum`, and the first one's batches
    // are `prewriteTotalReqNum`.
    fn observe_grouping(&self, region_groups: usize, batches: usize, _regroup: bool) {
        crate::stats::observe_two_pc_regions("2pc_prewrite", self.context.as_ref(), region_groups);
        if let Some(committer) =
            crate::util::committer_detail_from_context(&crate::trace::current_trace_context())
        {
            let mut detail = committer.detail.lock().unwrap();
            detail.prewrite_region_num = detail
                .prewrite_region_num
                .wrapping_add(region_groups as i32);
            if detail.prewrite_request_num == 0 {
                detail.prewrite_request_num = batches;
            }
        }
    }

    // client-go's batch executor records a prewrite batch's Backoffer when it
    // slept longer than any batch before it.
    fn observe_batch_backoff(&self, sleep_ms: u64, types: &[&'static str]) {
        if let Some(committer) =
            crate::util::committer_detail_from_context(&crate::trace::current_trace_context())
        {
            let mut detail = committer.detail.lock().unwrap();
            detail.record_prewrite_backoff(sleep_ms, types);
        }
    }

    // client-go's 2PC batch executor keeps each batch's Backoffer apart.
    fn absorbs_forked_backoff(&self) -> bool {
        false
    }

    // client-go `handleRegionErr` fails an async-commit or 1PC prewrite on
    // `UndeterminedResult`; a standard 2PC one retries.
    fn retries_undetermined_result(&self) -> bool {
        !self.use_async_commit && !self.try_one_pc
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        let (mutations, pessimistic_actions, constraints, region_txn_size, is_single_batch) = shard;
        let has_primary = mutations
            .iter()
            .any(|mutation| mutation.key == self.primary_lock);
        // Only need to set secondary keys if we're sending the primary key.
        if !self.use_async_commit || !has_primary {
            self.secondaries = vec![];
        }

        // Only if there is only one request to send (Go `client-go`
        // `prewrite.go`: keep `TryOnePc` across single-batch retries even
        // after `TxnSize` has been set to `u64::MAX`).
        if self.try_one_pc && (!has_primary || !is_single_batch) {
            self.try_one_pc = false;
        }

        self.txn_size = region_txn_size;
        self.mutations = mutations;
        self.pessimistic_actions = pessimistic_actions;
        self.for_update_ts_constraints = constraints
            .into_iter()
            .enumerate()
            .filter_map(|(index, expected_for_update_ts)| {
                expected_for_update_ts.map(|expected_for_update_ts| {
                    kvrpcpb::prewrite_request::ForUpdateTsConstraint {
                        index: index as u32,
                        expected_for_update_ts,
                    }
                })
            })
            .collect();
    }

    /// The shard's copy, without cloning the vectors `apply_shard` replaces:
    /// re-cloning a whole transaction's keys for every region batch made a
    /// large commit quadratic. Every field is named, so a new one fails to
    /// compile here rather than being dropped.
    fn clone_then_apply_shard(&self, shard: Self::Shard) -> Self
    where
        Self: Sized + Clone,
    {
        let kvrpcpb::PrewriteRequest {
            context,
            mutations: _,
            primary_lock,
            start_version,
            lock_ttl,
            skip_constraint_check,
            pessimistic_actions: _,
            txn_size,
            for_update_ts,
            min_commit_ts,
            use_async_commit,
            secondaries,
            try_one_pc,
            max_commit_ts,
            assertion_level,
            for_update_ts_constraints: _,
            txn_file_chunks,
        } = self;
        let mut cloned = kvrpcpb::PrewriteRequest {
            context: context.clone(),
            mutations: Vec::new(),
            primary_lock: primary_lock.clone(),
            start_version: *start_version,
            lock_ttl: *lock_ttl,
            skip_constraint_check: *skip_constraint_check,
            pessimistic_actions: Vec::new(),
            txn_size: *txn_size,
            for_update_ts: *for_update_ts,
            min_commit_ts: *min_commit_ts,
            use_async_commit: *use_async_commit,
            secondaries: secondaries.clone(),
            try_one_pc: *try_one_pc,
            max_commit_ts: *max_commit_ts,
            assertion_level: *assertion_level,
            for_update_ts_constraints: Vec::new(),
            txn_file_chunks: txn_file_chunks.clone(),
        };
        cloned.apply_shard(shard);
        cloned
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_region_from_store(store)?;
        self.set_replica_read(store.is_replica_read());
        self.set_stale_read(store.stale_read);
        Ok(())
    }
}

impl Batchable for kvrpcpb::PrewriteRequest {
    type Item = kvrpcpb::Mutation;

    fn item_size(item: &Self::Item) -> u64 {
        let mut size = item.key.len() as u64;
        size += item.value.len() as u64;
        size
    }
}

pub fn new_commit_request(
    keys: Vec<Vec<u8>>,
    start_version: u64,
    commit_version: u64,
) -> kvrpcpb::CommitRequest {
    let mut req = kvrpcpb::CommitRequest::default();
    req.keys = keys;
    req.start_version = start_version;
    req.commit_version = commit_version;

    req
}

impl_txn_v2_response!(
    kvrpcpb::CommitRequest,
    kvrpcpb::CommitResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::CommitResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        if let Some(error) = &mut response.error {
            codec.decode_key_error(error)?;
        }
        Ok(())
    }
);

/// The sorted keys of a 2PC key request and the expansion of one region's
/// group into its batches.
fn two_pc_key_shard_plan<B: Batchable<Item = Vec<u8>>, S: 'static>(
    keys: Vec<Vec<u8>>,
    shard: fn(Vec<Vec<u8>>) -> S,
) -> (
    Vec<Vec<u8>>,
    impl FnMut(Vec<Vec<u8>>, RegionWithLeader) -> RegionShards<S> + Send + 'static,
) {
    let batch_size = two_pc_batch_size();
    (sorted_keys(keys), move |keys, region| region_batches(B::batches(keys, batch_size), region, shard))
}

fn two_pc_key_shards<'a, B: Batchable<Item = Vec<u8>>>(
    keys: Vec<Vec<u8>>,
    pd_client: &'a Arc<impl PdClient>,
) -> BoxStream<'a, Result<(Vec<Vec<u8>>, RegionWithLeader)>> {
    let (keys, expand) = two_pc_key_shard_plan::<B, _>(keys, |batch| batch);
    shard_stream(keys, pd_client, expand)
}

/// A commit's shards as `shard` makes them, taking its keys.
pub(super) fn take_commit_shards_blocking<S: 'static>(
    request: &mut kvrpcpb::CommitRequest,
    pd_client: &Arc<impl PdClient>,
    shard: fn(Vec<Vec<u8>>) -> S,
) -> RegionShards<S> {
    let (keys, expand) =
        two_pc_key_shard_plan::<kvrpcpb::CommitRequest, _>(std::mem::take(&mut request.keys), shard);
    shards_blocking(keys, pd_client, expand)
}

impl Shardable for kvrpcpb::CommitRequest {
    type Shard = Vec<Vec<u8>>;

    fn shards<'a>(
        &self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        two_pc_key_shards::<Self>(self.keys.clone(), pd_client)
    }

    fn take_shards<'a>(
        &mut self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        two_pc_key_shards::<Self>(std::mem::take(&mut self.keys), pd_client)
    }

    fn take_shards_blocking(
        &mut self,
        pd_client: &Arc<impl PdClient>,
    ) -> Vec<Result<(Self::Shard, RegionWithLeader)>> {
        take_commit_shards_blocking(self, pd_client, |batch| batch)
    }

    // client-go groups all of a commit's keys once. An ordinary commit sends
    // its primary batch and the others as two requests, so the committer
    // counted that grouping (`primary_commit_batch`).
    fn observe_grouping(&self, region_groups: usize, _batches: usize, regroup: bool) {
        if regroup || self.use_async_commit {
            crate::stats::observe_two_pc_regions("2pc_commit", self.context.as_ref(), region_groups);
        }
    }

    // client-go's 2PC batch executor keeps each batch's Backoffer apart.
    fn absorbs_forked_backoff(&self) -> bool {
        false
    }

    fn failure_cancels_others(&self) -> bool {
        false
    }

    // A primary batch whose region split since it was grouped: a secondary
    // committed ahead of the primary could outlive a transaction whose
    // primary is then refused.
    fn primary_goes_first(&self, shard: &Self::Shard) -> bool {
        self.commit_role == kvrpcpb::CommitRole::Primary as i32
            && !self.use_async_commit
            && shard.iter().any(|key| *key == self.primary_key)
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        if !self.primary_key.is_empty() {
            self.commit_role = if shard.iter().any(|key| key == &self.primary_key) {
                kvrpcpb::CommitRole::Primary
            } else {
                kvrpcpb::CommitRole::Secondary
            } as i32;
        }
        self.keys = shard;
    }

    /// The shard's copy, without cloning the vectors `apply_shard` replaces:
    /// re-cloning a whole transaction's keys for every region batch made a
    /// large commit quadratic. Every field is named, so a new one fails to
    /// compile here rather than being dropped.
    fn clone_then_apply_shard(&self, shard: Self::Shard) -> Self
    where
        Self: Sized + Clone,
    {
        let kvrpcpb::CommitRequest {
            context,
            start_version,
            keys: _,
            commit_version,
            commit_role,
            primary_key,
            use_async_commit,
            is_txn_file,
        } = self;
        let mut cloned = kvrpcpb::CommitRequest {
            context: context.clone(),
            start_version: *start_version,
            keys: Vec::new(),
            commit_version: *commit_version,
            commit_role: *commit_role,
            primary_key: primary_key.clone(),
            use_async_commit: *use_async_commit,
            is_txn_file: *is_txn_file,
        };
        cloned.apply_shard(shard);
        cloned
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_region_from_store(store)?;
        self.set_replica_read(store.is_replica_read());
        self.set_stale_read(store.stale_read);
        Ok(())
    }
}

impl Batchable for kvrpcpb::CommitRequest {
    type Item = Vec<u8>;

    fn item_size(item: &Self::Item) -> u64 {
        item.len() as u64
    }
}

pub fn new_batch_rollback_request(
    keys: Vec<Vec<u8>>,
    start_version: u64,
) -> kvrpcpb::BatchRollbackRequest {
    let mut req = kvrpcpb::BatchRollbackRequest::default();
    req.keys = keys;
    req.start_version = start_version;

    req
}

impl_txn_v2_response!(
    kvrpcpb::BatchRollbackRequest,
    kvrpcpb::BatchRollbackResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::BatchRollbackResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        if let Some(error) = &mut response.error {
            codec.decode_key_error(error)?;
        }
        Ok(())
    }
);

impl Shardable for kvrpcpb::BatchRollbackRequest {
    type Shard = Vec<Vec<u8>>;

    fn shards<'a>(
        &self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        two_pc_key_shards::<Self>(self.keys.clone(), pd_client)
    }

    fn take_shards<'a>(
        &mut self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        two_pc_key_shards::<Self>(std::mem::take(&mut self.keys), pd_client)
    }

    // The committer counts the first grouping, whose primary batch it sends
    // as a request of its own (`rollback_with_retry_owner_blocking`).
    fn observe_grouping(&self, region_groups: usize, _batches: usize, regroup: bool) {
        if regroup {
            crate::stats::observe_two_pc_regions("2pc_cleanup", self.context.as_ref(), region_groups);
        }
    }

    // client-go's 2PC batch executor keeps each batch's Backoffer apart.
    fn absorbs_forked_backoff(&self) -> bool {
        false
    }

    fn failure_cancels_others(&self) -> bool {
        false
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        self.keys = shard;
    }

    /// The shard's copy, without cloning the vectors `apply_shard` replaces:
    /// re-cloning a whole transaction's keys for every region batch made a
    /// large commit quadratic. Every field is named, so a new one fails to
    /// compile here rather than being dropped.
    fn clone_then_apply_shard(&self, shard: Self::Shard) -> Self
    where
        Self: Sized + Clone,
    {
        let kvrpcpb::BatchRollbackRequest {
            context,
            start_version,
            keys: _,
            is_txn_file,
        } = self;
        kvrpcpb::BatchRollbackRequest {
            context: context.clone(),
            start_version: *start_version,
            keys: shard,
            is_txn_file: *is_txn_file,
        }
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_region_from_store(store)?;
        self.set_replica_read(store.is_replica_read());
        self.set_stale_read(store.stale_read);
        self.set_busy_threshold_ms(store.busy_threshold_ms);
        Ok(())
    }
}

impl Batchable for kvrpcpb::BatchRollbackRequest {
    type Item = Vec<u8>;

    fn item_size(item: &Self::Item) -> u64 {
        item.len() as u64
    }
}

pub fn new_pessimistic_rollback_request(
    keys: Vec<Vec<u8>>,
    start_version: u64,
    for_update_ts: u64,
) -> kvrpcpb::PessimisticRollbackRequest {
    let mut req = kvrpcpb::PessimisticRollbackRequest::default();
    req.keys = keys;
    req.start_version = start_version;
    req.for_update_ts = for_update_ts;

    req
}

impl_txn_v2_response!(
    kvrpcpb::PessimisticRollbackRequest,
    kvrpcpb::PessimisticRollbackResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::PessimisticRollbackResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        codec.decode_key_errors(&mut response.errors)
    }
);

impl Shardable for kvrpcpb::PessimisticRollbackRequest {
    type Shard = Vec<Vec<u8>>;

    fn shards<'a>(
        &self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        two_pc_key_shards::<Self>(self.keys.clone(), pd_client)
    }

    fn take_shards<'a>(
        &mut self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        two_pc_key_shards::<Self>(std::mem::take(&mut self.keys), pd_client)
    }

    fn observe_grouping(&self, region_groups: usize, _batches: usize, _regroup: bool) {
        crate::stats::observe_two_pc_regions("2pc_pessimistic_rollback", self.context.as_ref(), region_groups);
    }

    // client-go's 2PC batch executor keeps each batch's Backoffer apart.
    fn absorbs_forked_backoff(&self) -> bool {
        false
    }

    fn failure_cancels_others(&self) -> bool {
        false
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        self.keys = shard;
    }

    /// The shard's copy, without cloning the vectors `apply_shard` replaces:
    /// re-cloning a whole transaction's keys for every region batch made a
    /// large commit quadratic. Every field is named, so a new one fails to
    /// compile here rather than being dropped.
    fn clone_then_apply_shard(&self, shard: Self::Shard) -> Self
    where
        Self: Sized + Clone,
    {
        let kvrpcpb::PessimisticRollbackRequest {
            context,
            start_version,
            for_update_ts,
            keys: _,
        } = self;
        kvrpcpb::PessimisticRollbackRequest {
            context: context.clone(),
            start_version: *start_version,
            for_update_ts: *for_update_ts,
            keys: shard,
        }
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_region_from_store(store)?;
        self.set_replica_read(store.is_replica_read());
        self.set_stale_read(store.stale_read);
        self.set_busy_threshold_ms(store.busy_threshold_ms);
        Ok(())
    }
}

impl Batchable for kvrpcpb::PessimisticRollbackRequest {
    type Item = Vec<u8>;

    fn item_size(item: &Self::Item) -> u64 {
        item.len() as u64
    }
}

pub fn new_pessimistic_lock_request(
    mutations: Vec<kvrpcpb::Mutation>,
    primary_lock: Vec<u8>,
    start_version: u64,
    lock_ttl: u64,
    for_update_ts: u64,
    need_value: bool,
) -> kvrpcpb::PessimisticLockRequest {
    let mut req = kvrpcpb::PessimisticLockRequest::default();
    req.mutations = mutations;
    req.primary_lock = primary_lock;
    req.start_version = start_version;
    req.lock_ttl = lock_ttl;
    req.for_update_ts = for_update_ts;
    // The transaction owner fills call-specific first-lock, wait, wake-up,
    // existence, and minimum-commit fields after lowering the typed keys.
    req.is_first_lock = false;
    req.wait_timeout = 0;
    req.return_values = need_value;
    req.min_commit_ts = 0;

    req
}

impl_txn_v2_response!(
    kvrpcpb::PessimisticLockRequest,
    kvrpcpb::PessimisticLockResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::PessimisticLockResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        codec.decode_key_errors(&mut response.errors)
    }
);

/// A pessimistic lock's sorted mutations and the expansion of one region's
/// group into its batches, each keeping the request's wake-up mode.
#[allow(clippy::type_complexity)]
fn pessimistic_lock_shard_plan<S: 'static>(
    mut mutations: Vec<kvrpcpb::Mutation>,
    wake_up_mode: i32,
    shard: fn((Vec<kvrpcpb::Mutation>, i32)) -> S,
) -> (
    Vec<kvrpcpb::Mutation>,
    impl FnMut(Vec<kvrpcpb::Mutation>, RegionWithLeader) -> RegionShards<S> + Send + 'static,
) {
    if !mutations.windows(2).all(|pair| pair[0].key <= pair[1].key) {
        mutations.sort_by(|a, b| a.key.cmp(&b.key));
    }
    let batch_size = two_pc_batch_size();
    (mutations, move |mutations, region| {
        region_batches(kvrpcpb::PessimisticLockRequest::batches(mutations, batch_size), region, |batch| {
            shard((batch, wake_up_mode))
        })
    })
}

fn pessimistic_lock_shards_from_mutations<'a>(
    mutations: Vec<kvrpcpb::Mutation>,
    wake_up_mode: i32,
    pd_client: &'a Arc<impl PdClient>,
) -> BoxStream<'a, Result<((Vec<kvrpcpb::Mutation>, i32), RegionWithLeader)>> {
    let (mutations, expand) = pessimistic_lock_shard_plan(mutations, wake_up_mode, |shard| shard);
    shard_stream(mutations, pd_client, expand)
}

/// A pessimistic lock's shards as `shard` makes them, taking its mutations.
pub(super) fn take_pessimistic_lock_shards_blocking<S: 'static>(
    request: &mut kvrpcpb::PessimisticLockRequest,
    pd_client: &Arc<impl PdClient>,
    shard: fn((Vec<kvrpcpb::Mutation>, i32)) -> S,
) -> RegionShards<S> {
    let (mutations, expand) =
        pessimistic_lock_shard_plan(std::mem::take(&mut request.mutations), request.wake_up_mode, shard);
    shards_blocking(mutations, pd_client, expand)
}

impl Shardable for kvrpcpb::PessimisticLockRequest {
    // Preserve the wake-up protocol alongside each region's mutations. The
    // response merger must reject ForceLock's `results` field in normal mode,
    // matching client-go's two distinct response handlers.
    type Shard = (Vec<kvrpcpb::Mutation>, i32);

    fn shards<'a>(
        &self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        pessimistic_lock_shards_from_mutations(
            self.mutations.clone(),
            self.wake_up_mode,
            pd_client,
        )
    }

    fn take_shards<'a>(
        &mut self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        pessimistic_lock_shards_from_mutations(
            std::mem::take(&mut self.mutations),
            self.wake_up_mode,
            pd_client,
        )
    }

    fn take_shards_blocking(
        &mut self,
        pd_client: &Arc<impl PdClient>,
    ) -> Vec<Result<(Self::Shard, RegionWithLeader)>> {
        take_pessimistic_lock_shards_blocking(self, pd_client, |shard| shard)
    }

    // client-go's 2PC batch executor keeps each batch's Backoffer apart.
    fn absorbs_forked_backoff(&self) -> bool {
        false
    }

    fn failure_cancels_others(&self) -> bool {
        false
    }

    fn primary_goes_first(&self, (mutations, _): &Self::Shard) -> bool {
        mutations.iter().any(|mutation| mutation.key == self.primary_lock)
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        self.mutations = shard.0;
        self.wake_up_mode = shard.1;
    }

    /// The shard's copy, without cloning the vectors `apply_shard` replaces:
    /// re-cloning a whole transaction's keys for every region batch made a
    /// large commit quadratic. Every field is named, so a new one fails to
    /// compile here rather than being dropped.
    #[allow(deprecated)]
    fn clone_then_apply_shard(&self, shard: Self::Shard) -> Self
    where
        Self: Sized + Clone,
    {
        let kvrpcpb::PessimisticLockRequest {
            context,
            mutations: _,
            primary_lock,
            start_version,
            lock_ttl,
            for_update_ts,
            is_first_lock,
            wait_timeout,
            force,
            return_values,
            min_commit_ts,
            check_existence,
            lock_only_if_exists,
            wake_up_mode: _,
        } = self;
        kvrpcpb::PessimisticLockRequest {
            context: context.clone(),
            mutations: shard.0,
            primary_lock: primary_lock.clone(),
            start_version: *start_version,
            lock_ttl: *lock_ttl,
            for_update_ts: *for_update_ts,
            is_first_lock: *is_first_lock,
            wait_timeout: *wait_timeout,
            force: *force,
            return_values: *return_values,
            min_commit_ts: *min_commit_ts,
            check_existence: *check_existence,
            lock_only_if_exists: *lock_only_if_exists,
            wake_up_mode: shard.1,
        }
    }

    // client-go `doActionOnGroupMutations`: a pessimistic lock sets
    // `Stats.RegionNum` to the number of region groups. The first grouping
    // is the committer's own (`pessimistic_lock_impl_with_retry_owner`).
    fn observe_grouping(&self, region_groups: usize, _batches: usize, regroup: bool) {
        if !regroup {
            return;
        }
        crate::stats::observe_two_pc_regions("2pc_pessimistic_lock", self.context.as_ref(), region_groups);
        if let Some(details) =
            crate::util::lock_keys_details_from_context(&crate::trace::current_trace_context())
        {
            details.lock().unwrap().region_num = region_groups as i32;
        }
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_region_from_store(store)?;
        self.set_replica_read(store.is_replica_read());
        self.set_stale_read(store.stale_read);
        Ok(())
    }
}

impl Batchable for kvrpcpb::PessimisticLockRequest {
    type Item = kvrpcpb::Mutation;

    fn item_size(item: &Self::Item) -> u64 {
        item.key.len() as u64
    }
}

#[derive(Clone, Copy)]
pub(crate) struct CollectPessimisticLock;

pub(crate) struct PessimisticLockOutput {
    pub(crate) pairs: Vec<KvPair>,
    pub(crate) returned_values: Vec<(Key, crate::ReturnedValue)>,
    pub(crate) max_locked_with_conflict_ts: u64,
}

pub(super) fn collect_pessimistic_lock(
    input: Vec<
        Result<ResponseWithShard<kvrpcpb::PessimisticLockResponse, (Vec<kvrpcpb::Mutation>, i32)>>,
    >,
) -> Result<PessimisticLockOutput> {
    if input.iter().any(Result::is_err) {
        // The fan-out puts the first shard that failed first.
        let (success, mut errors): (Vec<_>, Vec<_>) = input.into_iter().partition(Result::is_ok);
        let first_err = errors.swap_remove(0);
        let success_keys = success
            .into_iter()
            .map(Result::unwrap)
            .flat_map(|ResponseWithShard(_resp, (mutations, _wake_up_mode))| {
                mutations.into_iter().map(|mutation| mutation.key)
            })
            .collect();
        return Err(PessimisticLockError {
            inner: Box::new(first_err.unwrap_err()),
            success_keys,
        });
    }

    let mut pairs = Vec::new();
    let mut returned_values = Vec::new();
    let mut max_locked_with_conflict_ts = 0;
    for ResponseWithShard(response, (mutations, wake_up_mode)) in
        input.into_iter().map(Result::unwrap)
    {
        let wake_up_mode = kvrpcpb::PessimisticLockWakeUpMode::try_from(wake_up_mode)
            .unwrap_or(kvrpcpb::PessimisticLockWakeUpMode::WakeUpModeNormal);
        if wake_up_mode == kvrpcpb::PessimisticLockWakeUpMode::WakeUpModeNormal
            && !response.results.is_empty()
        {
            return Err(Error::StringError(
                "Pessimistic lock response corrupted".to_owned(),
            ));
        }
        if wake_up_mode == kvrpcpb::PessimisticLockWakeUpMode::WakeUpModeForceLock
            && (mutations.len() != 1 || response.results.len() != 1)
        {
            return Err(Error::StringError(
                "Pessimistic lock response corrupted".to_owned(),
            ));
        }
        if !response.results.is_empty() {
            assert_eq!(response.results.len(), mutations.len());
            for (mutation, result) in mutations.into_iter().zip(response.results) {
                if result.r#type == kvrpcpb::PessimisticLockKeyResultType::LockResultFailed as i32 {
                    return Err(Error::PessimisticLockRetry);
                }
                max_locked_with_conflict_ts =
                    max_locked_with_conflict_ts.max(result.locked_with_conflict_ts);
                returned_values.push((
                    Key::from(mutation.key.clone()),
                    crate::ReturnedValue {
                        value: result.value.clone(),
                        exists: result.existence,
                        locked_with_conflict_ts: result.locked_with_conflict_ts,
                        already_locked: false,
                    },
                ));
                if result.existence {
                    pairs.push(KvPair::new(Key::from(mutation.key), result.value));
                }
            }
            continue;
        }

        if response.values.is_empty() && response.not_founds.is_empty() {
            continue;
        }

        assert!(response.values.is_empty() || response.values.len() == mutations.len());
        if !response.not_founds.is_empty() {
            assert_eq!(response.not_founds.len(), mutations.len());
        }
        for (index, mutation) in mutations.into_iter().enumerate() {
            let value = response.values.get(index).cloned().unwrap_or_default();
            let not_found = response
                .not_founds
                .get(index)
                .copied()
                .unwrap_or_else(|| value.is_empty());
            returned_values.push((
                Key::from(mutation.key.clone()),
                crate::ReturnedValue {
                    value: value.clone(),
                    exists: !not_found,
                    locked_with_conflict_ts: 0,
                    already_locked: false,
                },
            ));
            if !not_found {
                pairs.push(KvPair::new(Key::from(mutation.key), value));
            }
        }
    }
    Ok(PessimisticLockOutput {
        pairs,
        returned_values,
        max_locked_with_conflict_ts,
    })
}

// PessimisticLockResponse preserves request order in both the legacy
// values/not_founds representation and ForceLock's per-key results.
impl Merge<ResponseWithShard<kvrpcpb::PessimisticLockResponse, (Vec<kvrpcpb::Mutation>, i32)>>
    for CollectWithShard
{
    type Out = Vec<KvPair>;

    fn merge(
        &self,
        input: Vec<
            Result<
                ResponseWithShard<kvrpcpb::PessimisticLockResponse, (Vec<kvrpcpb::Mutation>, i32)>,
            >,
        >,
    ) -> Result<Self::Out> {
        collect_pessimistic_lock(input).map(|output| output.pairs)
    }
}

impl Merge<ResponseWithShard<kvrpcpb::PessimisticLockResponse, (Vec<kvrpcpb::Mutation>, i32)>>
    for CollectPessimisticLock
{
    type Out = PessimisticLockOutput;

    fn merge(
        &self,
        input: Vec<
            Result<
                ResponseWithShard<kvrpcpb::PessimisticLockResponse, (Vec<kvrpcpb::Mutation>, i32)>,
            >,
        >,
    ) -> Result<Self::Out> {
        collect_pessimistic_lock(input)
    }
}

pub fn new_scan_lock_request(
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    safepoint: u64,
    limit: u32,
) -> kvrpcpb::ScanLockRequest {
    let mut req = kvrpcpb::ScanLockRequest::default();
    req.start_key = start_key;
    req.end_key = end_key;
    req.max_version = safepoint;
    req.limit = limit;
    req
}

impl_txn_v2_response!(
    kvrpcpb::ScanLockRequest,
    kvrpcpb::ScanLockResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::ScanLockResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        if let Some(error) = &mut response.error {
            codec.decode_key_error(error)?;
        }
        for lock in &mut response.locks {
            codec.decode_lock_info(lock)?;
        }
        Ok(())
    }
);

impl Shardable for kvrpcpb::ScanLockRequest {
    type Shard = (Vec<u8>, Vec<u8>);

    fn shards<'a>(
        &self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        region_stream_for_range(
            (self.start_key.clone(), self.end_key.clone()),
            pd_client.as_ref(),
        )
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        self.start_key = shard.0;
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_region_from_store(store)?;
        self.set_replica_read(store.is_replica_read());
        self.set_stale_read(store.stale_read);
        Ok(())
    }
}

impl Merge<kvrpcpb::ScanLockResponse> for Collect {
    type Out = Vec<kvrpcpb::LockInfo>;

    fn merge(&self, input: Vec<Result<kvrpcpb::ScanLockResponse>>) -> Result<Self::Out> {
        input
            .into_iter()
            .flat_map_ok(|mut resp| resp.take_locks().into_iter())
            .collect()
    }
}

pub fn new_heart_beat_request(
    start_ts: u64,
    primary_lock: Vec<u8>,
    ttl: u64,
) -> kvrpcpb::TxnHeartBeatRequest {
    let mut req = kvrpcpb::TxnHeartBeatRequest::default();
    req.start_version = start_ts;
    req.primary_lock = primary_lock;
    req.advise_lock_ttl = ttl;
    req
}

impl_txn_v2_response!(
    kvrpcpb::TxnHeartBeatRequest,
    kvrpcpb::TxnHeartBeatResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::TxnHeartBeatResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        if let Some(error) = &mut response.error {
            codec.decode_key_error(error)?;
        }
        Ok(())
    }
);

impl Shardable for kvrpcpb::TxnHeartBeatRequest {
    type Shard = Vec<Vec<u8>>;

    fn shards<'a>(
        &self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        region_stream_for_keys(std::iter::once(self.key().clone()), pd_client.as_ref())
    }

    fn apply_shard(&mut self, mut shard: Self::Shard) {
        assert!(shard.len() == 1);
        self.primary_lock = shard.pop().unwrap();
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_region_from_store(store)?;
        self.set_replica_read(store.is_replica_read());
        self.set_stale_read(store.stale_read);
        Ok(())
    }
}

collect_single!(TxnHeartBeatResponse);

impl SingleKey for kvrpcpb::TxnHeartBeatRequest {
    fn key(&self) -> &Vec<u8> {
        &self.primary_lock
    }
}

impl Process<kvrpcpb::TxnHeartBeatResponse> for DefaultProcessor {
    type Out = u64;

    fn process(&self, input: Result<kvrpcpb::TxnHeartBeatResponse>) -> Result<Self::Out> {
        Ok(input?.lock_ttl)
    }
}

#[allow(clippy::too_many_arguments)]
pub fn new_check_txn_status_request(
    primary_key: Vec<u8>,
    lock_ts: u64,
    caller_start_ts: u64,
    current_ts: u64,
    rollback_if_not_exist: bool,
    force_sync_commit: bool,
    resolving_pessimistic_lock: bool,
    is_txn_file: bool,
) -> kvrpcpb::CheckTxnStatusRequest {
    let mut req = kvrpcpb::CheckTxnStatusRequest::default();
    req.primary_key = primary_key;
    req.lock_ts = lock_ts;
    req.caller_start_ts = caller_start_ts;
    req.current_ts = current_ts;
    req.rollback_if_not_exist = rollback_if_not_exist;
    req.force_sync_commit = force_sync_commit;
    req.resolving_pessimistic_lock = resolving_pessimistic_lock;
    req.verify_is_primary = true;
    req.is_txn_file = is_txn_file;
    req
}

impl_txn_v2_response!(
    kvrpcpb::CheckTxnStatusRequest,
    kvrpcpb::CheckTxnStatusResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::CheckTxnStatusResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        if let Some(error) = &mut response.error {
            codec.decode_key_error(error)?;
        }
        if let Some(lock) = &mut response.lock_info {
            codec.decode_lock_info(lock)?;
        }
        Ok(())
    }
);

impl Shardable for kvrpcpb::CheckTxnStatusRequest {
    type Shard = Vec<Vec<u8>>;

    fn shards<'a>(
        &self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        region_stream_for_keys(std::iter::once(self.key().clone()), pd_client.as_ref())
    }

    fn apply_shard(&mut self, mut shard: Self::Shard) {
        assert!(shard.len() == 1);
        self.primary_key = shard.pop().unwrap();
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_region_from_store(store)?;
        self.set_replica_read(store.is_replica_read());
        self.set_stale_read(store.stale_read);
        Ok(())
    }
}

impl SingleKey for kvrpcpb::CheckTxnStatusRequest {
    fn key(&self) -> &Vec<u8> {
        &self.primary_key
    }
}

collect_single!(kvrpcpb::CheckTxnStatusResponse);

impl Process<kvrpcpb::CheckTxnStatusResponse> for DefaultProcessor {
    type Out = crate::txnkv::txnlock::lock_resolver::TxnStatus;

    fn process(&self, input: Result<kvrpcpb::CheckTxnStatusResponse>) -> Result<Self::Out> {
        Ok(input?.into())
    }
}


pub fn new_check_secondary_locks_request(
    keys: Vec<Vec<u8>>,
    start_version: u64,
) -> kvrpcpb::CheckSecondaryLocksRequest {
    let mut req = kvrpcpb::CheckSecondaryLocksRequest::default();
    req.keys = keys;
    req.start_version = start_version;
    req
}

impl_txn_v2_response!(
    kvrpcpb::CheckSecondaryLocksRequest,
    kvrpcpb::CheckSecondaryLocksResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::CheckSecondaryLocksResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        if let Some(error) = &mut response.error {
            codec.decode_key_error(error)?;
        }
        for lock in &mut response.locks {
            codec.decode_lock_info(lock)?;
        }
        Ok(())
    }
);

shardable_keys!(kvrpcpb::CheckSecondaryLocksRequest);

pair_locks!(kvrpcpb::BatchGetResponse);
pair_locks!(kvrpcpb::ScanResponse);
error_locks!(kvrpcpb::GetResponse);
error_locks!(kvrpcpb::ResolveLockResponse);
error_locks!(kvrpcpb::CommitResponse);
error_locks!(kvrpcpb::BatchRollbackResponse);
error_locks!(kvrpcpb::TxnHeartBeatResponse);
error_locks!(kvrpcpb::CheckTxnStatusResponse);
error_locks!(kvrpcpb::CheckSecondaryLocksResponse);

impl HasLocks for kvrpcpb::ScanLockResponse {
    fn take_locks(&mut self) -> Vec<LockInfo> {
        std::mem::take(&mut self.locks)
            .into_iter()
            .flat_map(|lock| {
                if lock.shared_lock_infos.is_empty() {
                    vec![lock]
                } else {
                    lock.shared_lock_infos
                }
            })
            .collect()
    }
}

impl HasLocks for kvrpcpb::PessimisticRollbackResponse {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        self.errors
            .iter_mut()
            .filter_map(|error| error.locked.take())
            .flat_map(|lock| {
                if lock.shared_lock_infos.is_empty() {
                    vec![lock]
                } else {
                    lock.shared_lock_infos
                }
            })
            .collect()
    }
}

impl HasLocks for kvrpcpb::PessimisticLockResponse {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        self.errors
            .iter_mut()
            .filter_map(|error| error.locked.take())
            .flat_map(|lock| {
                if lock.shared_lock_infos.is_empty() {
                    vec![lock]
                } else {
                    lock.shared_lock_infos
                }
            })
            .collect()
    }
}

impl HasLocks for kvrpcpb::PrewriteResponse {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        self.errors
            .iter_mut()
            .filter_map(|error| error.locked.take())
            .flat_map(|lock| {
                if lock.shared_lock_infos.is_empty() {
                    vec![lock]
                } else {
                    lock.shared_lock_infos
                }
            })
            .collect()
    }
}

impl_txn_v2_response!(
    kvrpcpb::GcRequest,
    kvrpcpb::GcResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::GcResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        if let Some(error) = &mut response.error {
            codec.decode_key_error(error)?;
        }
        Ok(())
    }
);

impl StoreRequest for kvrpcpb::GcRequest {
    fn apply_store(&mut self, _store: &Store) {}
}

// The GC worker's `doGCForRegion` sends `CmdGC` with `SendReq` to one region.
region_pinned!(kvrpcpb::GcRequest);

error_locks!(kvrpcpb::GcResponse);

impl Merge<kvrpcpb::GcResponse> for Collect {
    type Out = ();

    fn merge(&self, input: Vec<Result<kvrpcpb::GcResponse>>) -> Result<Self::Out> {
        let _: Vec<kvrpcpb::GcResponse> = input.into_iter().collect::<Result<Vec<_>>>()?;
        Ok(())
    }
}

pub fn new_delete_range_request(
    start_key: Vec<u8>,
    end_key: Vec<u8>,
) -> kvrpcpb::DeleteRangeRequest {
    kvrpcpb::DeleteRangeRequest {
        start_key,
        end_key,
        ..Default::default()
    }
}

impl_txn_v2_response!(
    kvrpcpb::DeleteRangeRequest,
    kvrpcpb::DeleteRangeResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::DeleteRangeResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        Ok(())
    }
);

range_request!(kvrpcpb::DeleteRangeRequest);
shardable_range!(kvrpcpb::DeleteRangeRequest);

impl HasLocks for kvrpcpb::DeleteRangeResponse {}

impl Merge<kvrpcpb::DeleteRangeResponse> for Collect {
    type Out = usize;

    fn merge(&self, input: Vec<Result<kvrpcpb::DeleteRangeResponse>>) -> Result<Self::Out> {
        let responses = input.into_iter().collect::<Result<Vec<_>>>()?;
        for response in &responses {
            if !response.error.is_empty() {
                return Err(crate::Error::StringError(format!(
                    "unexpected delete range err: {}",
                    response.error
                )));
            }
        }
        Ok(responses.len())
    }
}

pub fn new_prepare_flashback_to_version_request(
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    start_ts: u64,
    version: u64,
) -> kvrpcpb::PrepareFlashbackToVersionRequest {
    kvrpcpb::PrepareFlashbackToVersionRequest {
        start_key,
        end_key,
        start_ts,
        version,
        ..Default::default()
    }
}

impl_txn_v2_only_response!(
    kvrpcpb::PrepareFlashbackToVersionRequest,
    kvrpcpb::PrepareFlashbackToVersionResponse,
    |codec: &crate::request::ApiV2Codec,
     response: &mut kvrpcpb::PrepareFlashbackToVersionResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        Ok(())
    }
);

// client-go sends this to one located region (TiDB's `ddl` walks the
// range region by region), so it is pinned, not sharded.
region_pinned!(kvrpcpb::PrepareFlashbackToVersionRequest);
impl HasLocks for kvrpcpb::PrepareFlashbackToVersionResponse {}

pub fn new_flashback_to_version_request(
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    version: u64,
    start_ts: u64,
    commit_ts: u64,
) -> kvrpcpb::FlashbackToVersionRequest {
    kvrpcpb::FlashbackToVersionRequest {
        start_key,
        end_key,
        version,
        start_ts,
        commit_ts,
        ..Default::default()
    }
}

impl_txn_v2_only_response!(
    kvrpcpb::FlashbackToVersionRequest,
    kvrpcpb::FlashbackToVersionResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::FlashbackToVersionResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        Ok(())
    }
);

// client-go sends this to one located region (TiDB's `ddl` walks the
// range region by region), so it is pinned, not sharded.
region_pinned!(kvrpcpb::FlashbackToVersionRequest);
impl HasLocks for kvrpcpb::FlashbackToVersionResponse {}

pub fn new_flush_request(
    mutations: Vec<kvrpcpb::Mutation>,
    primary_key: Vec<u8>,
    start_ts: u64,
    min_commit_ts: u64,
    generation: u64,
    lock_ttl: u64,
) -> kvrpcpb::FlushRequest {
    kvrpcpb::FlushRequest {
        mutations,
        primary_key,
        start_ts,
        min_commit_ts,
        generation,
        lock_ttl,
        ..Default::default()
    }
}

impl_txn_v2_only_response!(
    kvrpcpb::FlushRequest,
    kvrpcpb::FlushResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::FlushResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        codec.decode_key_errors(&mut response.errors)
    }
);

impl Shardable for kvrpcpb::FlushRequest {
    type Shard = Vec<kvrpcpb::Mutation>;

    fn shards<'a>(
        &self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        flush_shards(self.mutations.clone(), pd_client)
    }

    fn take_shards<'a>(
        &mut self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        flush_shards(std::mem::take(&mut self.mutations), pd_client)
    }

    // client-go's 2PC batch executor keeps each batch's Backoffer apart.
    fn absorbs_forked_backoff(&self) -> bool {
        false
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        self.mutations = shard;
    }

    /// The shard's copy, without cloning the generation `apply_shard`
    /// replaces: client-go `buildPipelinedFlushRequest` holds its own batch
    /// only.
    fn clone_then_apply_shard(&self, shard: Self::Shard) -> Self
    where
        Self: Sized + Clone,
    {
        let kvrpcpb::FlushRequest {
            context,
            mutations: _,
            primary_key,
            start_ts,
            min_commit_ts,
            generation,
            lock_ttl,
            assertion_level,
        } = self;
        kvrpcpb::FlushRequest {
            context: context.clone(),
            mutations: shard,
            primary_key: primary_key.clone(),
            start_ts: *start_ts,
            min_commit_ts: *min_commit_ts,
            generation: *generation,
            lock_ttl: *lock_ttl,
            assertion_level: *assertion_level,
        }
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_region_from_store(store)?;
        self.set_replica_read(store.is_replica_read());
        self.set_stale_read(store.stale_read);
        Ok(())
    }
}

/// A generation's mutations by region, in batches.
fn flush_shards<'a>(
    mut mutations: Vec<kvrpcpb::Mutation>,
    pd_client: &'a Arc<impl PdClient>,
) -> BoxStream<'a, Result<(Vec<kvrpcpb::Mutation>, RegionWithLeader)>> {
    mutations.sort_by(|a, b| a.key.cmp(&b.key));
    // Go `batched.appendBatchMutationsBySize`.
    let batch_size = if crate::util::eval_failpoint("twoPCRequestBatchSizeLimit", crate::util::FailpointValue).ok().flatten().is_some() { 1 }
        else { TXN_COMMIT_BATCH_SIZE.load(Ordering::Relaxed) };
    region_stream_for_keys(mutations.into_iter(), pd_client.as_ref())
        .flat_map(move |result| match result {
            Ok((mutations, region)) => {
                stream::iter(kvrpcpb::FlushRequest::batches(mutations, batch_size))
                    .map(move |batch| Ok((batch, region.clone())))
                    .boxed()
            }
            Err(error) => stream::iter([Err(error)]).boxed(),
        })
        .boxed()
}

impl Batchable for kvrpcpb::FlushRequest {
    type Item = kvrpcpb::Mutation;

    fn item_size(item: &Self::Item) -> u64 {
        (item.key.len() + item.value.len()) as u64
    }
}

impl HasLocks for kvrpcpb::FlushResponse {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        self.errors
            .iter_mut()
            .filter_map(|error| error.locked.take())
            .collect()
    }
}

pub fn new_buffer_batch_get_request(
    keys: Vec<Vec<u8>>,
    version: u64,
) -> kvrpcpb::BufferBatchGetRequest {
    kvrpcpb::BufferBatchGetRequest {
        keys,
        version,
        ..Default::default()
    }
}

impl_txn_v2_only_response!(
    kvrpcpb::BufferBatchGetRequest,
    kvrpcpb::BufferBatchGetResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::BufferBatchGetResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        codec.decode_pairs(&mut response.pairs)?;
        if let Some(error) = &mut response.error {
            codec.decode_key_error(error)?;
        }
        Ok(())
    }
);

impl Shardable for kvrpcpb::BufferBatchGetRequest {
    type Shard = Vec<Vec<u8>>;

    fn shards<'a>(
        &self,
        pd_client: &'a Arc<impl PdClient>,
    ) -> BoxStream<'a, Result<(Self::Shard, RegionWithLeader)>> {
        let mut keys = self.keys.clone();
        keys.sort();
        region_stream_for_keys(keys.into_iter(), pd_client.as_ref())
            .flat_map(|result| match result {
                Ok((keys, region)) => {
                    stream::iter(split_region_batch_get_keys(keys, region)).boxed()
                }
                Err(error) => stream::iter([Err(error)]).boxed(),
            })
            .boxed()
    }

    fn apply_shard(&mut self, shard: Self::Shard) {
        self.keys = shard;
    }

    fn apply_store(&mut self, store: &RegionStore) -> Result<()> {
        self.set_region_from_store(store)?;
        self.set_replica_read(store.is_replica_read());
        self.set_stale_read(store.stale_read);
        self.set_busy_threshold_ms(store.busy_threshold_ms);
        Ok(())
    }
}
pair_locks!(kvrpcpb::BufferBatchGetResponse);

impl Merge<kvrpcpb::BufferBatchGetResponse> for Collect {
    type Out = Vec<KvPair>;

    fn merge(&self, input: Vec<Result<kvrpcpb::BufferBatchGetResponse>>) -> Result<Self::Out> {
        input
            .into_iter()
            .flat_map_ok(|response| response.pairs.into_iter().map(Into::into))
            .collect()
    }
}

pub fn new_physical_scan_lock_request(
    max_ts: u64,
    start_key: Vec<u8>,
    limit: u32,
) -> kvrpcpb::PhysicalScanLockRequest {
    kvrpcpb::PhysicalScanLockRequest {
        max_ts,
        start_key,
        limit,
        ..Default::default()
    }
}

impl KvRequest for kvrpcpb::PhysicalScanLockRequest {
    type Response = kvrpcpb::PhysicalScanLockResponse;

    fn key_mode(&self) -> Option<crate::request::KeyMode> {
        Some(crate::request::KeyMode::Txn)
    }

    fn decode_response(
        &self,
        response: &mut Self::Response,
        codec: Option<&crate::request::ApiV2Codec>,
    ) -> Result<()> {
        let Some(codec) = codec else {
            return Ok(());
        };
        for lock in &mut response.locks {
            codec.decode_lock_info(lock)?;
        }
        Ok(())
    }
}

impl HasLocks for kvrpcpb::PhysicalScanLockResponse {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        std::mem::take(&mut self.locks)
    }
}

pub fn new_mvcc_get_by_key_request(key: Vec<u8>) -> kvrpcpb::MvccGetByKeyRequest {
    kvrpcpb::MvccGetByKeyRequest {
        key,
        ..Default::default()
    }
}

impl_txn_v2_only_response!(
    kvrpcpb::MvccGetByKeyRequest,
    kvrpcpb::MvccGetByKeyResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::MvccGetByKeyResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        if let Some(info) = &mut response.info {
            codec.decode_mvcc_info(info)?;
        }
        Ok(())
    }
);

// client-go sends `CmdMvccGetByKey` only through `KVStore.SendReq` to the
// region its caller located (TiDB `helper.GetMvccByEncodedKeyWithTS`).
region_pinned!(kvrpcpb::MvccGetByKeyRequest);
impl HasLocks for kvrpcpb::MvccGetByKeyResponse {}

pub fn new_mvcc_get_by_start_ts_request(start_ts: u64) -> kvrpcpb::MvccGetByStartTsRequest {
    kvrpcpb::MvccGetByStartTsRequest {
        start_ts,
        ..Default::default()
    }
}

impl_txn_v2_only_response!(
    kvrpcpb::MvccGetByStartTsRequest,
    kvrpcpb::MvccGetByStartTsResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::MvccGetByStartTsResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        if !response.key.is_empty() {
            response.key = codec.decode_key(&response.key)?;
        }
        if let Some(info) = &mut response.info {
            codec.decode_mvcc_info(info)?;
        }
        Ok(())
    }
);

// client-go sends `CmdMvccGetByStartTs` only through `KVStore.SendReq` to
// the region its caller located (TiDB `helper.GetMvccByStartTs`).
region_pinned!(kvrpcpb::MvccGetByStartTsRequest);
impl HasLocks for kvrpcpb::MvccGetByStartTsResponse {}

pub fn new_check_lock_observer_request(max_ts: u64) -> kvrpcpb::CheckLockObserverRequest {
    kvrpcpb::CheckLockObserverRequest {
        max_ts,
        ..Default::default()
    }
}

impl KvRequest for kvrpcpb::CheckLockObserverRequest {
    type Response = kvrpcpb::CheckLockObserverResponse;

    fn key_mode(&self) -> Option<crate::request::KeyMode> {
        Some(crate::request::KeyMode::Txn)
    }

    fn decode_response(
        &self,
        response: &mut Self::Response,
        codec: Option<&crate::request::ApiV2Codec>,
    ) -> Result<()> {
        let Some(codec) = codec else {
            return Ok(());
        };
        for lock in &mut response.locks {
            codec.decode_lock_info(lock)?;
        }
        Ok(())
    }
}

impl HasLocks for kvrpcpb::CheckLockObserverResponse {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        std::mem::take(&mut self.locks)
    }
}

pub fn new_get_lock_wait_info_request() -> kvrpcpb::GetLockWaitInfoRequest {
    kvrpcpb::GetLockWaitInfoRequest::default()
}

impl_txn_v2_only_response!(
    kvrpcpb::GetLockWaitInfoRequest,
    kvrpcpb::GetLockWaitInfoResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::GetLockWaitInfoResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        for entry in &mut response.entries {
            entry.key = codec.decode_key(&entry.key)?;
        }
        Ok(())
    }
);

impl HasLocks for kvrpcpb::GetLockWaitInfoResponse {}

pub fn new_split_region_request(
    split_keys: Vec<Vec<u8>>,
    is_raw_kv: bool,
) -> kvrpcpb::SplitRegionRequest {
    kvrpcpb::SplitRegionRequest {
        split_keys,
        is_raw_kv,
        ..Default::default()
    }
}

region_pinned!(kvrpcpb::SplitRegionRequest);

impl_txn_v2_only_response!(
    kvrpcpb::SplitRegionRequest,
    kvrpcpb::SplitRegionResponse,
    |codec: &crate::request::ApiV2Codec, response: &mut kvrpcpb::SplitRegionResponse| {
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        codec.decode_regions(&mut response.regions)?;
        codec.decode_key_errors(&mut response.errors)
    }
);

impl HasLocks for kvrpcpb::SplitRegionResponse {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        self.errors
            .iter_mut()
            .filter_map(|error| error.locked.take())
            .collect()
    }
}

pub fn new_store_safe_ts_request(
    key_range: Option<kvrpcpb::KeyRange>,
) -> kvrpcpb::StoreSafeTsRequest {
    kvrpcpb::StoreSafeTsRequest { key_range }
}

impl KvRequest for kvrpcpb::StoreSafeTsRequest {
    type Response = kvrpcpb::StoreSafeTsResponse;
}

impl HasLocks for kvrpcpb::StoreSafeTsResponse {}

impl KvRequest for crate::proto::coprocessor::Request {
    type Response = crate::proto::coprocessor::Response;

    fn is_batched_coprocessor_read(&self) -> bool {
        !self.tasks.is_empty()
    }

    fn key_mode(&self) -> Option<crate::request::KeyMode> {
        Some(crate::request::KeyMode::Txn)
    }

    fn decode_response(
        &self,
        response: &mut Self::Response,
        codec: Option<&crate::request::ApiV2Codec>,
    ) -> Result<()> {
        let Some(codec) = codec else {
            return Ok(());
        };
        if let Some(region_error) = &mut response.region_error {
            codec.decode_region_error(region_error)?;
        }
        if let Some(lock) = &mut response.locked {
            codec.decode_lock_info(lock)?;
        }
        for batch_response in &mut response.batch_responses {
            if let Some(region_error) = &mut batch_response.region_error {
                codec.decode_region_error(region_error)?;
            }
            if let Some(lock) = &mut batch_response.locked {
                codec.decode_lock_info(lock)?;
            }
        }
        if let Some(range) = &mut response.range {
            codec.decode_cop_range(range)?;
        }
        Ok(())
    }

    // client-go `codecV1.DecodeResponse` runs `decodeRegionError` on every
    // response that has `GetRegionError`, and that decode rewrites the error
    // in place, so a Cop response's region error is decoded although `CmdCop`
    // has no case in its switch. Undecoded, an `EpochNotMatch` installs
    // memcomparable-encoded region bounds in the cache, and raw keys past the
    // region's real end (every reserved system-table id) then route to it.
    fn decode_v1_response(
        &self,
        response: &mut Self::Response,
        codec: Option<&crate::request::ApiV1Codec>,
    ) -> Result<()> {
        if let (Some(codec), Some(region_error)) = (codec, &mut response.region_error) {
            codec.decode_region_error(region_error)?;
        }
        Ok(())
    }
}

// client-go's coprocessor builds its own region tasks and sends each with
// `SendReq` to the task's region.
region_pinned!(crate::proto::coprocessor::Request);

impl HasLocks for crate::proto::coprocessor::Response {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        self.locked.take().into_iter().collect()
    }
}

pub fn new_unsafe_destroy_range_request(
    start_key: Vec<u8>,
    end_key: Vec<u8>,
) -> kvrpcpb::UnsafeDestroyRangeRequest {
    let mut req = kvrpcpb::UnsafeDestroyRangeRequest::default();
    req.start_key = start_key;
    req.end_key = end_key;
    req
}

impl KvRequest for kvrpcpb::UnsafeDestroyRangeRequest {
    type Response = kvrpcpb::UnsafeDestroyRangeResponse;

    fn key_mode(&self) -> Option<crate::request::KeyMode> {
        Some(crate::request::KeyMode::Txn)
    }

    fn decode_response(
        &self,
        response: &mut Self::Response,
        codec: Option<&crate::request::ApiV2Codec>,
    ) -> Result<()> {
        if let (Some(codec), Some(region_error)) = (codec, &mut response.region_error) {
            codec.decode_region_error(region_error)?;
        }
        Ok(())
    }

    fn decode_v1_response(
        &self,
        response: &mut Self::Response,
        codec: Option<&crate::request::ApiV1Codec>,
    ) -> Result<()> {
        if let (Some(codec), Some(region_error)) = (codec, &mut response.region_error) {
            codec.decode_region_error(region_error)?;
        }
        Ok(())
    }
}

impl StoreRequest for kvrpcpb::UnsafeDestroyRangeRequest {
    fn apply_store(&mut self, _store: &Store) {}
}

impl HasLocks for kvrpcpb::UnsafeDestroyRangeResponse {}

impl Merge<kvrpcpb::UnsafeDestroyRangeResponse> for Collect {
    type Out = ();

    fn merge(&self, input: Vec<Result<kvrpcpb::UnsafeDestroyRangeResponse>>) -> Result<Self::Out> {
        let errors: Vec<_> = input
            .into_iter()
            .filter_map(|result| result.err().map(|error| error.to_string()))
            .collect();
        if errors.is_empty() {
            Ok(())
        } else {
            Err(crate::Error::StringError(format!(
                "[unsafe destroy range] destroy range finished with errors: [{}]",
                errors.join(" ")
            )))
        }
    }
}

impl KvRequest for kvrpcpb::BroadcastTxnStatusRequest {
    type Response = kvrpcpb::BroadcastTxnStatusResponse;
}

impl StoreRequest for kvrpcpb::BroadcastTxnStatusRequest {
    fn apply_store(&mut self, _store: &Store) {}
}

impl crate::store::HasKeyErrors for kvrpcpb::BroadcastTxnStatusResponse {
    fn key_errors(&mut self) -> Option<Vec<Error>> {
        None
    }
}

impl crate::store::HasRegionError for kvrpcpb::BroadcastTxnStatusResponse {
    fn region_error(&mut self) -> Option<crate::proto::errorpb::Error> {
        None
    }

    fn set_region_error(&mut self, _: crate::proto::errorpb::Error) {
        unreachable!("a store request has no region error")
    }

    fn has_region_error(&self) -> bool {
        false
    }
}

impl HasLocks for kvrpcpb::BroadcastTxnStatusResponse {}

impl Merge<kvrpcpb::BroadcastTxnStatusResponse> for Collect {
    type Out = ();

    fn merge(&self, input: Vec<Result<kvrpcpb::BroadcastTxnStatusResponse>>) -> Result<Self::Out> {
        let _: Vec<kvrpcpb::BroadcastTxnStatusResponse> =
            input.into_iter().collect::<Result<Vec<_>>>()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{new_prewrite_request, CollectPessimisticLock};

    /// client-go `GroupSortedMutationsByRegion` fails the whole action when
    /// a key's region cannot be located; the shards must carry that error,
    /// not drop the keys of the group (and every group after it).
    #[tokio::test]
    async fn a_region_lookup_failure_fails_the_shards_instead_of_dropping_keys() {
        let pd_client = Arc::new(crate::mock::MockPdClient::with_regions(vec![
            crate::mock::MockPdClient::region1(),
        ]));
        // [5] is in region 1; [20] is in no region.
        let keys = vec![vec![5u8], vec![20u8]];
        let mutations = || {
            keys.iter()
                .map(|key| kvrpcpb::Mutation { key: key.clone(), ..Default::default() })
                .collect::<Vec<_>>()
        };
        let commit = kvrpcpb::CommitRequest { keys: keys.clone(), ..Default::default() };
        let commit_shards: Vec<_> = commit.shards(&pd_client).collect().await;
        assert!(commit_shards.iter().any(Result::is_err), "commit shards: {commit_shards:?}");
        let prewrite = kvrpcpb::PrewriteRequest { mutations: mutations(), ..Default::default() };
        let prewrite_shards: Vec<_> = prewrite.shards(&pd_client).collect().await;
        assert!(prewrite_shards.iter().any(Result::is_err), "prewrite shards: {prewrite_shards:?}");
        let lock = kvrpcpb::PessimisticLockRequest { mutations: mutations(), ..Default::default() };
        let lock_shards: Vec<_> = lock.shards(&pd_client).collect().await;
        assert!(lock_shards.iter().any(Result::is_err), "lock shards: {lock_shards:?}");
        let batch_get = kvrpcpb::BatchGetRequest { keys: keys.clone(), ..Default::default() };
        let batch_get_shards: Vec<_> = batch_get.shards(&pd_client).collect().await;
        assert!(batch_get_shards.iter().any(Result::is_err), "batch get shards: {batch_get_shards:?}");
    }

    /// The synchronous grouping the 2PC sends use carries the same error,
    /// and groups the keys it can locate as the stream does.
    #[test]
    fn the_synchronous_grouping_fails_on_a_lookup_failure_and_groups_as_the_stream() {
        let pd_client = Arc::new(crate::mock::MockPdClient::with_regions(vec![
            crate::mock::MockPdClient::region1(),
        ]));
        let mutation = |key: u8| kvrpcpb::Mutation { key: vec![key], ..Default::default() };
        let mut commit = kvrpcpb::CommitRequest { keys: vec![vec![5u8], vec![20u8]], ..Default::default() };
        let shards = commit.take_shards_blocking(&pd_client);
        assert!(shards.iter().any(Result::is_err), "commit shards: {shards:?}");
        let mut prewrite =
            kvrpcpb::PrewriteRequest { mutations: vec![mutation(7), mutation(5), mutation(20)], ..Default::default() };
        let shards = prewrite.take_shards_blocking(&pd_client);
        assert!(shards.iter().any(Result::is_err), "prewrite shards: {shards:?}");
        let mut lock = kvrpcpb::PessimisticLockRequest { mutations: vec![mutation(5), mutation(20)], ..Default::default() };
        assert!(lock.take_shards_blocking(&pd_client).iter().any(Result::is_err));
        let mut batch_get = kvrpcpb::BatchGetRequest { keys: vec![vec![5u8], vec![20u8]], ..Default::default() };
        assert!(batch_get.take_shards_blocking(&pd_client).iter().any(Result::is_err));
        // Keys all located: one sorted group for region 1, as the stream gives.
        let mut prewrite = kvrpcpb::PrewriteRequest { mutations: vec![mutation(7), mutation(5)], ..Default::default() };
        let shards = prewrite.take_shards_blocking(&pd_client);
        assert_eq!(shards.len(), 1);
        let ((mutations, _, _, size, single), region) = shards.into_iter().next().unwrap().unwrap();
        assert_eq!(mutations.iter().map(|m| m.key.clone()).collect::<Vec<_>>(), vec![vec![5u8], vec![7u8]]);
        assert_eq!((size, single, region.id()), (2, true, 1));
    }
    use crate::common::Error::PessimisticLockError;
    use crate::common::Error::ResolveLockError;
    use crate::proto::errorpb;
    use crate::proto::kvrpcpb;
    use crate::proto::kvrpcpb::prewrite_request::PessimisticAction;
    use crate::request::plan::Merge;
    use crate::request::Collect;
    use crate::request::CollectWithShard;
    use crate::request::ResponseWithShard;
    use crate::request::Shardable;
    use crate::request::{ApiV1Codec, ApiV2Codec, KeyMode, KvRequest};
    use crate::store::Request;
    use crate::transaction::HasLocks;
    use crate::KvPair;
    use futures::StreamExt;
    use std::any::Any;
    use std::sync::Arc;
    use std::sync::Mutex;

    /// client-go `buildPipelinedFlushRequest` makes each request from its
    /// batch alone: the batches take the generation's mutations, which no
    /// batch's request copies again.
    #[tokio::test]
    async fn a_flush_moves_its_mutations_into_its_batches() {
        let mutation = |key: u8| kvrpcpb::Mutation { key: vec![key], value: vec![key; 64], ..Default::default() };
        let mut request = kvrpcpb::FlushRequest {
            mutations: vec![mutation(1), mutation(20)],
            primary_key: vec![1],
            generation: 3,
            ..Default::default()
        };
        let values = request.mutations.iter().map(|mutation| mutation.value.as_ptr()).collect::<Vec<_>>();
        let pd_client = Arc::new(crate::mock::MockPdClient::default());
        let shards = request.take_shards(&pd_client).collect::<Vec<_>>().await;
        assert!(request.mutations.is_empty());
        assert_eq!(shards.len(), 2);
        for (shard, value) in shards.into_iter().zip(values) {
            let copy = request.clone_then_apply_shard(shard.unwrap().0);
            assert_eq!(copy.mutations.len(), 1);
            assert_eq!(copy.mutations[0].value.as_ptr(), value);
            assert_eq!((copy.generation, copy.primary_key), (3, vec![1]));
        }
    }

    /// A request's shard copy is exactly a full clone with the shard applied,
    /// for every request that builds it without cloning the replaced vectors.
    #[test]
    #[allow(deprecated)]
    fn a_shard_copy_equals_a_clone_with_the_shard_applied() {
        fn same<R: Shardable + Clone + PartialEq + std::fmt::Debug>(request: &R, shard: R::Shard)
        where
            R::Shard: Clone,
        {
            let mut cloned = request.clone();
            cloned.apply_shard(shard.clone());
            assert_eq!(request.clone_then_apply_shard(shard), cloned);
        }
        let mutation = |key: &[u8]| kvrpcpb::Mutation {
            key: key.to_vec(),
            value: b"v".to_vec(),
            ..Default::default()
        };
        let context = Some(kvrpcpb::Context {
            region_id: 7,
            ..Default::default()
        });
        let flush = kvrpcpb::FlushRequest {
            context: context.clone(),
            mutations: vec![mutation(b"a"), mutation(b"b")],
            primary_key: b"a".to_vec(),
            start_ts: 1,
            min_commit_ts: 2,
            generation: 3,
            lock_ttl: 4,
            assertion_level: 1,
        };
        same(&flush, vec![mutation(b"b")]);
        let prewrite = kvrpcpb::PrewriteRequest {
            context: context.clone(),
            mutations: vec![mutation(b"a"), mutation(b"b"), mutation(b"c")],
            primary_lock: b"a".to_vec(),
            start_version: 5,
            lock_ttl: 3000,
            pessimistic_actions: vec![1, 2, 1],
            txn_size: 3,
            for_update_ts: 6,
            min_commit_ts: 7,
            use_async_commit: true,
            secondaries: vec![b"b".to_vec(), b"c".to_vec()],
            try_one_pc: true,
            max_commit_ts: 9,
            assertion_level: 1,
            txn_file_chunks: vec![4],
            ..Default::default()
        };
        same(&prewrite, (vec![mutation(b"a")], vec![2], vec![Some(6)], 1, false));
        same(&prewrite, (vec![mutation(b"b"), mutation(b"c")], vec![1, 1], vec![None, None], 2, false));
        let keys = vec![b"a".to_vec(), b"b".to_vec()];
        let shard = vec![b"b".to_vec()];
        same(
            &kvrpcpb::CommitRequest {
                context: context.clone(),
                start_version: 5,
                keys: keys.clone(),
                commit_version: 8,
                primary_key: b"a".to_vec(),
                use_async_commit: true,
                is_txn_file: true,
                ..Default::default()
            },
            shard.clone(),
        );
        same(
            &kvrpcpb::BatchRollbackRequest {
                context: context.clone(),
                start_version: 5,
                keys: keys.clone(),
                is_txn_file: true,
            },
            shard.clone(),
        );
        same(
            &kvrpcpb::PessimisticRollbackRequest {
                context: context.clone(),
                start_version: 5,
                for_update_ts: 6,
                keys: keys.clone(),
            },
            shard.clone(),
        );
        same(
            &kvrpcpb::BatchGetRequest {
                context: context.clone(),
                keys,
                version: 5,
                need_commit_ts: true,
            },
            shard,
        );
        same(
            &kvrpcpb::PessimisticLockRequest {
                context,
                mutations: vec![mutation(b"a"), mutation(b"b")],
                primary_lock: b"a".to_vec(),
                start_version: 5,
                lock_ttl: 3000,
                for_update_ts: 6,
                is_first_lock: true,
                wait_timeout: 10,
                force: true,
                return_values: true,
                min_commit_ts: 7,
                check_existence: true,
                lock_only_if_exists: true,
                wake_up_mode: 0,
            },
            (vec![mutation(b"b")], 1),
        );
    }

    #[test]
    fn unsafe_destroy_range_aggregates_every_store_failure() {
        let error = Collect
            .merge(vec![
                Err(crate::Error::StringError("store 1".to_owned())),
                Ok(kvrpcpb::UnsafeDestroyRangeResponse::default()),
                Err(crate::Error::StringError("store 3".to_owned())),
            ])
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "[unsafe destroy range] destroy range finished with errors: [store 1 store 3]"
        );
    }

    #[test]
    fn batch_get_shards_moves_owned_keys_without_inner_copies() {
        let region = crate::RegionWithLeader::default();
        for count in [0usize, 1, 5119, 5120, 5121] {
            let keys: Vec<Vec<u8>> = (0..count)
                .map(|i| {
                    let mut buf = vec![0x74u8; 128];
                    buf[..8].copy_from_slice(&(i as u64).to_be_bytes());
                    buf
                })
                .collect();
            let before_outer_ptr = keys.as_ptr() as usize;
            let before_ptrs: Vec<usize> = keys.iter().map(|k| k.as_ptr() as usize).collect();

            let batches = super::split_region_batch_get_keys(keys, region.clone());
            let expected_batches = if count == 0 {
                0
            } else {
                count.div_ceil(super::SNAPSHOT_BATCH_GET_SIZE)
            };
            assert_eq!(batches.len(), expected_batches, "count={count}");
            if (1..=super::SNAPSHOT_BATCH_GET_SIZE).contains(&count) {
                let first = batches[0].as_ref().unwrap();
                assert_eq!(
                    first.0.as_ptr() as usize,
                    before_outer_ptr,
                    "single-batch region group should reuse outer Vec (count={count})"
                );
            }
            let mut after_ptrs = Vec::with_capacity(count);
            for batch in batches {
                let (batch_keys, _) = batch.unwrap();
                assert!(batch_keys.len() <= super::SNAPSHOT_BATCH_GET_SIZE);
                for key in batch_keys {
                    after_ptrs.push(key.as_ptr() as usize);
                }
            }
            assert_eq!(
                after_ptrs, before_ptrs,
                "inner key Vec<u8> buffers must be moved without copying (count={count})"
            );
        }
    }

    #[tokio::test]
    async fn batch_get_shards_preserves_order_duplicates_context_and_multi_region(
    ) -> crate::Result<()> {
        let dispatched = Arc::new(Mutex::new(Vec::<(Vec<Vec<u8>>, bool)>::new()));
        let captured = Arc::clone(&dispatched);
        let client = Arc::new(crate::mock::MockPdClient::new(
            crate::mock::MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
                let request = request.downcast_ref::<kvrpcpb::BatchGetRequest>().unwrap();
                captured
                    .lock()
                    .unwrap()
                    .push((request.keys.clone(), request.need_commit_ts));
                Ok(Box::new(kvrpcpb::BatchGetResponse::default()) as Box<dyn Any>)
            }),
        ));

        let mut request = super::new_batch_get_request(
            vec![
                vec![250, 251],
                vec![5],
                vec![15],
                vec![5],
                vec![1],
                vec![250, 250],
            ],
            42,
        );
        request.need_commit_ts = true;
        let plan =
            crate::request::PlanBuilder::new(client, crate::request::Keyspace::Disable, request)
                .retry_multi_region(crate::backoff::DEFAULT_REGION_BACKOFF)
                .merge(crate::request::Collect)
                .plan();
        let _: Vec<KvPair> = crate::request::Plan::execute(&plan).await?;

        let batches = dispatched.lock().unwrap();
        assert_eq!(batches.len(), 3, "expected 3 regions dispatched");
        assert!(batches.iter().all(|(_, need)| *need));
        let mut all_keys: Vec<Vec<u8>> = batches
            .iter()
            .flat_map(|(ks, _)| {
                assert!(
                    ks.windows(2).all(|w| w[0] <= w[1]),
                    "region batch must be sorted"
                );
                ks.iter().cloned()
            })
            .collect();
        all_keys.sort();
        assert_eq!(
            all_keys,
            vec![
                vec![1],
                vec![5],
                vec![5],
                vec![15],
                vec![250, 250],
                vec![250, 251],
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn source_snapshot_batch_get_batches_each_region_at_5120_keys() -> crate::Result<()> {
        let batch_sizes = Arc::new(Mutex::new(Vec::new()));
        let captured_sizes = Arc::clone(&batch_sizes);
        let client = Arc::new(crate::mock::MockPdClient::new(
            crate::mock::MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
                let request = request.downcast_ref::<kvrpcpb::BatchGetRequest>().unwrap();
                captured_sizes.lock().unwrap().push(request.keys.len());
                Ok(Box::new(kvrpcpb::BatchGetResponse::default()) as Box<dyn Any>)
            }),
        ));

        let request = super::new_batch_get_request(vec![vec![11]; 5121], 1);
        let plan =
            crate::request::PlanBuilder::new(client, crate::request::Keyspace::Disable, request)
                .retry_multi_region(crate::backoff::DEFAULT_REGION_BACKOFF)
                .merge(crate::request::Collect)
                .plan();
        let _: Vec<KvPair> = crate::request::Plan::execute(&plan).await?;

        let mut sizes = batch_sizes.lock().unwrap().clone();
        sizes.sort_unstable();
        assert_eq!(sizes, [1, 5120]);
        Ok(())
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn source_cleanup_actions_use_shared_commit_batch_size() -> crate::Result<()> {
        struct AtomicRestore(&'static std::sync::atomic::AtomicU64, u64);
        impl Drop for AtomicRestore {
            fn drop(&mut self) {
                self.0.store(self.1, std::sync::atomic::Ordering::SeqCst);
            }
        }

        let old_batch_size =
            crate::kv::TXN_COMMIT_BATCH_SIZE.swap(1, std::sync::atomic::Ordering::SeqCst);
        let _restore = AtomicRestore(&crate::kv::TXN_COMMIT_BATCH_SIZE, old_batch_size);
        let pd_client = Arc::new(crate::mock::MockPdClient::default());
        let keys = vec![b"bb".to_vec(), b"aa".to_vec()];

        let rollback = super::new_batch_rollback_request(keys.clone(), 1);
        let rollback_shards = rollback
            .shards(&pd_client)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<crate::Result<Vec<_>>>()?;
        assert_eq!(
            rollback_shards
                .into_iter()
                .map(|(keys, _)| keys)
                .collect::<Vec<_>>(),
            vec![vec![b"aa".to_vec()], vec![b"bb".to_vec()]]
        );

        let pessimistic_rollback = super::new_pessimistic_rollback_request(keys, 1, 2);
        let pessimistic_rollback_shards = pessimistic_rollback
            .shards(&pd_client)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<crate::Result<Vec<_>>>()?;
        assert_eq!(
            pessimistic_rollback_shards
                .into_iter()
                .map(|(keys, _)| keys)
                .collect::<Vec<_>>(),
            vec![vec![b"aa".to_vec()], vec![b"bb".to_vec()]]
        );

        Ok(())
    }

    #[test]
    fn source_prewrite_txn_size_tracks_the_region_and_parallel_metadata_tracks_the_batch() {
        let mut request = new_prewrite_request(
            vec![
                kvrpcpb::Mutation {
                    key: b"a".to_vec(),
                    ..Default::default()
                },
                kvrpcpb::Mutation {
                    key: b"b".to_vec(),
                    ..Default::default()
                },
            ],
            b"a".to_vec(),
            1,
            10,
        );
        request.pessimistic_actions = vec![
            PessimisticAction::DoConstraintCheck as i32,
            PessimisticAction::DoPessimisticCheck as i32,
        ];
        request.for_update_ts_constraints =
            vec![kvrpcpb::prewrite_request::ForUpdateTsConstraint {
                index: 1,
                expected_for_update_ts: 9,
            }];
        request.secondaries = vec![b"b".to_vec()];
        assert_eq!(request.txn_size, 2);

        <kvrpcpb::PrewriteRequest as Shardable>::apply_shard(
            &mut request,
            (
                vec![kvrpcpb::Mutation {
                    key: b"b".to_vec(),
                    ..Default::default()
                }],
                vec![PessimisticAction::DoPessimisticCheck as i32],
                vec![Some(9)],
                2,
                false,
            ),
        );
        assert_eq!(request.txn_size, 2);
        assert_eq!(
            request.pessimistic_actions,
            [PessimisticAction::DoPessimisticCheck as i32]
        );
        assert_eq!(
            request.for_update_ts_constraints,
            [kvrpcpb::prewrite_request::ForUpdateTsConstraint {
                index: 0,
                expected_for_update_ts: 9,
            }]
        );
        assert!(request.secondaries.is_empty());
    }

    #[test]
    fn source_normal_pessimistic_lock_rejects_force_lock_results() {
        let result = CollectPessimisticLock.merge(vec![Ok(ResponseWithShard(
            kvrpcpb::PessimisticLockResponse {
                results: vec![kvrpcpb::PessimisticLockKeyResult::default()],
                ..Default::default()
            },
            (
                vec![kvrpcpb::Mutation {
                    key: b"key".to_vec(),
                    ..Default::default()
                }],
                kvrpcpb::PessimisticLockWakeUpMode::WakeUpModeNormal as i32,
            ),
        ))]);

        assert!(matches!(
            result,
            Err(crate::Error::StringError(message))
                if message == "Pessimistic lock response corrupted"
        ));
    }

    #[test]
    fn source_force_pessimistic_lock_requires_one_success_result() {
        let shard = || {
            (
                vec![kvrpcpb::Mutation {
                    key: b"key".to_vec(),
                    ..Default::default()
                }],
                kvrpcpb::PessimisticLockWakeUpMode::WakeUpModeForceLock as i32,
            )
        };
        let missing = CollectPessimisticLock.merge(vec![Ok(ResponseWithShard(
            kvrpcpb::PessimisticLockResponse::default(),
            shard(),
        ))]);
        assert!(matches!(
            missing,
            Err(crate::Error::StringError(message))
                if message == "Pessimistic lock response corrupted"
        ));

        let failed = CollectPessimisticLock.merge(vec![Ok(ResponseWithShard(
            kvrpcpb::PessimisticLockResponse {
                results: vec![kvrpcpb::PessimisticLockKeyResult {
                    r#type: kvrpcpb::PessimisticLockKeyResultType::LockResultFailed as i32,
                    ..Default::default()
                }],
                ..Default::default()
            },
            shard(),
        ))]);
        assert!(matches!(failed, Err(crate::Error::PessimisticLockRetry)));
    }

    #[test]
    fn source_commit_shards_mark_primary_and_secondary_roles() {
        let mut primary = super::new_commit_request(vec![b"a".to_vec(), b"b".to_vec()], 1, 2);
        primary.primary_key = b"a".to_vec();
        primary.use_async_commit = true;
        let mut secondary = primary.clone();

        <kvrpcpb::CommitRequest as Shardable>::apply_shard(&mut primary, vec![b"a".to_vec()]);
        <kvrpcpb::CommitRequest as Shardable>::apply_shard(&mut secondary, vec![b"b".to_vec()]);

        assert_eq!(primary.commit_role, kvrpcpb::CommitRole::Primary as i32);
        assert_eq!(secondary.commit_role, kvrpcpb::CommitRole::Secondary as i32);
        assert_eq!(primary.primary_key, b"a");
        assert_eq!(secondary.primary_key, b"a");
        assert!(primary.use_async_commit);
        assert!(secondary.use_async_commit);
    }

    #[test]
    fn source_delete_range_server_error_is_terminal() {
        let error = Collect
            .merge(vec![Ok(kvrpcpb::DeleteRangeResponse {
                error: "delete failed".to_owned(),
                ..Default::default()
            })])
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "unexpected delete range err: delete failed"
        );
    }

    #[test]
    fn source_delete_range_counts_successful_region_responses() {
        let completed = Collect
            .merge(vec![
                Ok(kvrpcpb::DeleteRangeResponse::default()),
                Ok(kvrpcpb::DeleteRangeResponse::default()),
            ])
            .unwrap();
        assert_eq!(completed, 2);
    }

    #[test]
    fn api_v2_decoder_runs_before_pessimistic_lock_errors_are_extracted() {
        let codec = ApiV2Codec::new(KeyMode::Txn, 7).unwrap();
        let request = kvrpcpb::PessimisticLockRequest::default();
        let mut response = kvrpcpb::PessimisticLockResponse {
            errors: vec![kvrpcpb::KeyError {
                locked: Some(kvrpcpb::LockInfo {
                    key: codec.encode_key(b"locked"),
                    primary_lock: codec.encode_key(b"primary"),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        };

        request
            .decode_response(&mut response, Some(&codec))
            .unwrap();
        let lock = response.errors[0].locked.as_ref().unwrap();
        assert_eq!(lock.key, b"locked");
        assert_eq!(lock.primary_lock, b"primary");
    }

    #[test]
    fn api_v2_decoder_decodes_transaction_batch_and_scan_pair_keys() {
        let codec = ApiV2Codec::new(KeyMode::Txn, 7).unwrap();
        let batch_get_request = kvrpcpb::BatchGetRequest::default();
        let scan_request = kvrpcpb::ScanRequest::default();
        let pair = kvrpcpb::KvPair {
            key: codec.encode_key(b"key"),
            value: b"value".to_vec(),
            ..Default::default()
        };
        let mut batch_get_response = kvrpcpb::BatchGetResponse {
            pairs: vec![pair.clone()],
            ..Default::default()
        };
        let mut scan_response = kvrpcpb::ScanResponse {
            pairs: vec![pair],
            ..Default::default()
        };

        batch_get_request
            .decode_response(&mut batch_get_response, Some(&codec))
            .unwrap();
        scan_request
            .decode_response(&mut scan_response, Some(&codec))
            .unwrap();
        assert_eq!(batch_get_response.pairs[0].key, b"key");
        assert_eq!(scan_response.pairs[0].key, b"key");
    }

    #[test]
    fn pair_response_lock_takes_precedence_over_incomplete_pairs() {
        let response_lock = kvrpcpb::LockInfo {
            key: b"response-lock".to_vec(),
            ..Default::default()
        };
        let pair_lock = kvrpcpb::LockInfo {
            key: b"pair-lock".to_vec(),
            ..Default::default()
        };
        let mut response = kvrpcpb::ScanResponse {
            error: Some(Box::new(kvrpcpb::KeyError {
                locked: Some(response_lock.clone()),
                ..Default::default()
            })),
            pairs: vec![kvrpcpb::KvPair {
                error: Some(Box::new(kvrpcpb::KeyError {
                    locked: Some(pair_lock),
                    ..Default::default()
                })),
                ..Default::default()
            }],
            ..Default::default()
        };

        assert_eq!(response.take_locks(), vec![response_lock]);
        assert!(response.pairs[0]
            .error
            .as_ref()
            .and_then(|error| error.locked.as_ref())
            .is_some());
    }

    #[test]
    fn source_test_decode_response_hot_path_commands() {
        let codec = ApiV2Codec::new(KeyMode::Txn, 7).unwrap();

        let (region_start, region_end) = codec.encode_region_range(b"range-start", b"range-end");
        let region_error = errorpb::Error {
            key_not_in_region: Some(errorpb::KeyNotInRegion {
                key: codec.encode_key(b"region-key"),
                start_key: region_start,
                end_key: region_end,
                ..Default::default()
            }),
            ..Default::default()
        };

        let flush_request = super::new_flush_request(
            vec![kvrpcpb::Mutation {
                key: codec.encode_key(b"flush-key"),
                ..Default::default()
            }],
            codec.encode_key(b"flush-primary"),
            11,
            12,
            13,
            14,
        );
        assert_eq!(
            flush_request.mutations[0].key,
            codec.encode_key(b"flush-key")
        );
        assert_eq!(
            flush_request.primary_key,
            codec.encode_key(b"flush-primary")
        );

        let mut flush_response = kvrpcpb::FlushResponse {
            region_error: Some(Box::new(region_error.clone())),
            errors: vec![kvrpcpb::KeyError {
                txn_lock_not_found: Some(kvrpcpb::TxnLockNotFound {
                    key: codec.encode_key(b"lock-key"),
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        flush_request
            .decode_response(&mut flush_response, Some(&codec))
            .unwrap();
        assert_eq!(
            flush_response.errors[0]
                .txn_lock_not_found
                .as_ref()
                .unwrap()
                .key,
            b"lock-key"
        );
        let decoded_region = flush_response
            .region_error
            .unwrap()
            .key_not_in_region
            .unwrap();
        assert_eq!(decoded_region.key, b"region-key");
        assert_eq!(decoded_region.start_key, b"range-start");
        assert_eq!(decoded_region.end_key, b"range-end");

        let buffer_batch_get_request =
            super::new_buffer_batch_get_request(vec![codec.encode_key(b"buffer-key")], 15);
        assert_eq!(
            buffer_batch_get_request.keys,
            vec![codec.encode_key(b"buffer-key")]
        );
        let mut buffer_batch_get_response = kvrpcpb::BufferBatchGetResponse {
            region_error: Some(Box::new(region_error)),
            error: Some(Box::new(kvrpcpb::KeyError {
                txn_lock_not_found: Some(kvrpcpb::TxnLockNotFound {
                    key: codec.encode_key(b"response-lock"),
                }),
                ..Default::default()
            })),
            pairs: vec![kvrpcpb::KvPair {
                key: codec.encode_key(b"pair-key"),
                value: b"value".to_vec(),
                error: Some(Box::new(kvrpcpb::KeyError {
                    txn_lock_not_found: Some(kvrpcpb::TxnLockNotFound {
                        key: codec.encode_key(b"pair-lock"),
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            }],
            ..Default::default()
        };
        buffer_batch_get_request
            .decode_response(&mut buffer_batch_get_response, Some(&codec))
            .unwrap();
        assert_eq!(buffer_batch_get_response.pairs[0].key, b"pair-key");
        assert_eq!(
            buffer_batch_get_response
                .error
                .unwrap()
                .txn_lock_not_found
                .unwrap()
                .key,
            b"response-lock"
        );
        assert_eq!(
            buffer_batch_get_response.pairs[0]
                .error
                .as_ref()
                .unwrap()
                .txn_lock_not_found
                .as_ref()
                .unwrap()
                .key,
            b"pair-lock"
        );

        let (start_key, end_key) = codec.encode_region_range(b"start", b"end");
        let region_error = errorpb::Error {
            key_not_in_region: Some(errorpb::KeyNotInRegion {
                key: codec.encode_key(b"region-key"),
                start_key,
                end_key,
                ..Default::default()
            }),
            ..Default::default()
        };
        let prepare_request = super::new_prepare_flashback_to_version_request(
            codec.encode_key(b"start"),
            codec.encode_key(b"end"),
            16,
            17,
        );
        let mut prepare_response = kvrpcpb::PrepareFlashbackToVersionResponse {
            region_error: Some(Box::new(region_error.clone())),
            ..Default::default()
        };
        prepare_request
            .decode_response(&mut prepare_response, Some(&codec))
            .unwrap();
        assert_eq!(
            prepare_response
                .region_error
                .unwrap()
                .key_not_in_region
                .unwrap()
                .key,
            b"region-key"
        );

        let flashback_request = super::new_flashback_to_version_request(
            codec.encode_key(b"start"),
            codec.encode_key(b"end"),
            18,
            19,
            20,
        );
        let mut flashback_response = kvrpcpb::FlashbackToVersionResponse {
            region_error: Some(Box::new(region_error)),
            ..Default::default()
        };
        flashback_request
            .decode_response(&mut flashback_response, Some(&codec))
            .unwrap();
        assert_eq!(
            flashback_response
                .region_error
                .unwrap()
                .key_not_in_region
                .unwrap()
                .key,
            b"region-key"
        );
    }

    #[test]
    fn api_v2_decoder_covers_physical_scan_lock_and_mvcc_by_key() {
        let codec = ApiV2Codec::new(KeyMode::Txn, 7).unwrap();

        let physical_scan_lock_request =
            super::new_physical_scan_lock_request(21, codec.encode_key(b"scan-start"), 22);
        let mut physical_scan_lock_response = kvrpcpb::PhysicalScanLockResponse {
            locks: vec![kvrpcpb::LockInfo {
                key: codec.encode_key(b"lock-key"),
                primary_lock: codec.encode_key(b"lock-primary"),
                ..Default::default()
            }],
            ..Default::default()
        };
        physical_scan_lock_request
            .decode_response(&mut physical_scan_lock_response, Some(&codec))
            .unwrap();
        assert_eq!(physical_scan_lock_response.locks[0].key, b"lock-key");
        assert_eq!(
            physical_scan_lock_response.locks[0].primary_lock,
            b"lock-primary"
        );

        let mvcc_request = super::new_mvcc_get_by_key_request(codec.encode_key(b"mvcc-key"));
        let mut mvcc_response = kvrpcpb::MvccGetByKeyResponse {
            info: Some(kvrpcpb::MvccInfo {
                lock: Some(kvrpcpb::MvccLock {
                    primary: codec.encode_key(b"mvcc-primary"),
                    secondaries: vec![codec.encode_key(b"mvcc-secondary")],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        mvcc_request
            .decode_response(&mut mvcc_response, Some(&codec))
            .unwrap();
        let lock = mvcc_response.info.unwrap().lock.unwrap();
        assert_eq!(lock.primary, b"mvcc-primary");
        assert_eq!(lock.secondaries, vec![b"mvcc-secondary".to_vec()]);
    }

    #[test]
    fn api_v2_decoder_covers_lock_observer_mvcc_start_ts_and_wait_info() {
        let codec = ApiV2Codec::new(KeyMode::Txn, 7).unwrap();

        let check_lock_observer_request = super::new_check_lock_observer_request(23);
        let mut check_lock_observer_response = kvrpcpb::CheckLockObserverResponse {
            locks: vec![kvrpcpb::LockInfo {
                key: codec.encode_key(b"observer-key"),
                primary_lock: codec.encode_key(b"observer-primary"),
                ..Default::default()
            }],
            ..Default::default()
        };
        check_lock_observer_request
            .decode_response(&mut check_lock_observer_response, Some(&codec))
            .unwrap();
        assert_eq!(check_lock_observer_response.locks[0].key, b"observer-key");

        let mvcc_start_ts_request = super::new_mvcc_get_by_start_ts_request(24);
        let mut mvcc_start_ts_response = kvrpcpb::MvccGetByStartTsResponse {
            key: codec.encode_key(b"mvcc-start-key"),
            info: Some(kvrpcpb::MvccInfo {
                lock: Some(kvrpcpb::MvccLock {
                    primary: codec.encode_key(b"mvcc-start-primary"),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        mvcc_start_ts_request
            .decode_response(&mut mvcc_start_ts_response, Some(&codec))
            .unwrap();
        assert_eq!(mvcc_start_ts_response.key, b"mvcc-start-key");
        assert_eq!(
            mvcc_start_ts_response.info.unwrap().lock.unwrap().primary,
            b"mvcc-start-primary"
        );

        let wait_info_request = super::new_get_lock_wait_info_request();
        let mut wait_info_response = kvrpcpb::GetLockWaitInfoResponse {
            entries: vec![crate::proto::deadlock::WaitForEntry {
                key: codec.encode_key(b"wait-key"),
                ..Default::default()
            }],
            ..Default::default()
        };
        wait_info_request
            .decode_response(&mut wait_info_response, Some(&codec))
            .unwrap();
        assert_eq!(wait_info_response.entries[0].key, b"wait-key");
    }

    #[test]
    #[allow(deprecated)]
    fn api_v2_decoder_covers_split_region_response_regions_and_key_errors() {
        let codec = ApiV2Codec::new(KeyMode::Txn, 7).unwrap();
        let split_request = super::new_split_region_request(
            vec![codec.encode_key(b"split-a"), codec.encode_key(b"split-b")],
            false,
        );
        assert_eq!(
            split_request.split_keys,
            vec![codec.encode_key(b"split-a"), codec.encode_key(b"split-b")]
        );

        let (start_key, end_key) = codec.encode_region_range(b"region-start", b"region-end");
        let mut split_response = kvrpcpb::SplitRegionResponse {
            regions: vec![crate::proto::metapb::Region {
                start_key,
                end_key,
                ..Default::default()
            }],
            // `codec_v2.go` deliberately transforms `Regions`, not deprecated
            // `Left`/`Right`; keep that source distinction explicit.
            left: Some(crate::proto::metapb::Region {
                start_key: codec.encode_region_key(b"legacy-start"),
                end_key: codec.encode_region_key(b"legacy-end"),
                ..Default::default()
            }),
            errors: vec![kvrpcpb::KeyError {
                locked: Some(kvrpcpb::LockInfo {
                    key: codec.encode_key(b"split-lock-key"),
                    primary_lock: codec.encode_key(b"split-primary"),
                    secondaries: vec![codec.encode_key(b"split-secondary")],
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        split_request
            .decode_response(&mut split_response, Some(&codec))
            .unwrap();
        assert_eq!(split_response.regions[0].start_key, b"region-start");
        assert_eq!(split_response.regions[0].end_key, b"region-end");
        assert_eq!(
            split_response.left.unwrap().start_key,
            codec.encode_region_key(b"legacy-start")
        );
        let lock = split_response.errors[0].locked.as_ref().unwrap();
        assert_eq!(lock.key, b"split-lock-key");
        assert_eq!(lock.primary_lock, b"split-primary");
        assert_eq!(lock.secondaries, [b"split-secondary"]);
    }

    #[test]
    fn source_test_encode_unknown_request() {
        let codec = ApiV2Codec::new(KeyMode::Txn, 7).unwrap();
        let key_range = codec.encode_key_range(&kvrpcpb::KeyRange {
            start_key: b"safe-start".to_vec(),
            end_key: b"safe-end".to_vec(),
        });
        let mut request = super::new_store_safe_ts_request(Some(key_range));
        request.set_api_version(kvrpcpb::ApiVersion::V1);
        assert_eq!(request.label(), "store_safe_ts");
        request.set_api_version(kvrpcpb::ApiVersion::V2);

        assert_eq!(request.label(), "store_safe_ts");
        assert_eq!(
            request.key_range.unwrap(),
            kvrpcpb::KeyRange {
                start_key: codec.encode_key(b"safe-start"),
                end_key: codec.encode_key(b"safe-end"),
            }
        );
    }

    #[test]
    fn source_test_decode_response_second_wave_commands() {
        let codec = ApiV2Codec::new(KeyMode::Txn, 7).unwrap();
        let make_region_error = || {
            let (start_key, end_key) = codec.encode_region_range(b"range-start", b"range-end");
            errorpb::Error {
                key_not_in_region: Some(errorpb::KeyNotInRegion {
                    key: codec.encode_key(b"region-key"),
                    start_key,
                    end_key,
                    ..Default::default()
                }),
                ..Default::default()
            }
        };
        let assert_region_error = |error: errorpb::Error| {
            let error = error.key_not_in_region.unwrap();
            assert_eq!(error.key, b"region-key");
            assert_eq!(error.start_key, b"range-start");
            assert_eq!(error.end_key, b"range-end");
        };

        let observer_request = super::new_check_lock_observer_request(0);
        let mut observer_response = kvrpcpb::CheckLockObserverResponse {
            locks: vec![kvrpcpb::LockInfo {
                key: codec.encode_key(b"observer-key"),
                primary_lock: codec.encode_key(b"observer-primary"),
                secondaries: vec![codec.encode_key(b"observer-secondary")],
                ..Default::default()
            }],
            ..Default::default()
        };
        observer_request
            .decode_response(&mut observer_response, Some(&codec))
            .unwrap();
        let observer = &observer_response.locks[0];
        assert_eq!(observer.key, b"observer-key");
        assert_eq!(observer.primary_lock, b"observer-primary");
        assert_eq!(observer.secondaries, [b"observer-secondary"]);

        let wait_request = super::new_get_lock_wait_info_request();
        let mut wait_response = kvrpcpb::GetLockWaitInfoResponse {
            region_error: Some(Box::new(make_region_error())),
            entries: vec![crate::proto::deadlock::WaitForEntry {
                key: codec.encode_key(b"wait-key"),
                ..Default::default()
            }],
            ..Default::default()
        };
        wait_request
            .decode_response(&mut wait_response, Some(&codec))
            .unwrap();
        assert_region_error(*wait_response.region_error.unwrap());
        assert_eq!(wait_response.entries[0].key, b"wait-key");

        let mvcc_start_request = super::new_mvcc_get_by_start_ts_request(0);
        let mut mvcc_start_response = kvrpcpb::MvccGetByStartTsResponse {
            region_error: Some(Box::new(make_region_error())),
            key: codec.encode_key(b"mvcc-key"),
            info: Some(kvrpcpb::MvccInfo {
                lock: Some(kvrpcpb::MvccLock {
                    primary: codec.encode_key(b"mvcc-primary"),
                    secondaries: vec![
                        codec.encode_key(b"mvcc-secondary-1"),
                        codec.encode_key(b"mvcc-secondary-2"),
                    ],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        mvcc_start_request
            .decode_response(&mut mvcc_start_response, Some(&codec))
            .unwrap();
        assert_region_error(*mvcc_start_response.region_error.unwrap());
        assert_eq!(mvcc_start_response.key, b"mvcc-key");
        let mvcc_start_lock = mvcc_start_response.info.unwrap().lock.unwrap();
        assert_eq!(mvcc_start_lock.primary, b"mvcc-primary");
        assert_eq!(
            mvcc_start_lock.secondaries,
            [b"mvcc-secondary-1", b"mvcc-secondary-2"]
        );

        let mvcc_key_request = super::new_mvcc_get_by_key_request(codec.encode_key(b"request-key"));
        let mut mvcc_key_response = kvrpcpb::MvccGetByKeyResponse {
            region_error: Some(Box::new(make_region_error())),
            info: Some(kvrpcpb::MvccInfo {
                lock: Some(kvrpcpb::MvccLock {
                    primary: codec.encode_key(b"mvcc-by-key-primary"),
                    secondaries: vec![
                        codec.encode_key(b"mvcc-by-key-secondary-1"),
                        codec.encode_key(b"mvcc-by-key-secondary-2"),
                    ],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        mvcc_key_request
            .decode_response(&mut mvcc_key_response, Some(&codec))
            .unwrap();
        assert_region_error(*mvcc_key_response.region_error.unwrap());
        let mvcc_key_lock = mvcc_key_response.info.unwrap().lock.unwrap();
        assert_eq!(mvcc_key_lock.primary, b"mvcc-by-key-primary");
        assert_eq!(
            mvcc_key_lock.secondaries,
            [b"mvcc-by-key-secondary-1", b"mvcc-by-key-secondary-2"]
        );

        let flashback_request = super::new_flashback_to_version_request(vec![], vec![], 0, 0, 0);
        let mut flashback_response = kvrpcpb::FlashbackToVersionResponse {
            region_error: Some(Box::new(make_region_error())),
            ..Default::default()
        };
        flashback_request
            .decode_response(&mut flashback_response, Some(&codec))
            .unwrap();
        assert_region_error(*flashback_response.region_error.unwrap());

        let prepare_request = super::new_prepare_flashback_to_version_request(vec![], vec![], 0, 0);
        let mut prepare_response = kvrpcpb::PrepareFlashbackToVersionResponse {
            region_error: Some(Box::new(make_region_error())),
            ..Default::default()
        };
        prepare_request
            .decode_response(&mut prepare_response, Some(&codec))
            .unwrap();
        assert_region_error(*prepare_response.region_error.unwrap());

        // Compact cursors are TiFlash RowKeyValue cursors and stay physical.
        let response = kvrpcpb::CompactResponse {
            compacted_start_key: b"compacted-start".to_vec(),
            compacted_end_key: b"compacted-end".to_vec(),
            ..Default::default()
        };
        assert_eq!(response.compacted_start_key, b"compacted-start");
        assert_eq!(response.compacted_end_key, b"compacted-end");
    }

    #[test]
    fn api_v2_codec_covers_coprocessor_ranges_tasks_and_response_fields() {
        let codec = ApiV2Codec::new(KeyMode::Txn, 7).unwrap();
        let request = crate::proto::coprocessor::Request {
            ranges: vec![crate::proto::coprocessor::KeyRange {
                start: b"top-start".to_vec().into(),
                end: b"top-end".to_vec().into(),
            }],
            tasks: vec![crate::proto::coprocessor::StoreBatchTask {
                ranges: vec![crate::proto::coprocessor::KeyRange {
                    start: b"task-start".to_vec().into(),
                    end: b"task-end".to_vec().into(),
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let request = codec.encode_coprocessor_request(&request);
        assert_eq!(request.ranges[0].start, codec.encode_key(b"top-start"));
        assert_eq!(request.ranges[0].end, codec.encode_key(b"top-end"));
        assert_eq!(
            request.tasks[0].ranges[0].start,
            codec.encode_key(b"task-start")
        );
        assert_eq!(
            request.tasks[0].ranges[0].end,
            codec.encode_key(b"task-end")
        );

        let mut response = crate::proto::coprocessor::Response {
            batch_responses: vec![
                crate::proto::coprocessor::StoreBatchTaskResponse {
                    locked: Some(kvrpcpb::LockInfo {
                        key: codec.encode_key(b"batch-lock"),
                        primary_lock: codec.encode_key(b"batch-primary"),
                        secondaries: vec![codec.encode_key(b"batch-secondary")],
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                crate::proto::coprocessor::StoreBatchTaskResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        key_not_in_region: Some(errorpb::KeyNotInRegion {
                            key: codec.encode_key(b"batch-region-key"),
                            start_key: codec.encode_region_key(b"batch-start"),
                            end_key: codec.encode_region_key(b"batch-end"),
                            ..Default::default()
                        }),
                        bucket_version_not_match: Some(errorpb::BucketVersionNotMatch {
                            keys: vec![
                                codec.encode_region_key(b"batch-bucket-a"),
                                codec.encode_region_key(b"batch-bucket-b"),
                            ],
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                },
            ],
            locked: Some(kvrpcpb::LockInfo {
                key: codec.encode_key(b"locked"),
                primary_lock: codec.encode_key(b"primary"),
                ..Default::default()
            }),
            range: Some(
                codec.encode_cop_range(&crate::proto::coprocessor::KeyRange {
                    start: b"resume-start".to_vec().into(),
                    end: b"resume-end".to_vec().into(),
                }),
            ),
            ..Default::default()
        };
        request
            .decode_response(&mut response, Some(&codec))
            .unwrap();
        assert_eq!(response.locked.as_ref().unwrap().key, b"locked");
        assert_eq!(response.locked.as_ref().unwrap().primary_lock, b"primary");
        let range = response.range.unwrap();
        assert_eq!(range.start.as_ref(), b"resume-start");
        assert_eq!(range.end.as_ref(), b"resume-end");
        let batch_lock = response.batch_responses[0].locked.as_ref().unwrap();
        assert_eq!(batch_lock.key, b"batch-lock");
        assert_eq!(batch_lock.primary_lock, b"batch-primary");
        assert_eq!(batch_lock.secondaries, [b"batch-secondary"]);
        let batch_region_error = response.batch_responses[1].region_error.as_ref().unwrap();
        let key_not_in_region = batch_region_error.key_not_in_region.as_ref().unwrap();
        assert_eq!(key_not_in_region.key, b"batch-region-key");
        assert_eq!(key_not_in_region.start_key, b"batch-start");
        assert_eq!(key_not_in_region.end_key, b"batch-end");
        assert_eq!(
            batch_region_error
                .bucket_version_not_match
                .as_ref()
                .unwrap()
                .keys,
            [codec.encode_key(b"batch-bucket-a"), codec.encode_key(b"batch-bucket-b")]
        );

        let mut malformed_response = crate::proto::coprocessor::Response {
            batch_responses: vec![crate::proto::coprocessor::StoreBatchTaskResponse {
                region_error: Some(Box::new(errorpb::Error {
                    bucket_version_not_match: Some(errorpb::BucketVersionNotMatch {
                        keys: vec![codec.encode_region_key(b"valid"), vec![0x01]],
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            }],
            ..Default::default()
        };
        let malformed_error = crate::proto::coprocessor::Request::default()
            .decode_response(&mut malformed_response, Some(&codec))
            .unwrap_err();
        assert!(crate::request::is_decode_error(&malformed_error));
    }

    #[test]
    fn api_v2_codec_covers_tiflash_batch_and_mpp_region_descriptors() {
        let codec = ApiV2Codec::new(KeyMode::Txn, 7).unwrap();
        let region = crate::proto::coprocessor::RegionInfo {
            ranges: vec![crate::proto::coprocessor::KeyRange {
                start: b"region-start".to_vec().into(),
                end: b"region-end".to_vec().into(),
            }],
            ..Default::default()
        };
        let table_region = crate::proto::coprocessor::TableRegions {
            regions: vec![region.clone()],
            ..Default::default()
        };

        let source = crate::proto::coprocessor::BatchRequest {
            data: vec![0xa5; 4096].into(),
            regions: vec![region.clone()],
            table_regions: vec![table_region.clone()],
            ..Default::default()
        };
        let payload = source.data.as_ptr();
        let regions = source.regions.as_ptr();
        let partitions = source.table_regions.as_ptr();
        let borrowed = codec.encode_batch_coprocessor_request(&source);
        let (projected_regions, projected_tables) =
            codec.encode_batch_coprocessor_regions(&source.regions, &source.table_regions);
        assert_eq!(projected_regions, borrowed.regions);
        assert_eq!(projected_tables, borrowed.table_regions);
        assert_eq!(source.regions[0], region);
        assert_eq!(source.table_regions[0], table_region);
        let batch = codec.encode_owned_batch_coprocessor_request(source);
        assert_eq!(batch, borrowed);
        assert_eq!(batch.data.as_ptr(), payload);
        assert_eq!(batch.regions.as_ptr(), regions);
        assert_eq!(batch.table_regions.as_ptr(), partitions);
        assert_eq!(
            batch.regions[0].ranges[0].start,
            codec.encode_key(b"region-start")
        );
        assert_eq!(
            batch.regions[0].ranges[0].end,
            codec.encode_key(b"region-end")
        );
        assert_eq!(
            batch.table_regions[0].regions[0].ranges[0].start,
            codec.encode_key(b"region-start")
        );
        let end = &batch.regions[0].ranges[0].end;
        let next = &batch.table_regions[0].regions[0].ranges[0].start;
        assert_eq!(end.as_ptr().addr() + end.len(), next.as_ptr().addr());

        let mpp = codec.encode_mpp_dispatch_task_request(&crate::proto::mpp::DispatchTaskRequest {
            meta: Some(crate::proto::mpp::TaskMeta::default()),
            regions: vec![region],
            table_regions: vec![table_region],
            ..Default::default()
        });
        assert_eq!(
            mpp.regions[0].ranges[0].end,
            codec.encode_key(b"region-end")
        );
        assert_eq!(
            mpp.table_regions[0].regions[0].ranges[0].end,
            codec.encode_key(b"region-end")
        );
        let meta = mpp.meta.unwrap();
        assert_eq!(
            meta.keyspace,
            Some(crate::proto::mpp::task_meta::Keyspace::KeyspaceId(7))
        );
        assert_eq!(meta.api_version, kvrpcpb::ApiVersion::V2 as i32);

        let mut dispatch_request = crate::proto::mpp::DispatchTaskRequest {
            meta: Some(crate::proto::mpp::TaskMeta::default()),
            ..Default::default()
        };
        dispatch_request.set_api_version(kvrpcpb::ApiVersion::V2);
        dispatch_request.set_keyspace_id(Some(9));
        assert_eq!(dispatch_request.label(), "dispatch_mpp_task");
        let meta = dispatch_request.meta.unwrap();
        assert_eq!(
            meta.keyspace,
            Some(crate::proto::mpp::task_meta::Keyspace::KeyspaceId(9))
        );
        assert_eq!(meta.api_version, kvrpcpb::ApiVersion::V2 as i32);
    }

    /// client-go `codecV1.decodeRegionError` rewrites the region error in
    /// place, so every response carrying one is decoded, including the
    /// commands (Flush, Cop) its `DecodeResponse` switch has no case for.
    #[test]
    fn v1_decoder_decodes_every_region_error_in_place_like_client_go() {
        let codec = ApiV1Codec::new(KeyMode::Txn);
        let encoded_start = codec.encode_region_key(b"start");
        let encoded_end = codec.encode_region_key(b"end");

        let mut get_response = kvrpcpb::GetResponse {
            region_error: Some(Box::new(errorpb::Error {
                key_not_in_region: Some(errorpb::KeyNotInRegion {
                    start_key: encoded_start.clone(),
                    end_key: encoded_end.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        kvrpcpb::GetRequest::default()
            .decode_v1_response(&mut get_response, Some(&codec))
            .unwrap();
        let decoded = get_response
            .region_error
            .unwrap()
            .key_not_in_region
            .unwrap();
        assert_eq!(decoded.start_key, b"start");
        assert_eq!(decoded.end_key, b"end");

        let mut flush_response = kvrpcpb::FlushResponse {
            region_error: Some(Box::new(errorpb::Error {
                key_not_in_region: Some(errorpb::KeyNotInRegion {
                    start_key: encoded_start.clone(),
                    end_key: encoded_end.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        kvrpcpb::FlushRequest::default()
            .decode_v1_response(&mut flush_response, Some(&codec))
            .unwrap();
        let decoded = flush_response
            .region_error
            .unwrap()
            .key_not_in_region
            .unwrap();
        assert_eq!(decoded.start_key, b"start");
        assert_eq!(decoded.end_key, b"end");

        let mut cop_response = crate::proto::coprocessor::Response {
            region_error: Some(Box::new(errorpb::Error {
                key_not_in_region: Some(errorpb::KeyNotInRegion {
                    start_key: codec.encode_region_key(b"cop-start"),
                    end_key: codec.encode_region_key(b"cop-end"),
                    ..Default::default()
                }),
                epoch_not_match: Some(errorpb::EpochNotMatch {
                    current_regions: vec![crate::proto::metapb::Region {
                        start_key: codec.encode_region_key(b"cop-start"),
                        end_key: codec.encode_region_key(b"cop-end"),
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        crate::proto::coprocessor::Request::default()
            .decode_v1_response(&mut cop_response, Some(&codec))
            .unwrap();
        let region_error = cop_response.region_error.unwrap();
        let decoded = region_error.key_not_in_region.unwrap();
        assert_eq!(decoded.start_key, b"cop-start");
        assert_eq!(decoded.end_key, b"cop-end");
        let region = &region_error.epoch_not_match.unwrap().current_regions[0];
        assert_eq!(region.start_key, b"cop-start");
        assert_eq!(region.end_key, b"cop-end");
    }

    #[test]
    fn api_v2_decoder_decodes_cleanup_gc_and_delete_range_errors() {
        let codec = ApiV2Codec::new(KeyMode::Txn, 7).unwrap();

        let cleanup_request = kvrpcpb::CleanupRequest::default();
        let mut cleanup_response = kvrpcpb::CleanupResponse {
            error: Some(Box::new(kvrpcpb::KeyError {
                locked: Some(kvrpcpb::LockInfo {
                    key: codec.encode_key(b"cleanup-locked"),
                    primary_lock: codec.encode_key(b"cleanup-primary"),
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        cleanup_request
            .decode_response(&mut cleanup_response, Some(&codec))
            .unwrap();
        let lock = cleanup_response.error.unwrap().locked.unwrap();
        assert_eq!(lock.key, b"cleanup-locked");
        assert_eq!(lock.primary_lock, b"cleanup-primary");

        let gc_request = kvrpcpb::GcRequest::default();
        let mut gc_response = kvrpcpb::GcResponse {
            error: Some(Box::new(kvrpcpb::KeyError {
                locked: Some(kvrpcpb::LockInfo {
                    key: codec.encode_key(b"locked"),
                    primary_lock: codec.encode_key(b"primary"),
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        gc_request
            .decode_response(&mut gc_response, Some(&codec))
            .unwrap();
        let lock = gc_response.error.unwrap().locked.unwrap();
        assert_eq!(lock.key, b"locked");
        assert_eq!(lock.primary_lock, b"primary");

        let delete_range_request =
            super::new_delete_range_request(b"start".to_vec(), b"end".to_vec());
        let (start_key, end_key) = codec.encode_region_range(b"start", b"end");
        let mut delete_range_response = kvrpcpb::DeleteRangeResponse {
            region_error: Some(Box::new(errorpb::Error {
                key_not_in_region: Some(errorpb::KeyNotInRegion {
                    key: codec.encode_key(b"region-key"),
                    start_key,
                    end_key,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        delete_range_request
            .decode_response(&mut delete_range_response, Some(&codec))
            .unwrap();
        let key_not_in_region = delete_range_response
            .region_error
            .unwrap()
            .key_not_in_region
            .unwrap();
        assert_eq!(key_not_in_region.key, b"region-key");
        assert_eq!(key_not_in_region.start_key, b"start");
        assert_eq!(key_not_in_region.end_key, b"end");
    }

    #[tokio::test]
    async fn test_merge_pessimistic_lock_response() {
        let (key1, key2, key3, key4) = (b"key1", b"key2", b"key3", b"key4");
        let (value1, value4) = (b"value1", b"value4");
        let value_empty = b"";

        let resp1 = ResponseWithShard(
            kvrpcpb::PessimisticLockResponse {
                values: vec![value1.to_vec()],
                ..Default::default()
            },
            (
                vec![kvrpcpb::Mutation {
                    op: kvrpcpb::Op::PessimisticLock.into(),
                    key: key1.to_vec(),
                    ..Default::default()
                }],
                kvrpcpb::PessimisticLockWakeUpMode::WakeUpModeNormal as i32,
            ),
        );

        let resp_empty_value = ResponseWithShard(
            kvrpcpb::PessimisticLockResponse {
                values: vec![value_empty.to_vec()],
                ..Default::default()
            },
            (
                vec![kvrpcpb::Mutation {
                    op: kvrpcpb::Op::PessimisticLock.into(),
                    key: key2.to_vec(),
                    ..Default::default()
                }],
                kvrpcpb::PessimisticLockWakeUpMode::WakeUpModeNormal as i32,
            ),
        );

        let resp_not_found = ResponseWithShard(
            kvrpcpb::PessimisticLockResponse {
                values: vec![value_empty.to_vec(), value4.to_vec()],
                not_founds: vec![true, false],
                ..Default::default()
            },
            (
                vec![
                    kvrpcpb::Mutation {
                        op: kvrpcpb::Op::PessimisticLock.into(),
                        key: key3.to_vec(),
                        ..Default::default()
                    },
                    kvrpcpb::Mutation {
                        op: kvrpcpb::Op::PessimisticLock.into(),
                        key: key4.to_vec(),
                        ..Default::default()
                    },
                ],
                kvrpcpb::PessimisticLockWakeUpMode::WakeUpModeNormal as i32,
            ),
        );

        let merger = CollectWithShard {};
        {
            // empty values & not founds are filtered.
            let input = vec![
                Ok(resp1.clone()),
                Ok(resp_empty_value.clone()),
                Ok(resp_not_found.clone()),
            ];
            let result = merger.merge(input);

            assert_eq!(
                result.unwrap(),
                vec![
                    KvPair::new(key1.to_vec(), value1.to_vec()),
                    KvPair::new(key4.to_vec(), value4.to_vec()),
                ]
            );
        }
        {
            let input = vec![
                Ok(resp1),
                Ok(resp_empty_value),
                Err(ResolveLockError(vec![])),
                Ok(resp_not_found),
            ];
            let result = merger.merge(input);

            if let PessimisticLockError {
                inner,
                success_keys,
            } = result.unwrap_err()
            {
                assert!(matches!(*inner, ResolveLockError(_)));
                assert_eq!(
                    success_keys,
                    vec![key1.to_vec(), key2.to_vec(), key3.to_vec(), key4.to_vec()]
                );
            } else {
                panic!();
            }
        }
    }

    #[tokio::test]
    async fn prewrite_take_shards_moves_values_and_preserves_parallel_metadata() {
        let pd_client = Arc::new(crate::mock::MockPdClient::default());
        let val_b = vec![b'b'; 64];
        let val_a = vec![b'a'; 64];
        let ptr_b = val_b.as_ptr();
        let ptr_a = val_a.as_ptr();
        let mut req = new_prewrite_request(
            vec![
                kvrpcpb::Mutation {
                    op: kvrpcpb::Op::Put as i32,
                    key: vec![20],
                    value: val_b,
                    ..Default::default()
                },
                kvrpcpb::Mutation {
                    op: kvrpcpb::Op::Insert as i32,
                    key: vec![5],
                    value: val_a,
                    ..Default::default()
                },
            ],
            vec![5],
            10,
            3000,
        );
        req.pessimistic_actions = vec![
            PessimisticAction::DoPessimisticCheck as i32,
            PessimisticAction::DoConstraintCheck as i32,
        ];
        req.for_update_ts_constraints = vec![kvrpcpb::prewrite_request::ForUpdateTsConstraint {
            index: 0,
            expected_for_update_ts: 42,
        }];

        let shards: Vec<_> = req
            .take_shards(&pd_client)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<crate::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(shards.len(), 2);

        let ((muts0, actions0, constraints0, _, _), _) = &shards[0];
        assert_eq!(muts0.len(), 1);
        assert_eq!(muts0[0].key, vec![5]);
        assert_eq!(muts0[0].value.as_ptr(), ptr_a);
        assert_eq!(actions0, &[PessimisticAction::DoConstraintCheck as i32]);
        assert_eq!(constraints0, &[None]);

        let ((muts1, actions1, constraints1, _, _), _) = &shards[1];
        assert_eq!(muts1.len(), 1);
        assert_eq!(muts1[0].key, vec![20]);
        assert_eq!(muts1[0].value.as_ptr(), ptr_b);
        assert_eq!(actions1, &[PessimisticAction::DoPessimisticCheck as i32]);
        assert_eq!(constraints1, &[Some(42)]);
    }
}
