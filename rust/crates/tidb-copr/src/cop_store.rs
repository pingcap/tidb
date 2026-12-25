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

//! The client-go store surface Go's coprocessor (`pkg/store/copr`) uses --
//! the region cache, `SendReq`, the lock resolver and the backoffer -- over
//! the node's client-rust store. The coprocessor holds it as a trait object,
//! so a transaction opener can hand its node's store to the reads it serves.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use tidb_proto::CoprocessorResponse;
use tidb_kv::driver::tikv_store::TikvStore;
use tidb_kv::lock::LockRecoveryResult;
use tikv_client::{RegionWithLeader, SendReqOptions, SentRequest};

use crate::coprocessor_request::CoprocessorRequestEnvelope;

/// One task's `Backoffer` (Go `bo`), shared with the store's sender and lock
/// resolver.
pub type CopBackoffer = Arc<tokio::sync::Mutex<tikv_client::tikv::Backoffer>>;

/// The client-go store surface Go's coprocessor uses: the region cache, the
/// region sender, the lock resolver and the backoffer.
pub trait NativeCopStore: Send + Sync + 'static {
    /// Go `KVStore.GetClusterID`.
    fn cluster_id(&self) -> u64;

    /// Go `RegionCache.SplitKeyRangesByLocations`' locations: the regions
    /// covering borrowed logical bounds, in key order, located with the `bo` whose ctx
    /// holds `kv_context` (its PD waits are the statement's).
    fn locate<'a>(
        &self,
        ranges: &mut (dyn Iterator<Item = (&'a [u8], &'a [u8])> + Send),
        kv_context: &tidb_kv::StatementKvContext,
    ) -> Result<Vec<RegionWithLeader>, tikv_client::Error>;

    /// Go `ClientHelper.SendReqCtx(bo, req, region, timeout, ...)`: `request`
    /// under `context`, its answer whole.
    /// `kv_context` holds Go's `bo.GetCtx()` values: the
    /// `util.RUDetailsCtxKey` value the resource-control interceptor charges
    /// for each RPC and the `util.ExecDetailsKey` value.
    #[allow(clippy::too_many_arguments)]
    fn send(
        &self,
        backoffer: &CopBackoffer,
        request: &CoprocessorRequestEnvelope,
        context: tidb_proto::KvrpcContext,
        region: (u64, u64, u64),
        timeout: Duration,
        kv_context: &tidb_kv::StatementKvContext,
        options: SendReqOptions,
    ) -> SentRequest<CoprocessorResponse>;

    /// Go `ResolveLocksWithOpts` for a read, from `handleLockErr`, under the
    /// same `bo` ctx as [`Self::send`].
    fn resolve_lock(
        &self,
        backoffer: &CopBackoffer,
        context: &tidb_proto::KvrpcContext,
        locks: Vec<tidb_proto::KvrpcLockInfo>,
        lock_hints_in_request: tikv_client::txnkv::txnlock::LockHintsInRequest,
        caller_start_ts: u64,
        kv_context: &tidb_kv::StatementKvContext,
    ) -> Result<LockRecoveryResult, tikv_client::Error>;

    /// Go `bo.Backoff(BoRegionMiss, err)`.
    fn backoff_region_miss(
        &self,
        backoffer: &CopBackoffer,
        reason: String,
    ) -> Result<(), tikv_client::Error>;

    /// Go `bo.BackoffWithMaxSleepTxnLockFast(msBeforeExpired, err)`.
    fn backoff_lock_fast(
        &self,
        backoffer: &CopBackoffer,
        max_sleep_ms: u64,
        reason: String,
    ) -> Result<(), tikv_client::Error>;

    /// Go `RegionCache.UpdateBucketsIfNeeded(region, requestVer, latestVer)`.
    fn update_buckets_if_needed(
        &self,
        region: (u64, u64, u64),
        request_version: u64,
        latest_version: u64,
    );

    /// Go `RegionCache.OnBucketVersionNotMatch(ctx, version, keys)`: the
    /// region's buckets are those TiKV reports, unless newer ones are cached.
    fn on_bucket_version_not_match(&self, region: (u64, u64, u64), version: u64, keys: Vec<Vec<u8>>) {
        let _ = (region, version, keys);
    }

    /// Go `RegionCache.InvalidateCachedRegion(region)`.
    fn invalidate_region(&self, region: (u64, u64, u64));

    /// Go `rpcCtx.Store.EstimatedWaitTime()`: how long the store would keep a
    /// request sent to it now waiting.
    fn estimated_wait(&self, store_id: u64) -> Duration {
        let _ = store_id;
        Duration::ZERO
    }

    /// Go `rpcCtx.Meta` of a request to `region`: the region as cached.
    fn cached_region(&self, region: (u64, u64, u64)) -> Option<RegionWithLeader> {
        let _ = region;
        None
    }

    /// Go `RegionCache.TryLocateKey(key)`: the cached region of `key`.
    fn try_locate_key(&self, key: &[u8]) -> Option<RegionWithLeader> {
        let _ = key;
        None
    }

    /// Go `RegionCache.LocateRegionByIDFromPD(bo, regionID)`: the region as PD
    /// has it now.
    fn locate_region_by_id_from_pd(
        &self,
        region_id: u64,
        kv_context: &tidb_kv::StatementKvContext,
    ) -> Result<RegionWithLeader, tikv_client::Error> {
        let _ = kv_context;
        Err(tikv_client::Error::StringError(format!("region {region_id} is not located from PD by this store")))
    }

    /// Go `KVStore.CheckVisibility(startTS)`: whether data read at
    /// `start_ts` may be handed back, against the store's txn safe point.
    fn check_visibility(&self, start_ts: u64) -> Result<(), tikv_client::Error>;
}

/// Runs `future` under Go's `context.WithValue(ctx, util.RUDetailsCtxKey,
/// ruDetails)`: client-rust's dispatch charges the trace context's
/// `RuDetails`, as client-go's resource-control interceptor charges the ctx's.
pub async fn with_ru_details<F: std::future::Future>(
    ru_details: Option<&Arc<tikv_client::RuDetails>>,
    future: F,
) -> F::Output {
    match ru_details {
        Some(ru_details) => {
            let context = tikv_client::util::context_with_ru_details(
                &tikv_client::trace::TraceContext::new(),
                Arc::clone(ru_details),
            );
            tikv_client::trace::with_trace_context(context, future).await
        }
        None => future.await,
    }
}

/// Runs `future` under Go's statement ctx ([`tidb_kv::StatementKvContext::trace_context`]):
/// client-rust charges the trace context's `RuDetails` (Go
/// `util.RUDetailsCtxKey`) on every RPC, and its `ExecDetails` (Go
/// `util.ExecDetailsKey`) where client-go does -- KV waits and traffic per
/// send, PD waits, backoff sleeps of the Backoffers made under it.
pub async fn with_statement_kv_context<'a, F>(
    kv_context: &tidb_kv::StatementKvContext,
    future: F,
) -> F::Output
where
    F: std::future::Future + Send + 'a,
{
    match kv_context.trace_context() {
        // Erased, so the ctx scope does not hold the caller's (possibly
        // large) future inline on the blocking caller's stack.
        Some(context) => {
            let future: std::pin::Pin<Box<dyn std::future::Future<Output = F::Output> + Send + 'a>> =
                Box::pin(future);
            tikv_client::trace::with_trace_context(context, future).await
        }
        // No scope: the future is already part of this one.
        None => future.await,
    }
}

/// Go `codecV2.DecodeRegion`: a region whose bounds and bucket keys are the
/// statement's logical keys.
fn decode_region(
    codec: Option<&tikv_client::request::ApiV2Codec>,
    region: &mut RegionWithLeader,
) -> Result<(), tikv_client::Error> {
    let Some(codec) = codec else {
        return Ok(());
    };
    (region.region.start_key, region.region.end_key) =
        codec.decode_range(&region.region.start_key, &region.region.end_key)?;
    if let Some(buckets) = &mut region.buckets {
        let wire = tikv_client::request::ApiV1Codec::new(tikv_client::request::KeyMode::Txn);
        let encoded: Vec<_> = buckets.keys.iter().map(|key| wire.encode_region_key(key)).collect();
        buckets.keys = codec.decode_bucket_keys(&encoded)?;
    }
    Ok(())
}

/// The API v2 codec of `store`'s keyspace, if it has one.
fn keyspace_codec<PdC: tikv_client::PdClient>(
    store: &TikvStore<PdC>,
) -> Result<Option<tikv_client::request::ApiV2Codec>, tikv_client::Error> {
    match store.store().keyspace() {
        tikv_client::request::Keyspace::Enable { keyspace_id } => Ok(Some(
            tikv_client::request::ApiV2Codec::new(tikv_client::request::KeyMode::Txn, keyspace_id)?,
        )),
        _ => Ok(None),
    }
}

impl<PdC: tikv_client::PdClient> NativeCopStore for TikvStore<PdC> {
    /// Go `KVStore.GetClusterID`: the id the store recorded when it
    /// connected, not a PD call.
    fn cluster_id(&self) -> u64 {
        TikvStore::cluster_id(self)
    }

    fn locate<'a>(
        &self,
        ranges: &mut (dyn Iterator<Item = (&'a [u8], &'a [u8])> + Send),
        kv_context: &tidb_kv::StatementKvContext,
    ) -> Result<Vec<RegionWithLeader>, tikv_client::Error> {
        let bounds: Vec<(&[u8], &[u8])> = ranges.collect();
        let pd = self.store().pd_client();
        // Go `SplitKeyRangesByLocations` is a walk of the region cache: a
        // warm cache answers every location without a wait.
        if let Some(regions) = locate_bounds(self, &bounds, &mut |key| Ok(pd.cached_region_for_key(key)))? {
            return Ok(regions);
        }
        // A location the cache lacks (or must reload) loads from PD with
        // the `bo` whose ctx holds `kv_context`: its PD waits are the
        // statement's.
        locate_bounds(self, &bounds, &mut |key| {
            self.block_on_client(with_statement_kv_context(kv_context, pd.region_for_key(key))).map(Some)
        })
        .map(|regions| regions.expect("every location loads"))
    }

    fn send(
        &self,
        backoffer: &CopBackoffer,
        request: &CoprocessorRequestEnvelope,
        context: tidb_proto::KvrpcContext,
        region: (u64, u64, u64),
        timeout: Duration,
        kv_context: &tidb_kv::StatementKvContext,
        options: SendReqOptions,
    ) -> SentRequest<CoprocessorResponse> {
        let mut request = match request.to_proto_for_keyspace(self.store().keyspace()) {
            Ok(request) => request,
            Err(error) => return SentRequest { result: Err(error), store_addr: None, read_type: "" },
        };
        request.context = Some(context);
        let region = tikv_client::tikv::new_region_ver_id(region.0, region.1, region.2);
        let store = self.store();
        // client-go's `SendReqCtx` runs on the copIterator worker's goroutine:
        // without a trace span to carry into the client, the send is the
        // synchronous sender, parking the goroutine on its reply.
        if tidb_tracing::current_span().is_none() && tidb_goruntime::proc::is_goroutine() {
            let send = || store.send_req_ctx_blocking(Arc::clone(backoffer), request, &region, timeout, options);
            match kv_context.trace_context() {
                Some(context) => tikv_client::trace::with_trace_context_blocking(context, send),
                None => send(),
            }
        } else {
            let send = store.send_req_ctx(Arc::clone(backoffer), request, &region, timeout, options);
            self.block_on_client(with_statement_kv_context(kv_context, send))
        }
    }

    fn resolve_lock(
        &self,
        backoffer: &CopBackoffer,
        context: &tidb_proto::KvrpcContext,
        locks: Vec<tidb_proto::KvrpcLockInfo>,
        lock_hints_in_request: tikv_client::txnkv::txnlock::LockHintsInRequest,
        caller_start_ts: u64,
        kv_context: &tidb_kv::StatementKvContext,
    ) -> Result<LockRecoveryResult, tikv_client::Error> {
        // Go `ClientHelper.ResolveLocksWithOpts` (the cop worker's
        // `kvclient`): `opts.ForRead = true`, `opts.Lite = ch.resolveLite`
        // (false for a cop iterator).
        let opts = tikv_client::txnkv::txnlock::ResolveLocksOptions {
            caller_start_ts,
            locks,
            for_read: true,
            lite: false,
            lock_hints_in_request,
            ..Default::default()
        };
        let result = self.block_on_client(with_statement_kv_context(
            kv_context,
            self.store()
                .resolve_locks_with_opts(context, Arc::clone(backoffer), opts),
        ))?;
        Ok(LockRecoveryResult {
            ttl: Duration::from_millis(u64::try_from(result.ttl).unwrap_or(0)),
            ignore_locks: result.ignore_locks,
            access_locks: result.access_locks,
        })
    }

    fn backoff_region_miss(
        &self,
        backoffer: &CopBackoffer,
        reason: String,
    ) -> Result<(), tikv_client::Error> {
        self.block_on_client(async {
            backoffer
                .lock()
                .await
                .backoff(tikv_client::tikv::BO_REGION_MISS, reason)
                .await
                .map_err(tikv_client::Error::from)
        })
    }

    fn check_visibility(&self, start_ts: u64) -> Result<(), tikv_client::Error> {
        self.store().check_visibility(start_ts)
    }

    fn invalidate_region(&self, region: (u64, u64, u64)) {
        let pd = self.store().pd_client();
        self.block_on_client(async move {
            pd.invalidate_region_cache(tikv_client::tikv::new_region_ver_id(
                region.0, region.1, region.2,
            ))
            .await;
        });
    }

    fn update_buckets_if_needed(
        &self,
        region: (u64, u64, u64),
        request_version: u64,
        latest_version: u64,
    ) {
        // The reload is a client task: a goroutine, no runtime needed.
        self.store().pd_client().update_buckets_if_needed(
            tikv_client::tikv::new_region_ver_id(region.0, region.1, region.2),
            request_version,
            latest_version,
        );
    }

    fn on_bucket_version_not_match(&self, region: (u64, u64, u64), version: u64, keys: Vec<Vec<u8>>) {
        let pd = self.store().pd_client();
        self.block_on_client(async move {
            pd.update_buckets(tikv_client::tikv::new_region_ver_id(region.0, region.1, region.2), version, keys)
                .await;
        });
    }

    fn estimated_wait(&self, store_id: u64) -> Duration {
        self.store().pd_client().store_estimated_wait(store_id)
    }

    fn cached_region(&self, region: (u64, u64, u64)) -> Option<RegionWithLeader> {
        let mut region = self
            .store()
            .pd_client()
            .cached_region(&tikv_client::tikv::new_region_ver_id(region.0, region.1, region.2))?;
        decode_region(keyspace_codec(self).ok()?.as_ref(), &mut region).ok()?;
        Some(region)
    }

    fn try_locate_key(&self, key: &[u8]) -> Option<RegionWithLeader> {
        let codec = keyspace_codec(self).ok()?;
        let key = codec.as_ref().map_or_else(|| key.to_vec(), |codec| codec.encode_key(key));
        let mut region = self.store().pd_client().cached_region_for_key(&key.into())?;
        decode_region(codec.as_ref(), &mut region).ok()?;
        Some(region)
    }

    fn locate_region_by_id_from_pd(
        &self,
        region_id: u64,
        kv_context: &tidb_kv::StatementKvContext,
    ) -> Result<RegionWithLeader, tikv_client::Error> {
        let pd = self.store().pd_client();
        let mut region =
            self.block_on_client(with_statement_kv_context(kv_context, pd.region_for_id_from_pd(region_id)))?;
        decode_region(keyspace_codec(self)?.as_ref(), &mut region)?;
        Ok(region)
    }

    fn backoff_lock_fast(
        &self,
        backoffer: &CopBackoffer,
        max_sleep_ms: u64,
        reason: String,
    ) -> Result<(), tikv_client::Error> {
        self.block_on_client(async {
            backoffer
                .lock()
                .await
                .backoff_with_max_sleep_txn_lock_fast(max_sleep_ms, reason)
                .await
                .map_err(tikv_client::Error::from)
        })
    }
}

/// Go `KeyLocation.Contains`: whether `key` is in `[start, end)`, an empty
/// end being unbounded.
fn location_contains(start: &[u8], end: &[u8], key: &[u8]) -> bool {
    key >= start && (end.is_empty() || key < end)
}

fn location_covers_logical_range(
    (physical_start, physical_end): (&[u8], &[u8]),
    range_start: &[u8],
    range_end: &[u8],
    prefix: Option<&[u8]>,
) -> bool {
    // A physical boundary outside this keyspace clips to its logical edge,
    // like ApiV2Codec::decode_range. The current region intersects the keyspace.
    let (start, end) = if let Some(prefix) = prefix {
        (
            physical_start.strip_prefix(prefix).unwrap_or_default(),
            physical_end.strip_prefix(prefix).unwrap_or_default(),
        )
    } else {
        (physical_start, physical_end)
    };
    location_contains(start, end, range_start)
        && (end.is_empty() || (!range_end.is_empty() && range_end <= end))
}

#[cfg(test)]
mod location_tests {
    use super::{location_contains, location_covers_logical_range};

    #[test]
    fn a_location_contains_its_half_open_range() {
        assert!(location_contains(b"b", b"d", b"b"));
        assert!(location_contains(b"b", b"d", b"c"));
        assert!(!location_contains(b"b", b"d", b"d"));
        assert!(!location_contains(b"b", b"d", b"a"));
        assert!(location_contains(b"b", b"", b"zz"));
    }

    #[test]
    fn logical_keyspace_coverage_matches_encoded_boundaries() {
        let codec = tikv_client::request::ApiV2Codec::new(tikv_client::request::KeyMode::Txn, 42)
            .unwrap();
        let prefix = codec.prefix();
        let regions = [
            (vec![], vec![]),
            (vec![10], vec![250, 250]),
            (prefix.to_vec(), codec.encode_key(b"m")),
            (codec.encode_key(b"m"), codec.encode_key(b"w")),
            (codec.encode_key(b"m"), codec.end_key().to_vec()),
        ];
        let keys: &[&[u8]] = &[b"", b"a", b"m", b"n", b"w", b"z"];
        for bounds in &regions {
            for &start in keys {
                for &end in keys.iter().filter(|&&end| end.is_empty() || start <= end) {
                    let (physical_start, physical_end) = codec.encode_range(start, end);
                    let encoded_coverage = location_contains(&bounds.0, &bounds.1, &physical_start)
                        && (bounds.1.is_empty() || physical_end <= bounds.1);
                    assert_eq!(
                        location_covers_logical_range((&bounds.0, &bounds.1), start, end, Some(&prefix)),
                        encoded_coverage,
                        "location {bounds:?} and range {start:?}..{end:?}",
                    );
                }
            }
        }
    }
}

/// [`NativeCopStore::locate`]'s walk over `bounds` with `lookup` locating
/// each key the current location does not cover; `None` when `lookup` has
/// no location for one.
fn locate_bounds<PdC: tikv_client::PdClient>(
    store: &TikvStore<PdC>,
    bounds: &[(&[u8], &[u8])],
    lookup: &mut dyn FnMut(&tikv_client::Key) -> Result<Option<RegionWithLeader>, tikv_client::Error>,
) -> Result<Option<Vec<RegionWithLeader>>, tikv_client::Error> {
    let codec = keyspace_codec(store)?;
    let prefix = codec.as_ref().map(tikv_client::request::ApiV2Codec::prefix);
    let prefix = prefix.as_ref().map(|prefix| prefix.as_slice());
    let mut regions: Vec<RegionWithLeader> = Vec::new();
    // The location in use (Go's `loc`), with its physical bounds.
    let mut current: Option<RegionWithLeader> = None;
    for &(start, end) in bounds {
        if current.as_ref().is_some_and(|loc| {
            location_covers_logical_range((&loc.region.start_key, &loc.region.end_key), start, end, prefix)
        }) {
            continue;
        }
        // Go `CodecPDClient`: TiDB sees logical boundaries, while
        // the native client's region cache retains physical keys.
        let (mut next, end) = if let Some(codec) = &codec {
            let (start, end) = codec.encode_range(start, end);
            (Cow::Owned(start), Cow::Owned(end))
        } else {
            (Cow::Borrowed(start), Cow::Borrowed(end))
        };
        loop {
            // Go `SplitKeyRangesByLocations`: a key the current
            // location contains stays with it, and only a key past it
            // is located again. Two locations therefore never overlap,
            // however the region cache changed between two lookups (a
            // split of the table being read).
            if let Some(loc) = current
                .as_ref()
                .filter(|loc| location_contains(&loc.region.start_key, &loc.region.end_key, &next))
            {
                let current_end = &loc.region.end_key;
                if current_end.is_empty()
                    || (!end.is_empty() && current_end.as_slice() >= end.as_ref())
                {
                    break;
                }
                next = Cow::Owned(current_end.clone());
                continue;
            }
            let lookup_key = tikv_client::Key::from(next.into_owned());
            let Some(mut region) = lookup(&lookup_key)? else {
                return Ok(None);
            };
            let located_from: &[u8] = (&lookup_key).into();
            // A location refreshed since the previous one was read may
            // begin before that one ends; it is used from this key on.
            if region.region.start_key.as_slice() < located_from
                && current
                    .as_ref()
                    .is_some_and(|loc| region.region.start_key < loc.region.end_key)
            {
                region.region.start_key.clear();
                region.region.start_key.extend_from_slice(located_from);
            }
            let loc = current.insert(region.clone());
            if regions.last().is_none_or(|last| last.region.id != region.region.id) {
                decode_region(codec.as_ref(), &mut region)?;
                regions.push(region);
            }
            let region_end = &loc.region.end_key;
            if region_end.is_empty() || (!end.is_empty() && region_end.as_slice() >= end.as_ref()) {
                break;
            }
            next = Cow::Owned(region_end.clone());
        }
    }
    Ok(Some(regions))
}
