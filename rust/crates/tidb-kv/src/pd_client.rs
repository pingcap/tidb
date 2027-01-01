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

//! The part of `github.com/tikv/pd/client`'s `pd.Client` that TiDB and BR
//! call, as a synchronous trait (Go's calls block their goroutine), and its
//! implementation by the TiKV store. Go's tests mock `pd.Client` the same way.

use std::sync::Arc;

use tidb_gocontext::Context;
use tidb_proto::{metapb, pdpb};
use tikv_client::GetRegionOp;

use crate::driver::gc::{AdvanceGcSafePointResult, AdvanceTxnSafePointResult};
use crate::driver::tikv_store::TikvStore;

/// Go `error` of a PD call: a gRPC status is a [`GrpcStatus`], an ended
/// context its `CtxError`.
pub type Error = Arc<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;

/// A gRPC failure, shown as grpc-go's `status.Error` shows it
/// (`rpc error: code = Unavailable desc = ...`): BR decides on retries by
/// the message text too.
#[derive(Debug, Clone)]
pub struct GrpcStatus(pub tonic::Status);

impl std::fmt::Display for GrpcStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&tikv_client::grpc_error_text(&self.0))
    }
}

impl std::error::Error for GrpcStatus {}

fn errorf(message: String) -> Error {
    Box::<dyn std::error::Error + Send + Sync>::from(message).into()
}

fn not_implemented(method: &str) -> Error {
    errorf(format!("{method} is not implemented by this PD client"))
}

/// Go `pd.Client`, the methods TiDB and BR use. A mock names the ones it
/// answers, as Go's embed a nil `pd.Client`.
pub trait PdClient: Send + Sync {
    /// Go `GetClusterID`.
    fn get_cluster_id(&self, _ctx: &Context) -> u64 {
        0
    }
    /// Go `GetAllStores(ctx)`, with `opt.WithExcludeTombstone()` when
    /// `exclude_tombstone`.
    ///
    /// # Errors
    /// PD's error.
    fn get_all_stores(&self, _ctx: &Context, _exclude_tombstone: bool) -> Result<Vec<metapb::Store>> {
        Err(not_implemented("GetAllStores"))
    }
    /// Go `GetStore`.
    ///
    /// # Errors
    /// PD's error, or an unknown store.
    fn get_store(&self, ctx: &Context, store_id: u64) -> Result<metapb::Store> {
        self.get_all_stores(ctx, false)?
            .into_iter()
            .find(|s| s.id == store_id)
            .ok_or_else(|| errorf(format!("invalid store ID {store_id}, not found")))
    }
    /// Go `GetTS`: the physical and logical parts.
    ///
    /// # Errors
    /// PD's error.
    fn get_ts(&self, _ctx: &Context) -> Result<(i64, i64)> {
        Err(not_implemented("GetTS"))
    }
    /// Go `UpdateGCSafePoint`: answers the new GC safe point.
    ///
    /// # Errors
    /// PD's error.
    fn update_gc_safe_point(&self, _ctx: &Context, _safe_point: u64) -> Result<u64> {
        Err(not_implemented("UpdateGCSafePoint"))
    }
    /// Go `UpdateServiceGCSafePoint`: answers the minimal service safe
    /// point.
    ///
    /// # Errors
    /// PD's error.
    fn update_service_gc_safe_point(&self, _ctx: &Context, _service_id: &str, _ttl: i64, _safe_point: u64)
        -> Result<u64> {
        Err(not_implemented("UpdateServiceGCSafePoint"))
    }
    /// Go `GetGCStatesClient(keyspaceID).GetGCState`'s `GCSafePoint`.
    ///
    /// # Errors
    /// PD's error.
    fn get_keyspace_gc_safe_point(&self, _ctx: &Context, _keyspace_id: u32) -> Result<u64> {
        Err(not_implemented("GetGCState"))
    }
    /// Go `GetGCStatesClient(keyspaceID).SetGCBarrier`: the barrier's ID,
    /// timestamp and TTL.
    ///
    /// # Errors
    /// PD's error.
    fn set_gc_barrier(
        &self,
        _ctx: &Context,
        _keyspace_id: u32,
        _barrier_id: &str,
        _barrier_ts: u64,
        _ttl: std::time::Duration,
    ) -> Result<(String, u64, std::time::Duration)> {
        Err(not_implemented("SetGCBarrier"))
    }
    /// Go `GetGCStatesClient(keyspaceID).DeleteGCBarrier`.
    ///
    /// # Errors
    /// PD's error.
    fn delete_gc_barrier(&self, _ctx: &Context, _keyspace_id: u32, _barrier_id: &str) -> Result<()> {
        Err(not_implemented("DeleteGCBarrier"))
    }
    /// Go `GetGCInternalController(keyspaceID).AdvanceTxnSafePoint`.
    ///
    /// # Errors
    /// PD's error.
    fn advance_txn_safe_point(
        &self,
        _ctx: &Context,
        _keyspace_id: u32,
        _target: u64,
    ) -> Result<AdvanceTxnSafePointResult> {
        Err(not_implemented("AdvanceTxnSafePoint"))
    }
    /// Go `GetGCInternalController(keyspaceID).AdvanceGCSafePoint`.
    ///
    /// # Errors
    /// PD's error.
    fn advance_gc_safe_point(
        &self,
        _ctx: &Context,
        _keyspace_id: u32,
        _target: u64,
    ) -> Result<AdvanceGcSafePointResult> {
        Err(not_implemented("AdvanceGCSafePoint"))
    }
    /// Go `GetAllKeyspaces(ctx, startID, limit)`.
    ///
    /// # Errors
    /// PD's error.
    fn get_all_keyspaces(
        &self,
        _ctx: &Context,
        _start_id: u32,
        _limit: u32,
    ) -> Result<Vec<tikv_client::proto::keyspacepb::KeyspaceMeta>> {
        Err(not_implemented("GetAllKeyspaces"))
    }
    /// Go `LoadKeyspace`.
    ///
    /// # Errors
    /// PD's error, or an unknown keyspace.
    fn load_keyspace(&self, _ctx: &Context, _name: &str) -> Result<tikv_client::proto::keyspacepb::KeyspaceMeta> {
        Err(not_implemented("LoadKeyspace"))
    }
    /// Go `GetRegion(key)` from PD, with its pending and down peers; `None`
    /// for no region.
    ///
    /// # Errors
    /// PD's error.
    fn get_region(&self, _ctx: &Context, _key: &[u8]) -> Result<Option<Region>> {
        Err(not_implemented("GetRegion"))
    }
    /// Go `GetRegionByID` from PD.
    ///
    /// # Errors
    /// PD's error.
    fn get_region_by_id(&self, _ctx: &Context, _region_id: u64) -> Result<Option<Region>> {
        Err(not_implemented("GetRegionByID"))
    }
    /// Go `ScanRegions(key, endKey, limit)`.
    ///
    /// # Errors
    /// PD's error.
    fn scan_regions(&self, _ctx: &Context, _key: &[u8], _end_key: &[u8], _limit: usize) -> Result<Vec<Region>> {
        Err(not_implemented("ScanRegions"))
    }
    /// Go `BatchScanRegions(keyRanges, limit, opts...)`; a zero `limit` is
    /// Go's unlimited `-1`.
    ///
    /// # Errors
    /// PD's error.
    fn batch_scan_regions(
        &self,
        _ctx: &Context,
        _key_ranges: &[pdpb::KeyRange],
        _limit: usize,
        _opts: GetRegionOp,
    ) -> Result<Vec<Region>> {
        Err(not_implemented("BatchScanRegions"))
    }
    /// Go `ScatterRegions(regionIDs, opt.WithSkipStoreLimit())`.
    ///
    /// # Errors
    /// PD's error.
    fn scatter_regions(&self, _ctx: &Context, _region_ids: &[u64]) -> Result<pdpb::ScatterRegionResponse> {
        Err(not_implemented("ScatterRegions"))
    }
    /// Go `ScatterRegion(regionID)`: the legacy one-region scatter.
    ///
    /// # Errors
    /// PD's error.
    fn scatter_region(&self, _ctx: &Context, _region_id: u64) -> Result<()> {
        Err(not_implemented("ScatterRegion"))
    }
    /// Go `GetOperator(regionID)`.
    ///
    /// # Errors
    /// PD's error.
    fn get_operator(&self, _ctx: &Context, _region_id: u64) -> Result<pdpb::GetOperatorResponse> {
        Err(not_implemented("GetOperator"))
    }
}

/// Go `pd.Region`: a region PD reports, with its leader and the peers that
/// are pending or down.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Region {
    /// Go `Meta`.
    pub meta: metapb::Region,
    /// Go `Leader`.
    pub leader: Option<metapb::Peer>,
    /// Go `PendingPeers`.
    pub pending_peers: Vec<metapb::Peer>,
    /// Go `DownPeers`.
    pub down_peers: Vec<metapb::Peer>,
}

impl From<tikv_client::RegionWithLeader> for Region {
    fn from(r: tikv_client::RegionWithLeader) -> Self {
        let r = r.into_data();
        Self {
            meta: r.region,
            leader: r.leader,
            pending_peers: r.pending_peers,
            down_peers: r.down_peers.into_iter().filter_map(|p| p.peer).collect(),
        }
    }
}

/// A `tikv_client` error as Go's PD client answers it. A gRPC failure keeps
/// its `tonic::Status` as the cause, so Go's `status.Code(err)` checks see it.
pub fn from_client_error(err: tikv_client::Error) -> Error {
    match err {
        tikv_client::Error::GrpcAPI(status) => Arc::new(GrpcStatus(status)),
        err => Arc::new(err),
    }
}

/// Go `tikvStore.GetPDClient()`: the store answers for its PD client.
impl<S: tikv_client::PdClient> TikvStore<S> {
    /// A call on the PD client that ends with `ctx`.
    fn pd_call<T: Send>(
        &self,
        ctx: &Context,
        call: impl std::future::Future<Output = tikv_client::Result<T>> + Send,
    ) -> Result<T> {
        self.block_on(ctx.under(call)).map_err(|ended| Arc::new(ended) as Error)?.map_err(from_client_error)
    }
}

impl<S: tikv_client::PdClient> PdClient for TikvStore<S> {
    fn get_cluster_id(&self, _: &Context) -> u64 {
        self.cluster_id()
    }

    fn get_all_stores(&self, _: &Context, exclude_tombstone: bool) -> Result<Vec<metapb::Store>> {
        TikvStore::get_all_stores(self, exclude_tombstone).map_err(from_client_error)
    }

    fn get_ts(&self, ctx: &Context) -> Result<(i64, i64)> {
        let pd = self.store().pd_client();
        let ts = self.pd_call(ctx, pd.get_timestamp())?;
        Ok((ts.physical, ts.logical))
    }

    fn update_gc_safe_point(&self, ctx: &Context, safe_point: u64) -> Result<u64> {
        self.pd_call(ctx, self.store().pd_client().update_safepoint_value(safe_point))
    }

    fn update_service_gc_safe_point(
        &self,
        ctx: &Context,
        service_id: &str,
        ttl: i64,
        safe_point: u64,
    ) -> Result<u64> {
        self.pd_call(ctx, self.store().pd_client().update_service_gc_safe_point(service_id, ttl, safe_point))
    }

    /// The store's PD client is bound to the store's keyspace, the one Go's
    /// `gc.NewManager` passes (`storage.GetCodec().GetKeyspaceID()`).
    fn get_keyspace_gc_safe_point(&self, ctx: &Context, _keyspace_id: u32) -> Result<u64> {
        Ok(self.pd_call(ctx, self.store().pd_client().get_gc_state())?.gc_safe_point)
    }

    fn set_gc_barrier(
        &self,
        ctx: &Context,
        keyspace_id: u32,
        barrier_id: &str,
        barrier_ts: u64,
        ttl: std::time::Duration,
    ) -> Result<(String, u64, std::time::Duration)> {
        let pd = self.store().pd_client();
        let info = self.pd_call(ctx, pd.set_keyspace_gc_barrier(keyspace_id, barrier_id, barrier_ts, ttl))?;
        Ok((info.barrier_id, info.barrier_ts, std::time::Duration::from_secs(info.ttl_seconds.max(0) as u64)))
    }

    fn delete_gc_barrier(&self, ctx: &Context, keyspace_id: u32, barrier_id: &str) -> Result<()> {
        self.pd_call(ctx, self.store().pd_client().delete_keyspace_gc_barrier(keyspace_id, barrier_id))
    }

    fn advance_txn_safe_point(
        &self,
        ctx: &Context,
        _keyspace_id: u32,
        target: u64,
    ) -> Result<AdvanceTxnSafePointResult> {
        let advanced = self.pd_call(ctx, self.store().pd_client().advance_transaction_safe_point(target))?;
        Ok(AdvanceTxnSafePointResult {
            old_txn_safe_point: advanced.old_txn_safe_point,
            target,
            new_txn_safe_point: advanced.new_txn_safe_point,
            blocker_description: advanced.blocker_description,
        })
    }

    fn advance_gc_safe_point(
        &self,
        ctx: &Context,
        _keyspace_id: u32,
        target: u64,
    ) -> Result<AdvanceGcSafePointResult> {
        let advanced = self.pd_call(ctx, self.store().pd_client().advance_gc_safe_point(target))?;
        Ok(AdvanceGcSafePointResult {
            old_gc_safe_point: advanced.old_gc_safe_point,
            target,
            new_gc_safe_point: advanced.new_gc_safe_point,
        })
    }

    fn get_all_keyspaces(
        &self,
        ctx: &Context,
        start_id: u32,
        limit: u32,
    ) -> Result<Vec<tikv_client::proto::keyspacepb::KeyspaceMeta>> {
        self.pd_call(ctx, self.store().pd_client().get_all_keyspaces(start_id, limit))
    }

    fn load_keyspace(&self, ctx: &Context, name: &str) -> Result<tikv_client::proto::keyspacepb::KeyspaceMeta> {
        let pd = self.store().pd_client();
        self.pd_call(ctx, tikv_client::PdClient::load_keyspace(pd.as_ref(), name))
    }

    fn get_store(&self, ctx: &Context, store_id: u64) -> Result<metapb::Store> {
        self.pd_call(ctx, self.store().pd_client().pd_get_store(store_id))?
            .ok_or_else(|| errorf(format!("invalid store ID {store_id}, not found")))
    }

    fn get_region(&self, ctx: &Context, key: &[u8]) -> Result<Option<Region>> {
        Ok(self.pd_call(ctx, self.store().pd_client().pd_get_region(key.to_vec()))?.map(Region::from))
    }

    fn get_region_by_id(&self, ctx: &Context, region_id: u64) -> Result<Option<Region>> {
        Ok(self.pd_call(ctx, self.store().pd_client().pd_get_region_by_id(region_id))?.map(Region::from))
    }

    fn scan_regions(&self, ctx: &Context, key: &[u8], end_key: &[u8], limit: usize) -> Result<Vec<Region>> {
        let regions = self.pd_call(ctx, self.store().pd_client().pd_scan_regions(key.to_vec(), end_key.to_vec(), limit))?;
        Ok(regions.into_iter().map(Region::from).collect())
    }

    fn batch_scan_regions(
        &self,
        ctx: &Context,
        key_ranges: &[pdpb::KeyRange],
        limit: usize,
        opts: GetRegionOp,
    ) -> Result<Vec<Region>> {
        let regions = self.pd_call(ctx, self.store().pd_client().pd_batch_scan_regions(key_ranges.to_vec(), limit, opts))?;
        Ok(regions.into_iter().map(Region::from).collect())
    }

    fn scatter_regions(&self, ctx: &Context, region_ids: &[u64]) -> Result<pdpb::ScatterRegionResponse> {
        self.pd_call(ctx, self.store().pd_client().pd_scatter_regions_skip_store_limit(region_ids.to_vec()))
    }

    fn scatter_region(&self, ctx: &Context, region_id: u64) -> Result<()> {
        self.pd_call(ctx, self.store().pd_client().pd_scatter_region(region_id)).map(drop)
    }

    fn get_operator(&self, ctx: &Context, region_id: u64) -> Result<pdpb::GetOperatorResponse> {
        self.pd_call(ctx, self.store().pd_client().get_operator(region_id))
    }
}

/// client-go `CodecPDClient`: a PD client whose region calls take and answer
/// the store's own keys, without the encoding and the keyspace prefix PD
/// holds them with. The other calls are the client's.
pub struct CodecPdClient {
    client: Arc<dyn PdClient>,
    codec: tikv_client::request::Keyspace,
}

impl CodecPdClient {
    /// client-go `NewCodecPDClient` / `NewCodecPDClientWithKeyspace`.
    #[must_use]
    pub fn new(client: Arc<dyn PdClient>, codec: tikv_client::request::Keyspace) -> Self {
        Self { client, codec }
    }

    /// client-go `processRegionResult`.
    fn process_region_result(&self, region: Option<Region>) -> Result<Option<Region>> {
        region.map(|region| self.decode_region_key(region)).transpose()
    }

    /// client-go `decodeRegionKeyInPlace`.
    fn decode_region_key(&self, mut region: Region) -> Result<Region> {
        (region.meta.start_key, region.meta.end_key) = self
            .codec
            .decode_region_range(&region.meta.start_key, &region.meta.end_key)
            .map_err(from_client_error)?;
        Ok(region)
    }

    fn decode_regions(&self, regions: Vec<Region>) -> Result<Vec<Region>> {
        regions.into_iter().map(|region| self.decode_region_key(region)).collect()
    }
}

impl PdClient for CodecPdClient {
    fn get_region(&self, ctx: &Context, key: &[u8]) -> Result<Option<Region>> {
        self.process_region_result(self.client.get_region(ctx, &self.codec.encode_region_range(key, &[]).0)?)
    }

    fn get_region_by_id(&self, ctx: &Context, region_id: u64) -> Result<Option<Region>> {
        self.process_region_result(self.client.get_region_by_id(ctx, region_id)?)
    }

    fn scan_regions(&self, ctx: &Context, key: &[u8], end_key: &[u8], limit: usize) -> Result<Vec<Region>> {
        let (key, end_key) = self.codec.encode_region_range(key, end_key);
        self.decode_regions(self.client.scan_regions(ctx, &key, &end_key, limit)?)
    }

    fn batch_scan_regions(
        &self,
        ctx: &Context,
        key_ranges: &[pdpb::KeyRange],
        limit: usize,
        opts: GetRegionOp,
    ) -> Result<Vec<Region>> {
        let encoded_ranges = key_ranges
            .iter()
            .map(|range| {
                let (start_key, end_key) = self.codec.encode_region_range(&range.start_key, &range.end_key);
                pdpb::KeyRange { start_key, end_key }
            })
            .collect::<Vec<_>>();
        self.decode_regions(self.client.batch_scan_regions(ctx, &encoded_ranges, limit, opts)?)
    }

    fn get_cluster_id(&self, ctx: &Context) -> u64 {
        self.client.get_cluster_id(ctx)
    }

    fn get_all_stores(&self, ctx: &Context, exclude_tombstone: bool) -> Result<Vec<metapb::Store>> {
        self.client.get_all_stores(ctx, exclude_tombstone)
    }

    fn get_store(&self, ctx: &Context, store_id: u64) -> Result<metapb::Store> {
        self.client.get_store(ctx, store_id)
    }

    fn get_ts(&self, ctx: &Context) -> Result<(i64, i64)> {
        self.client.get_ts(ctx)
    }

    fn update_gc_safe_point(&self, ctx: &Context, safe_point: u64) -> Result<u64> {
        self.client.update_gc_safe_point(ctx, safe_point)
    }

    fn update_service_gc_safe_point(&self, ctx: &Context, service_id: &str, ttl: i64, safe_point: u64) -> Result<u64> {
        self.client.update_service_gc_safe_point(ctx, service_id, ttl, safe_point)
    }

    fn get_keyspace_gc_safe_point(&self, ctx: &Context, keyspace_id: u32) -> Result<u64> {
        self.client.get_keyspace_gc_safe_point(ctx, keyspace_id)
    }

    fn set_gc_barrier(
        &self,
        ctx: &Context,
        keyspace_id: u32,
        barrier_id: &str,
        barrier_ts: u64,
        ttl: std::time::Duration,
    ) -> Result<(String, u64, std::time::Duration)> {
        self.client.set_gc_barrier(ctx, keyspace_id, barrier_id, barrier_ts, ttl)
    }

    fn delete_gc_barrier(&self, ctx: &Context, keyspace_id: u32, barrier_id: &str) -> Result<()> {
        self.client.delete_gc_barrier(ctx, keyspace_id, barrier_id)
    }

    fn advance_txn_safe_point(
        &self,
        ctx: &Context,
        keyspace_id: u32,
        target: u64,
    ) -> Result<AdvanceTxnSafePointResult> {
        self.client.advance_txn_safe_point(ctx, keyspace_id, target)
    }

    fn advance_gc_safe_point(&self, ctx: &Context, keyspace_id: u32, target: u64) -> Result<AdvanceGcSafePointResult> {
        self.client.advance_gc_safe_point(ctx, keyspace_id, target)
    }

    fn get_all_keyspaces(
        &self,
        ctx: &Context,
        start_id: u32,
        limit: u32,
    ) -> Result<Vec<tikv_client::proto::keyspacepb::KeyspaceMeta>> {
        self.client.get_all_keyspaces(ctx, start_id, limit)
    }

    fn load_keyspace(&self, ctx: &Context, name: &str) -> Result<tikv_client::proto::keyspacepb::KeyspaceMeta> {
        self.client.load_keyspace(ctx, name)
    }

    fn scatter_regions(&self, ctx: &Context, region_ids: &[u64]) -> Result<pdpb::ScatterRegionResponse> {
        self.client.scatter_regions(ctx, region_ids)
    }

    fn scatter_region(&self, ctx: &Context, region_id: u64) -> Result<()> {
        self.client.scatter_region(ctx, region_id)
    }

    fn get_operator(&self, ctx: &Context, region_id: u64) -> Result<pdpb::GetOperatorResponse> {
        self.client.get_operator(ctx, region_id)
    }
}
