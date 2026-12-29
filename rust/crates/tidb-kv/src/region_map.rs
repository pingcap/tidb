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

//! The store's REGIONS as SQL reaches them: [`RegionStore`] is Go's
//! `kv.SplittableStore` plus the region-cache and PD reads `SHOW TABLE ...
//! REGIONS` and `TABLESAMPLE REGIONS()` make; a cluster node supplies one
//! over its real store. [`RegionMap`] is the in-process store's own regions.
//!
//! The keyspace starts as one region `["", "")`. A split key strictly inside
//! a region splits it in two; a key that is already a region's start key
//! splits nothing -- which is why `SPLIT TABLE` over a range split before
//! answers a smaller `TOTAL_SPLIT_REGION` the second time. Region boundaries
//! are store metadata, not transactional data, so every catalog snapshot
//! shares one map.

use std::collections::BTreeMap;
use std::sync::Arc;

/// One region as the store reports it, for `SHOW TABLE ... REGIONS`: Go
/// `regionMeta` (client-go `Region.GetMeta()`, its leader, PD's statistics
/// and whether PD is scattering it).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RegionMeta {
    /// `metapb.Region.Id`.
    pub id: u64,
    /// `GetLeaderPeerID`.
    pub peer_id: u64,
    /// `GetLeaderStoreID`.
    pub store_id: u64,
    /// Every peer's id, in `metapb.Region.Peers` order.
    pub peers: Vec<u64>,
    /// `metapb.Region.StartKey`, the region's own (unclipped) bound.
    pub start_key: Vec<u8>,
    /// `metapb.Region.EndKey`; empty for the last region.
    pub end_key: Vec<u8>,
    /// `CheckRegionInScattering`.
    pub scattering: bool,
    /// PD's `RegionInfo.WrittenBytes` (0 without PD, as Go's `getRegionInfo`).
    pub written_bytes: u64,
    /// PD's `RegionInfo.ReadBytes`.
    pub read_bytes: u64,
    /// PD's `RegionInfo.ApproximateSize`.
    pub approximate_size: i64,
    /// PD's `RegionInfo.ApproximateKeys`.
    pub approximate_keys: i64,
}

/// PD's `metapb.Peer` as the status port prints it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PdPeer {
    /// `Peer.Id`.
    pub id: u64,
    /// `Peer.StoreId`.
    pub store_id: u64,
    /// `Peer.Role` (`metapb.PeerRole`).
    pub role: i32,
    /// `Peer.IsWitness`.
    pub is_witness: bool,
}

/// PD's view of one region: `pd.Region` (`Meta` and `Leader`), as client-go
/// `GetRegionByID` / `BatchScanRegions` answer it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PdRegion {
    /// `Meta.Id`.
    pub id: u64,
    /// `Meta.StartKey`, decoded.
    pub start_key: Vec<u8>,
    /// `Meta.EndKey`, decoded.
    pub end_key: Vec<u8>,
    /// `Leader`.
    pub leader: Option<PdPeer>,
    /// `Meta.Peers`.
    pub peers: Vec<PdPeer>,
    /// `Meta.RegionEpoch` as `(ConfVer, Version)`.
    pub region_epoch: Option<(u64, u64)>,
}

/// client-go `metapb.Store` as the DDL reads PD's store list: its id and
/// labels, in PD metadata order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PdStoreMeta {
    /// `Store.Id`.
    pub id: u64,
    /// `Store.Labels` as `(Key, Value)`.
    pub labels: Vec<(String, String)>,
}

/// Go `kv.SplittableStore` with the reads `SHOW TABLE ... REGIONS` and
/// `TABLESAMPLE REGIONS()` make of the store's region cache and PD.
pub trait RegionStore: Send + Sync + std::fmt::Debug {
    /// The store codec's keyspace for PD rules and affinity groups.
    fn keyspace(&self) -> tikv_client::request::Keyspace {
        tikv_client::request::Keyspace::Disable
    }

    /// Go `GetStore().GetCodec().GetKeyspaceMeta()`; `None` for a store
    /// without a keyspace.
    fn keyspace_meta(&self) -> Option<&tikv_client::proto::keyspacepb::KeyspaceMeta> {
        None
    }

    /// Go's `store.(regionCacheStore)`: `None` for a store without a region
    /// cache.
    fn region_cache_store(&self) -> Option<&dyn crate::driver::tikv_store::RegionCacheStore> {
        None
    }

    /// client-go `SplitRegions(keys, scatter, tableID)`: the ids of the
    /// regions the split produced -- one per region it created, as client-go
    /// drops each response's last region -- and the error that stopped it
    /// part way, if any. It ends with `ctx`.
    fn split_regions(
        &self,
        ctx: &tidb_gocontext::Context,
        keys: Vec<Vec<u8>>,
        scatter: bool,
        table_id: Option<i64>,
    ) -> (Vec<u64>, Option<String>);

    /// client-go `WaitScatterRegionFinish` with a backoff budget in
    /// milliseconds, ending with `ctx`.
    fn wait_scatter_region_finish(
        &self,
        ctx: &tidb_gocontext::Context,
        region_id: u64,
        backoff_ms: i64,
    ) -> Result<(), String>;

    /// client-go `CheckRegionInScattering`.
    fn check_region_in_scattering(&self, region_id: u64) -> Result<bool, String>;

    /// client-go `RegionCache.LoadRegionsInKeyRange(start, end)` with Go
    /// `getRegionInfo`'s PD statistics: every region overlapping
    /// `[start, end)` with its own bounds, in key order. An empty `end` is
    /// the keyspace's end.
    fn load_regions_in_key_range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Vec<RegionMeta>, String>;

    /// client-go `RegionCache.BatchLoadRegionsWithKeyRange(bo, start, end,
    /// limit)`: the `[start, end)` bounds of at most `limit` consecutive
    /// regions from the one holding `start`, in key order. A store without
    /// a PD region cache answers its own regions.
    fn batch_load_regions_with_key_range(
        &self,
        start: &[u8],
        end: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let mut regions = self.load_regions_in_key_range(start, end)?;
        regions.truncate(limit);
        Ok(regions.into_iter().map(|region| (region.start_key, region.end_key)).collect())
    }

    /// Go `helper.Storage.GetPDHTTPClient()`: the store's PD HTTP client,
    /// `None` for a store without PD (the in-process store), on which Go's
    /// `helper.TryGetPDHTTPClient` fails `pd http client unavailable`.
    fn pd_http_client(&self) -> Option<tikv_client::pd_http::Client> {
        None
    }

    /// Go `w.store.(kv.StorageWithPD)` with a PD client: the keyspace its
    /// GC states client is scoped to (`GetCodec().GetKeyspaceID()`), `None`
    /// for a store without PD, which sets no GC barrier.
    fn gc_states_keyspace_id(&self) -> Option<u32> {
        None
    }

    /// Go `GetPDClient().GetGCStatesClient(keyspaceID).SetGCBarrier`.
    fn set_gc_barrier(
        &self,
        _keyspace_id: u32,
        _barrier_id: &str,
        _barrier_ts: u64,
        _ttl: std::time::Duration,
    ) -> Result<(), String> {
        Err("pd client unavailable".to_owned())
    }

    /// Go `GetPDClient().GetGCStatesClient(keyspaceID).DeleteGCBarrier`.
    fn delete_gc_barrier(&self, _keyspace_id: u32, _barrier_id: &str) -> Result<(), String> {
        Err("pd client unavailable".to_owned())
    }

    /// client-go `RegionCache.LocateRegionByID`: the region's decoded
    /// `[start, end)` key bounds. Only Go's PD-backed retrievers ask, after
    /// [`Self::pd_http_client`] answered a client, so a store without PD has
    /// no region cache to ask.
    fn locate_region_by_id(&self, region_id: u64) -> Result<(Vec<u8>, Vec<u8>), String> {
        Err(format!(
            "region cache unavailable: cannot locate region {region_id}"
        ))
    }

    /// client-go `RegionCache.GetStoresByType(tikvrpc.TiKV)`'s length, as
    /// the TTL worker sizes its scan split and running-task limit with it;
    /// `None` for a store that is not a `tikv.Storage` (Go's failed type
    /// assertion), such as the in-process region map.
    fn tikv_store_count(&self) -> Option<usize> {
        None
    }

    /// client-go `RegionCache.PDClient().GetRegionByID(id)`: the region's
    /// meta and leader. Only asked of a store whose
    /// [`Self::tikv_store_count`] answered.
    fn pd_region_by_id(&self, region_id: u64) -> Result<PdRegion, String> {
        Err(format!("region cache unavailable: cannot get region {region_id}"))
    }

    /// Go `kv.EtcdBackend.GetPDAddrs`: the PD addresses the store was opened
    /// with; Go's `not implemented` for a store that is no etcd backend.
    fn get_pd_addrs(&self) -> Result<Vec<String>, String> {
        Err("not implemented".to_owned())
    }

    /// client-go `pdClient.GetAllStores()`: every store PD knows. Only asked
    /// of a store whose [`Self::tikv_store_count`] answered.
    fn pd_get_all_stores(&self) -> Result<Vec<PdStoreMeta>, String> {
        Err("region cache unavailable".to_owned())
    }

    /// client-go `pdClient.BatchScanRegions([{start, end}], -1,
    /// opt.WithAllowFollowerHandle())` asked of PD itself: every region of
    /// `[start, end)` with its meta, as PD has it now.
    fn pd_batch_scan_regions(&self, start: &[u8], end: &[u8]) -> Result<Vec<PdRegion>, String> {
        let _ = (start, end);
        Err("region cache unavailable".to_owned())
    }

    /// client-go `pdClient.BatchScanRegions([{start, end}], -1)`: every
    /// region of `[start, end)` with its meta and leader.
    fn pd_scan_regions(&self, start: &[u8], end: &[u8]) -> Result<Vec<PdRegion>, String> {
        let _ = (start, end);
        Err("region cache unavailable".to_owned())
    }

    /// Go `ddl.flashbackToVersion` over `ddlutil.SendPrepareFlashbackToVersionRPC`:
    /// every region of `[start_key, end_key)` is locked for a flashback to
    /// `flashback_ts` by `concurrency` range tasks; the regions prepared are
    /// added to `total_regions`.
    fn prepare_flashback_to_version(
        &self,
        flashback_ts: u64,
        start_ts: u64,
        start_key: &[u8],
        end_key: &[u8],
        concurrency: usize,
        total_regions: &std::sync::Arc<std::sync::atomic::AtomicU64>,
    ) -> Result<(), String> {
        let _ = (flashback_ts, start_ts, start_key, end_key, concurrency, total_regions);
        Err("region cache unavailable".to_owned())
    }

    /// Go `ddl.flashbackToVersion` over `ddlutil.SendFlashbackToVersionRPC`:
    /// every region of `[start_key, end_key)` is flashed back to
    /// `flashback_ts`, committed at `commit_ts`; the regions done
    /// are added to `completed_regions`, which the log counts against
    /// `total_regions`.
    fn flashback_to_version(
        &self,
        flashback_ts: u64,
        start_ts: u64,
        commit_ts: u64,
        start_key: &[u8],
        end_key: &[u8],
        concurrency: usize,
        completed_regions: &std::sync::Arc<std::sync::atomic::AtomicU64>,
        total_regions: u64,
    ) -> Result<(), String> {
        let _ = (flashback_ts, start_ts, commit_ts, start_key, end_key, concurrency, completed_regions, total_regions);
        Err("region cache unavailable".to_owned())
    }

    /// TiDB `helper.GetMvccByEncodedKey`: TiKV's MVCC record of one
    /// encoded key, from the region holding it.
    fn mvcc_get_by_key(
        &self,
        encoded_key: &[u8],
    ) -> Result<tikv_client::proto::kvrpcpb::MvccGetByKeyResponse, String> {
        let _ = encoded_key;
        Err("region cache unavailable".to_owned())
    }

    /// TiDB `helper.GetMvccByStartTs`: the first key of `[start_key,
    /// end_key)` the transaction `start_ts` wrote, with its region and MVCC
    /// record, region by region; `None` when it wrote none there.
    #[allow(clippy::type_complexity)]
    fn mvcc_get_by_start_ts(
        &self,
        start_ts: u64,
        start_key: &[u8],
        end_key: &[u8],
    ) -> Result<Option<(Vec<u8>, u64, tikv_client::proto::kvrpcpb::MvccGetByKeyResponse)>, String> {
        let _ = (start_ts, start_key, end_key);
        Err("region cache unavailable".to_owned())
    }

    /// client-go `RegionCache.LocateKey(bo, key)`'s region id (TiDB
    /// `TikvHandlerTool.GetRegionIDByKey`).
    fn region_id_by_key(&self, key: &[u8]) -> Result<u64, String> {
        let _ = key;
        Err("region cache unavailable".to_owned())
    }

    /// client-go `RegionCache.LocateKeyRange(bo, start, end)`: the `[start,
    /// end)` bounds of each region covering the range, in key order. Only
    /// asked of a store whose [`Self::tikv_store_count`] answered.
    fn locate_key_range(&self, start: &[u8], end: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let _ = (start, end);
        Err("region cache unavailable".to_owned())
    }
}

/// The regions overlapping `[start, end)`, clipped to it, as Go
/// `splitIntoMultiRanges` clips the loaded regions.
#[must_use]
pub fn clip_regions(regions: &[RegionMeta], start: &[u8], end: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    regions
        .iter()
        .map(|region| {
            let low = if region.start_key.as_slice() > start {
                region.start_key.clone()
            } else {
                start.to_vec()
            };
            let high = if !region.end_key.is_empty()
                && (end.is_empty() || region.end_key.as_slice() < end)
            {
                region.end_key.clone()
            } else {
                end.to_vec()
            };
            (low, high)
        })
        .collect()
}

/// The store's regions as a statement context holds them; a context with no
/// store behind it gets one in-process region map.
#[derive(Clone, Debug)]
pub struct StoreRegions(pub Arc<dyn RegionStore>);

impl Default for StoreRegions {
    fn default() -> Self {
        Self(Arc::new(LocalRegionStore::default()))
    }
}

/// The in-process store's [`RegionStore`]: a [`RegionMap`] that splits at
/// once and never scatters (unistore's mock PD answers every operator query
/// with SUCCESS).
#[derive(Debug, Default)]
pub struct LocalRegionStore(tidb_goruntime::sync::RwLock<RegionMap>);

impl RegionStore for LocalRegionStore {
    fn split_regions(
        &self,
        _ctx: &tidb_gocontext::Context,
        keys: Vec<Vec<u8>>,
        _scatter: bool,
        _table_id: Option<i64>,
    ) -> (Vec<u64>, Option<String>) {
        let ids = self
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .split(keys);
        (ids, None)
    }

    fn wait_scatter_region_finish(&self, _ctx: &tidb_gocontext::Context, _region_id: u64, _backoff_ms: i64) -> Result<(), String> {
        Ok(())
    }

    fn check_region_in_scattering(&self, _region_id: u64) -> Result<bool, String> {
        Ok(false)
    }

    fn load_regions_in_key_range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Vec<RegionMeta>, String> {
        Ok(self
            .0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .regions_in(start, end))
    }
}

/// The mock cluster's bootstrap: one store, one region, one peer
/// (`BootstrapWithSingleStore`), then ids from 4 upward.
const BOOTSTRAP_STORE_ID: u64 = 1;
/// The first region of a new cluster.
pub const BOOTSTRAP_REGION_ID: u64 = 2;
/// That region's only peer.
pub const BOOTSTRAP_PEER_ID: u64 = 3;
const FIRST_SPLIT_ID: u64 = 4;

/// The start keys of every region but the first (whose start is `""`), with
/// the ids each was created under.
#[derive(Debug)]
pub struct RegionMap {
    /// Start key -> (region id, peer id).
    starts: BTreeMap<Vec<u8>, (u64, u64)>,
    /// The next id the cluster hands out: a split spends one for the new
    /// region and one for its peer, as `Cluster.AllocID` does.
    next_id: u64,
}

impl Default for RegionMap {
    fn default() -> Self {
        Self {
            starts: BTreeMap::new(),
            next_id: FIRST_SPLIT_ID,
        }
    }
}

impl RegionMap {
    /// client-go `SplitRegions` over the mock store: each distinct key that
    /// falls strictly inside a region creates one region. Returns the new
    /// regions' ids.
    ///
    /// The store cuts the keys in ascending order whatever order the caller
    /// built them in, so the ids a batch is given follow key order.
    pub fn split<I>(&mut self, keys: I) -> Vec<u64>
    where
        I: IntoIterator<Item = Vec<u8>>,
    {
        let mut keys: Vec<Vec<u8>> = keys.into_iter().filter(|key| !key.is_empty()).collect();
        keys.sort();
        keys.dedup();
        let mut created = Vec::new();
        for key in keys {
            if self.starts.contains_key(&key) {
                continue;
            }
            self.starts.insert(key, (self.next_id, self.next_id + 1));
            created.push(self.next_id);
            self.next_id += 2;
        }
        created
    }

    /// client-go `RegionCache.LoadRegionsInKeyRange(start, end)`: every region
    /// overlapping `[start, end)`, with its own bounds, in key order. An empty
    /// `end` is the keyspace's end.
    #[must_use]
    pub fn regions_in(&self, start: &[u8], end: &[u8]) -> Vec<RegionMeta> {
        let mut bounds: Vec<(&[u8], u64, u64)> = Vec::new();
        bounds.push((&[], BOOTSTRAP_REGION_ID, BOOTSTRAP_PEER_ID));
        bounds.extend(
            self.starts
                .iter()
                .map(|(key, (id, peer))| (key.as_slice(), *id, *peer)),
        );
        let mut regions = Vec::new();
        for (index, (low, id, peer)) in bounds.iter().enumerate() {
            let high = bounds.get(index + 1).map_or(&[][..], |next| next.0);
            // The region ends at or before the interval starts.
            if !high.is_empty() && high <= start {
                continue;
            }
            // The region starts at or after the interval ends.
            if !end.is_empty() && *low >= end {
                break;
            }
            regions.push(RegionMeta {
                id: *id,
                peer_id: *peer,
                store_id: BOOTSTRAP_STORE_ID,
                peers: vec![*peer],
                start_key: low.to_vec(),
                end_key: high.to_vec(),
                ..RegionMeta::default()
            });
        }
        regions
    }

    /// client-go `RegionCache.LoadRegionsInKeyRange` clipped to
    /// `[start, end)`, as `splitIntoMultiRanges` clips it: one range per
    /// region overlapping the interval, in key order. An empty `end` is the
    /// keyspace's end.
    #[must_use]
    pub fn ranges_in(&self, start: &[u8], end: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut bounds = vec![start.to_vec()];
        bounds.extend(
            self.starts
                .range::<[u8], _>((std::ops::Bound::Excluded(start), std::ops::Bound::Unbounded))
                .map(|(key, _)| key)
                .take_while(|key| end.is_empty() || key.as_slice() < end)
                .cloned(),
        );
        let mut ranges = Vec::with_capacity(bounds.len());
        for (index, low) in bounds.iter().enumerate() {
            let high = bounds
                .get(index + 1)
                .cloned()
                .unwrap_or_else(|| end.to_vec());
            ranges.push((low.clone(), high));
        }
        ranges
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_split_key_counts_only_when_it_creates_a_region() {
        let mut regions = RegionMap::default();
        assert_eq!(
            regions
                .split([b"t1".to_vec(), b"t5".to_vec(), b"t1".to_vec()])
                .len(),
            2
        );
        assert_eq!(
            regions
                .split([b"t5".to_vec(), b"t3".to_vec(), Vec::new()])
                .len(),
            1
        );
        assert_eq!(
            regions.ranges_in(b"t2", b"t6"),
            vec![
                (b"t2".to_vec(), b"t3".to_vec()),
                (b"t3".to_vec(), b"t5".to_vec()),
                (b"t5".to_vec(), b"t6".to_vec()),
            ]
        );
        assert_eq!(
            regions.ranges_in(b"t3", b"t4"),
            vec![(b"t3".to_vec(), b"t4".to_vec())]
        );
    }

    #[test]
    fn regions_keep_their_own_bounds_and_get_ids_in_key_order() {
        let mut regions = RegionMap::default();
        assert_eq!(regions.split([b"t5".to_vec(), b"t1".to_vec()]), vec![4, 6]);
        let all = regions.regions_in(b"", b"");
        let ids: Vec<(u64, u64)> = all.iter().map(|r| (r.id, r.peer_id)).collect();
        assert_eq!(ids, vec![(2, 3), (4, 5), (6, 7)]);
        assert_eq!(all[1].start_key, b"t1");
        assert_eq!(all[1].end_key, b"t5");
        // A region ending exactly where the interval starts is not in it,
        // and one starting exactly where it ends is not either.
        let inside = regions.regions_in(b"t1", b"t5");
        assert_eq!(inside.len(), 1);
        assert_eq!(inside[0].id, 4);
        assert_eq!(regions.regions_in(b"t2", b"t3")[0].end_key, b"t5");
    }
}
