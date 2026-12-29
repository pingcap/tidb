// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! client-go `internal/locate/region_cache_store_refresh.go`: which cached
//! regions work on a store, and moving one off it.

use super::*;

/// client-go `WorkStoreMatch`: a cached region whose working TiKV is a given
/// store. The store's address is read when it is asked: a cached region here
/// may name a store that is not resolved yet, client-go's never does.
#[derive(Clone, Debug)]
pub(crate) struct WorkStoreMatch {
    pub(crate) region: RegionVerId,
    pub(crate) start_key: Vec<u8>,
    pub(crate) end_key: Vec<u8>,
    pub(crate) peer: metapb::Peer,
}

/// client-go `WorkStoreMatchState`: how a cached region relates to a store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WorkStoreMatchState {
    /// The region is still cached and works on the store.
    OnStore,
    /// The region is still cached but no longer works on the store.
    Moved,
    /// The region is missing or its cache TTL has expired.
    Gone,
}

/// client-go `Region.WorkStorePeer`: the peer requests go to, the leader or,
/// where PD named none, the first one.
fn work_store_peer<'a>(
    stores: &'a FxHashMap<StoreId, CachedStore>,
    region: &'a RegionWithLeader,
) -> Option<&'a metapb::Peer> {
    let leader = region.leader.as_ref().map(|leader| leader.id);
    access_peers_in(stores, region, EndpointType::TiKv)
        .find(|peer| Some(peer.id) == leader)
        .or_else(|| access_peers_in(stores, region, EndpointType::TiKv).next())
}

impl CachedRegion {
    /// client-go `Region.isCacheTTLExpired`: unlike [`Self::check_ttl`], it
    /// renews nothing.
    fn is_cache_ttl_expired(&self, now: i64) -> bool {
        now > self.ttl()
    }
}

fn work_store_match(region: &RegionWithLeader, peer: &metapb::Peer) -> WorkStoreMatch {
    WorkStoreMatch {
        region: region.ver_id(),
        start_key: region.region.start_key.clone(),
        end_key: region.region.end_key.clone(),
        peer: peer.clone(),
    }
}

impl<Client> RegionCache<Client> {
    /// Calls `each` with every unexpired cached region that works on
    /// `store_id` and its working peer. The TTLs are not renewed.
    fn for_each_work_store_match(&self, store_id: StoreId, mut each: impl FnMut(&RegionWithLeader, &metapb::Peer)) {
        if store_id == 0 {
            return;
        }
        let now = now_epoch_secs();
        let regions = self.read_regions();
        let stores = self.store_cache.read().unwrap();
        for cached in regions.ver_id_to_region.values().filter(|cached| !cached.is_cache_ttl_expired(now)) {
            if let Some(peer) = work_store_peer(&stores, &cached.region).filter(|peer| peer.store_id == store_id) {
                each(&cached.region, peer);
            }
        }
    }

    /// client-go `CountWorkStoreMatches`.
    pub(crate) fn count_work_store_matches(&self, store_id: StoreId) -> usize {
        let mut count = 0;
        self.for_each_work_store_match(store_id, |_, _| count += 1);
        count
    }

    /// client-go `CollectWorkStoreMatches`.
    pub(crate) fn collect_work_store_matches(&self, store_id: StoreId) -> Vec<WorkStoreMatch> {
        let mut matches = Vec::new();
        self.for_each_work_store_match(store_id, |region, peer| matches.push(work_store_match(region, peer)));
        matches
    }

    /// client-go `WorkStoreMatchOnStore`: the match, if `id` still works on
    /// `store_id`.
    pub(crate) fn work_store_match_on_store(&self, id: &RegionVerId, store_id: StoreId) -> Option<WorkStoreMatch> {
        let regions = self.read_regions();
        let cached = regions.ver_id_to_region.get(id).filter(|cached| !cached.is_cache_ttl_expired(now_epoch_secs()))?;
        let stores = self.store_cache.read().unwrap();
        let peer = work_store_peer(&stores, &cached.region).filter(|peer| peer.store_id == store_id)?;
        Some(work_store_match(&cached.region, peer))
    }

    /// client-go `ClassifyWorkStore`.
    pub(crate) fn classify_work_store(&self, id: &RegionVerId, store_id: StoreId) -> WorkStoreMatchState {
        let regions = self.read_regions();
        let cached = regions.ver_id_to_region.get(id).filter(|cached| !cached.is_cache_ttl_expired(now_epoch_secs()));
        let stores = self.store_cache.read().unwrap();
        match cached.and_then(|cached| work_store_peer(&stores, &cached.region)) {
            None => WorkStoreMatchState::Gone,
            Some(peer) if peer.store_id == store_id => WorkStoreMatchState::OnStore,
            Some(_) => WorkStoreMatchState::Moved,
        }
    }

    /// client-go `WorkStoreRangeStatus`: the contiguous, unexpired coverage of
    /// `[start_key, end_key)`, as `(covered_to, complete, resolved)`.
    /// `covered_to` is the end of the cached prefix (empty with `complete` for
    /// infinity); `resolved` also requires every covering region to work on
    /// another store. The TTLs are not renewed.
    pub(crate) fn work_store_range_status(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        store_id: StoreId,
    ) -> (Vec<u8>, bool, bool) {
        let mut covered_to = start_key.to_vec();
        if !end_key.is_empty() && start_key >= end_key {
            return (covered_to, false, false);
        }
        let now = now_epoch_secs();
        let regions = self.read_regions();
        let stores = self.store_cache.read().unwrap();
        let start = Key::from(covered_to.clone());
        let Some((first, _)) = regions.key_to_ver_id.range::<Key, _>(..=&start).next_back() else {
            return (covered_to, false, false);
        };
        let mut all_moved = true;
        for (_, ver_id) in regions.key_to_ver_id.range::<Key, _>(first..) {
            let Some(cached) = regions.ver_id_to_region.get(ver_id).filter(|cached| {
                !cached.is_cache_ttl_expired(now) && cached.region.contains(&Key::from(covered_to.clone()))
            }) else {
                break;
            };
            if work_store_peer(&stores, &cached.region).is_some_and(|peer| peer.store_id == store_id) {
                all_moved = false;
            }
            covered_to.clone_from(&cached.region.region.end_key);
            if covered_to.is_empty() || (!end_key.is_empty() && covered_to.as_slice() >= end_key) {
                return (covered_to, true, all_moved);
            }
        }
        (covered_to, false, false)
    }

    /// client-go `IsWorkStoreRangeResolved`: whether the entire range is
    /// cached and no covering region still works on `store_id`.
    pub(crate) fn is_work_store_range_resolved(&self, start_key: &[u8], end_key: &[u8], store_id: StoreId) -> bool {
        self.work_store_range_status(start_key, end_key, store_id).2
    }

    /// client-go `ApplyLeaderIfOnStore` and
    /// `Region.switchWorkLeaderToPeerIfOnStore`: moves the region's working
    /// TiKV to `leader` only while it is still `old_store_id`. The answer is
    /// `(applied, moved)`: this call changed it, or it had already moved.
    pub(crate) fn apply_leader_if_on_store(
        &self,
        id: &RegionVerId,
        leader: &metapb::Peer,
        old_store_id: StoreId,
    ) -> (bool, bool) {
        let mut regions = self.write_regions();
        let Some(cached) = regions
            .ver_id_to_region
            .get_mut(id)
            .filter(|cached| !cached.is_cache_ttl_expired(now_epoch_secs()))
        else {
            return (false, false);
        };
        let same = |peer: &metapb::Peer| peer.id == leader.id && peer.store_id == leader.store_id;
        if !cached.region.region.peers.iter().any(same) {
            return (false, false);
        }
        let stores = self.store_cache.read().unwrap();
        match work_store_peer(&stores, &cached.region) {
            Some(working) if working.store_id == old_store_id => {
                // A NotLeader that names the current peer moves nothing.
                if working.id == leader.id || !access_peers_in(&stores, &cached.region, EndpointType::TiKv).any(same) {
                    return (false, false);
                }
            }
            _ => return (false, true),
        }
        if let Some(store) = stores.get(&leader.store_id) {
            cached.store_epochs.insert(leader.store_id, store.epoch.load(Ordering::Acquire));
        }
        cached.region.leader = Some(leader.clone());
        (true, false)
    }
}

#[cfg(test)]
mod tests;
