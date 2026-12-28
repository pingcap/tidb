// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! client-go `internal/locate/region_cache_store_refresh_test.go`.

use super::*;
use crate::region_cache::test::MockRetryClient;

fn peer(id: u64, store_id: u64) -> metapb::Peer {
    metapb::Peer { id, store_id, ..Default::default() }
}

fn region(id: u64, start: &str, end: &str, peers: Vec<metapb::Peer>) -> RegionWithLeader {
    let region = metapb::Region {
        id,
        start_key: start.into(),
        end_key: end.into(),
        region_epoch: Some(metapb::RegionEpoch { conf_ver: 1, version: 1 }),
        peers,
        ..Default::default()
    };
    RegionWithLeader::new(region, None)
}

fn store(id: u64, engine: Option<&str>, epoch: u32) -> (StoreId, CachedStore) {
    let labels = engine.map(|engine| metapb::StoreLabel { key: "engine".to_owned(), value: engine.to_owned() });
    let store = CachedStore::new(Store { id, labels: labels.into_iter().collect(), ..Default::default() });
    store.epoch.store(epoch, Ordering::Release);
    (id, store)
}

/// client-go `TestWorkStoreRangeStatus`: `(start, end, on the store, expired)`
/// spans, the range asked, and `(covered to, complete, resolved)`.
#[tokio::test]
async fn work_store_range_status() {
    type Span = (&'static str, &'static str, bool, bool);
    let (away, on, gone) = (
        |start, end| -> Span { (start, end, false, false) },
        |start, end| -> Span { (start, end, true, false) },
        |start, end| -> Span { (start, end, false, true) },
    );
    let cases = [
        ("empty cache", vec![], ("b", "y"), ("b", false, false)),
        ("start in hole", vec![away("m", "z")], ("b", "y"), ("b", false, false)),
        ("merged region", vec![away("a", "z")], ("b", "y"), ("z", true, true)),
        ("split regions", vec![away("a", "m"), away("m", "z")], ("b", "y"), ("z", true, true)),
        ("split sibling on store", vec![away("a", "m"), on("m", "z")], ("b", "y"), ("z", true, false)),
        ("on store outside range", vec![away("a", "m"), on("m", "z")], ("b", "m"), ("m", true, true)),
        ("interior hole", vec![away("a", "m"), away("n", "z")], ("b", "y"), ("m", false, false)),
        ("expired first", vec![gone("a", "m"), away("m", "z")], ("b", "y"), ("b", false, false)),
        ("expired sibling", vec![away("a", "m"), gone("m", "z")], ("b", "y"), ("m", false, false)),
        ("missing tail", vec![away("a", "m")], ("b", ""), ("m", false, false)),
        ("infinite tail", vec![away("a", "m"), away("m", "")], ("b", ""), ("", true, true)),
        ("whole keyspace", vec![away("", "m"), away("m", "")], ("", ""), ("", true, true)),
        ("empty finite range", vec![away("a", "z")], ("b", "b"), ("b", false, false)),
    ];
    for (name, spans, (start, end), (covered_to, complete, resolved)) in cases {
        let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
        for (index, (start, end, on_store, expired)) in spans.into_iter().enumerate() {
            let id = index as u64 + 1;
            let mut region = region(id, start, end, vec![peer(id, if on_store { 1 } else { 2 })]);
            assert!(cache.insert_region_to_cache(&mut region).await);
            let ttl = now_epoch_secs() + if expired { -1 } else { 3600 };
            cache.read_regions().ver_id_to_region[&region.ver_id()].ttl.store(ttl, Ordering::Release);
        }
        let ttls = || cache.read_regions().ver_id_to_region.iter().map(|(id, cached)| (id.id, cached.ttl())).collect::<BTreeMap<_, _>>();
        let before = ttls();
        let status = cache.work_store_range_status(start.as_bytes(), end.as_bytes(), 1);
        assert_eq!(status, (covered_to.as_bytes().to_vec(), complete, resolved), "{name}");
        assert_eq!(cache.is_work_store_range_resolved(start.as_bytes(), end.as_bytes(), 1), resolved, "{name}");
        assert_eq!(ttls(), before, "{name}: range checks must not renew the TTL");
    }
}

/// client-go `TestClassifyWorkStoreNilStoreIsGone`: a region with no peer to
/// ask, and one not cached.
#[tokio::test]
async fn a_region_without_a_working_store_is_gone() {
    let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
    let mut empty = region(1, "", "", Vec::new());
    assert_eq!(cache.classify_work_store(&empty.ver_id(), 1), WorkStoreMatchState::Gone);
    assert!(cache.insert_region_to_cache(&mut empty).await);
    assert_eq!(cache.classify_work_store(&empty.ver_id(), 1), WorkStoreMatchState::Gone);
}

/// client-go `TestSwitchWorkLeaderToPeerIfOnStoreUpdatesGlobalEpoch` and
/// `TestApplyLeaderIfOnStoreDoesNotOverrideNewerLeader`.
#[tokio::test]
async fn a_leader_is_applied_only_while_the_old_store_works() {
    let cache = RegionCache::new(Arc::new(MockRetryClient::default()));
    let peers = vec![peer(1, 1), peer(2, 2), peer(3, 3)];
    let mut region = region(1, "", "", peers.clone());
    assert!(cache.insert_region_to_cache(&mut region).await);
    cache.store_cache.write().unwrap().extend([store(1, None, 11), store(2, Some("tiflash"), 22), store(3, None, 33)]);
    let id = region.ver_id();
    assert_eq!(cache.classify_work_store(&id, 1), WorkStoreMatchState::OnStore);
    assert_eq!(cache.count_work_store_matches(1), 1);
    // The peer itself, a TiFlash peer and one the region does not have.
    for leader in [&peers[0], &peers[1], &peer(9, 9)] {
        assert_eq!(cache.apply_leader_if_on_store(&id, leader, 1), (false, false), "{leader:?}");
    }
    assert_eq!(cache.apply_leader_if_on_store(&id, &peers[2], 1), (true, false));
    let epochs = cache.read_regions().ver_id_to_region[&id].store_epochs.clone();
    assert_eq!((epochs[&3], epochs[&2]), (33, 0));
    assert_eq!(cache.classify_work_store(&id, 1), WorkStoreMatchState::Moved);
    assert_eq!(cache.work_store_match_on_store(&id, 3).unwrap().peer, peers[2]);
    // Another refresh of store 1 comes late.
    assert_eq!(cache.apply_leader_if_on_store(&id, &peers[2], 1), (false, true));
}
