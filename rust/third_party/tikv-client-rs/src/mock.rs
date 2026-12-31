// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

//! Various mock versions of the various clients and other objects.
//!
//! The goal is to be able to test functionality independently of the rest of
//! the system, in particular without requiring a TiKV or PD server, or RPC layer.

#[doc(hidden)]
pub mod cluster;
pub mod mocktikv;

use std::any::Any;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;

use async_trait::async_trait;
use derive_new::new;

use crate::pd::PdClient;
use crate::pd::PdRpcClient;
use crate::pd::RetryClient;
use crate::proto::keyspacepb;
use crate::proto::metapb::RegionEpoch;
use crate::proto::metapb::{self};
use crate::proto::pdpb;
use crate::region::RegionId;
use crate::region::RegionVerId;
use crate::region::RegionWithLeader;
use crate::store::KvConnect;
use crate::store::RegionStore;
use crate::store::Request;
use crate::store::{KvClient, Store};
use crate::Config;
use crate::Error;
use crate::Key;
use crate::Result;
use crate::Timestamp;

/// Create a `PdRpcClient` with it's internals replaced with mocks so that the
/// client can be tested without doing any RPC calls.
pub async fn pd_rpc_client() -> PdRpcClient<MockKvConnect, RetryClient<MockCluster>> {
    let config = Config::default();
    PdRpcClient::new(
        config.clone(),
        |_| MockKvConnect,
        |sm| {
            futures::future::ok(RetryClient::new_with_cluster(
                sm,
                config.timeout,
                MockCluster,
            ))
        },
        false,
    )
    .await
    .unwrap()
}

#[allow(clippy::type_complexity)]
#[derive(new, Default, Clone)]
pub struct MockKvClient {
    pub addr: String,
    dispatch: Option<Arc<dyn Fn(&dyn Any) -> Result<Box<dyn Any>> + Send + Sync + 'static>>,
}

impl MockKvClient {
    pub fn with_dispatch_hook<F>(dispatch: F) -> MockKvClient
    where
        F: Fn(&dyn Any) -> Result<Box<dyn Any>> + Send + Sync + 'static,
    {
        MockKvClient {
            addr: String::new(),
            dispatch: Some(Arc::new(dispatch)),
        }
    }
}

#[derive(Clone)]
pub struct MockKvConnect;

pub struct MockCluster;

type BucketUpdates = Arc<Mutex<Vec<(RegionVerId, u64, Vec<Vec<u8>>)>>>;

#[derive(new)]
pub struct MockPdClient {
    client: MockKvClient,
    #[new(default)]
    timestamp: Arc<Mutex<Timestamp>>,
    #[new(default)]
    timestamp_sequence: Arc<Mutex<Option<VecDeque<Timestamp>>>>,
    #[new(default)]
    epoch_not_match_regions: Arc<Mutex<Vec<RegionWithLeader>>>,
    #[new(default)]
    invalidated_regions: Arc<Mutex<Vec<RegionVerId>>>,
    #[new(default)]
    invalidation_reasons: Arc<Mutex<Vec<crate::region_cache::InvalidReason>>>,
    #[new(default)]
    closed_client_addresses: Arc<Mutex<Vec<String>>>,
    #[new(default)]
    bucket_updates: BucketUpdates,
    #[new(default)]
    keyspace_meta: Arc<Mutex<Option<keyspacepb::KeyspaceMeta>>>,
    #[new(default)]
    loaded_keyspaces: Arc<Mutex<Vec<String>>>,
    #[new(default)]
    /// Read-locked per lookup, as the client's region cache is.
    regions: Arc<std::sync::RwLock<Option<Vec<RegionWithLeader>>>>,
    #[new(default)]
    /// How many times a key's region was looked up.
    region_lookups: std::sync::atomic::AtomicUsize,
    #[new(default)]
    split_region_keys: Arc<Mutex<Vec<Vec<Vec<u8>>>>>,
    #[new(default)]
    scattered_region_ids: Arc<Mutex<Vec<Vec<u64>>>>,
    #[new(default)]
    operator_region_ids: Arc<Mutex<Vec<u64>>>,
    #[new(default)]
    /// `GetOperator`'s next answers; without one the operator is finished.
    operators: Arc<Mutex<Vec<pdpb::GetOperatorResponse>>>,
    #[new(default)]
    /// The peer a leader read is sent to in place of the cached leader.
    forced_leader: Arc<Mutex<Option<metapb::Peer>>>,
    #[new(default)]
    switched_leaders: Arc<Mutex<Vec<(RegionVerId, metapb::Peer)>>>,
}

#[async_trait]
impl KvClient for MockKvClient {
    async fn dispatch(&self, req: &dyn Request) -> Result<Box<dyn Any>> {
        match &self.dispatch {
            Some(f) => f(req.as_any()),
            None => panic!("no dispatch hook set"),
        }
    }
}

#[async_trait]
impl KvConnect for MockKvConnect {
    type KvClient = MockKvClient;

    async fn connect(&self, address: &str) -> Result<Self::KvClient> {
        Ok(MockKvClient {
            addr: address.to_owned(),
            dispatch: None,
        })
    }
}

impl MockPdClient {
    #[cfg(test)]
    pub(crate) fn set_timestamp(&self, timestamp: Timestamp) {
        *self.timestamp.lock().unwrap() = timestamp;
    }

    #[cfg(test)]
    pub(crate) fn set_timestamp_sequence(&self, timestamps: impl IntoIterator<Item = Timestamp>) {
        *self.timestamp_sequence.lock().unwrap() = Some(timestamps.into_iter().collect());
    }

    #[cfg(test)]
    pub(crate) fn clear_timestamp_sequence(&self) {
        *self.timestamp_sequence.lock().unwrap() = None;
    }

    pub fn default() -> MockPdClient {
        MockPdClient {
            client: MockKvClient::default(),
            timestamp: Arc::default(),
            timestamp_sequence: Arc::default(),
            epoch_not_match_regions: Arc::default(),
            invalidated_regions: Arc::default(),
            invalidation_reasons: Arc::default(),
            closed_client_addresses: Arc::default(),
            bucket_updates: Arc::default(),
            keyspace_meta: Arc::default(),
            loaded_keyspaces: Arc::default(),
            regions: Arc::default(),
            region_lookups: Default::default(),
            split_region_keys: Arc::default(),
            scattered_region_ids: Arc::default(),
            operator_region_ids: Arc::default(),
            operators: Arc::default(),
            forced_leader: Arc::default(),
            switched_leaders: Arc::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_regions(regions: Vec<RegionWithLeader>) -> MockPdClient {
        let client = Self::default();
        *client.regions.write().unwrap() = Some(regions);
        client
    }

    #[cfg(test)]
    pub(crate) fn with_client_and_regions(
        kv_client: MockKvClient,
        regions: Vec<RegionWithLeader>,
    ) -> MockPdClient {
        let client = Self::new(kv_client);
        *client.regions.write().unwrap() = Some(regions);
        client
    }

    #[cfg(test)]
    pub(crate) fn set_operators(&self, operators: Vec<pdpb::GetOperatorResponse>) {
        *self.operators.lock().unwrap() = operators;
    }

    #[cfg(test)]
    pub(crate) fn set_forced_leader(&self, peer: metapb::Peer) {
        *self.forced_leader.lock().unwrap() = Some(peer);
    }

    #[cfg(test)]
    pub(crate) fn switched_leaders(&self) -> Vec<(RegionVerId, metapb::Peer)> {
        self.switched_leaders.lock().unwrap().clone()
    }

    #[cfg(test)]
    pub(crate) fn replace_regions(&self, regions: Vec<RegionWithLeader>) {
        *self.regions.write().unwrap() = Some(regions);
    }

    pub fn region1() -> RegionWithLeader {
        let mut region = RegionWithLeader::default();
        region.region.id = 1;
        region.region.start_key = vec![];
        region.region.end_key = vec![10];
        region.region.region_epoch = Some(RegionEpoch {
            conf_ver: 0,
            version: 0,
        });

        let leader = metapb::Peer {
            store_id: 41,
            ..Default::default()
        };
        region.leader = Some(leader);

        region
    }

    pub fn region2() -> RegionWithLeader {
        let mut region = RegionWithLeader::default();
        region.region.id = 2;
        region.region.start_key = vec![10];
        region.region.end_key = vec![250, 250];
        region.region.region_epoch = Some(RegionEpoch {
            conf_ver: 0,
            version: 0,
        });

        let leader = metapb::Peer {
            store_id: 42,
            ..Default::default()
        };
        region.leader = Some(leader);

        region
    }

    pub fn region3() -> RegionWithLeader {
        let mut region = RegionWithLeader::default();
        region.region.id = 3;
        region.region.start_key = vec![250, 250];
        region.region.end_key = vec![];
        region.region.region_epoch = Some(RegionEpoch {
            conf_ver: 0,
            version: 0,
        });

        let leader = metapb::Peer {
            store_id: 43,
            ..Default::default()
        };
        region.leader = Some(leader);

        region
    }

    #[cfg(test)]
    pub(crate) fn epoch_not_match_regions(&self) -> Vec<RegionWithLeader> {
        self.epoch_not_match_regions.lock().unwrap().clone()
    }

    #[cfg(test)]
    pub(crate) fn invalidated_regions(&self) -> Vec<RegionVerId> {
        self.invalidated_regions.lock().unwrap().clone()
    }

    #[cfg(test)]
    /// The reason of each invalidation, in order.
    pub(crate) fn invalidation_reasons(&self) -> Vec<crate::region_cache::InvalidReason> {
        self.invalidation_reasons.lock().unwrap().clone()
    }

    #[cfg(test)]
    pub(crate) fn closed_client_addresses(&self) -> Vec<String> {
        self.closed_client_addresses.lock().unwrap().clone()
    }

    #[cfg(test)]
    pub(crate) fn bucket_updates(&self) -> Vec<(RegionVerId, u64, Vec<Vec<u8>>)> {
        self.bucket_updates.lock().unwrap().clone()
    }

    /// Go mock PD keyspace metadata, supplied by callers testing API V2 stores.
    pub fn set_keyspace_meta(&self, meta: keyspacepb::KeyspaceMeta) {
        *self.keyspace_meta.lock().unwrap() = Some(meta);
    }

    #[cfg(test)]
    pub(crate) fn loaded_keyspaces(&self) -> Vec<String> {
        self.loaded_keyspaces.lock().unwrap().clone()
    }

    #[cfg(test)]
    pub(crate) fn region_lookups(&self) -> usize {
        self.region_lookups.load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn split_region_keys(&self) -> Vec<Vec<Vec<u8>>> {
        self.split_region_keys.lock().unwrap().clone()
    }

    #[cfg(test)]
    pub(crate) fn scattered_region_ids(&self) -> Vec<Vec<u64>> {
        self.scattered_region_ids.lock().unwrap().clone()
    }

    #[cfg(test)]
    pub(crate) fn operator_region_ids(&self) -> Vec<u64> {
        self.operator_region_ids.lock().unwrap().clone()
    }
}

#[async_trait]
impl PdClient for MockPdClient {
    type KvClient = MockKvClient;

    async fn map_region_to_store(&self, region: RegionWithLeader) -> Result<RegionStore> {
        Ok(RegionStore::new(region, Arc::new(self.client.clone())))
    }

    fn map_region_to_store_with_replica(
        &self,
        region: RegionWithLeader,
        config: &crate::ReplicaReadConfig,
        _selector_state: &crate::locate::ReplicaSelectorState,
        _request: crate::locate::RouteRequest<'_>,
    ) -> impl std::future::Future<Output = Result<RegionStore>> + Send {
        async move {
            // As the replica selector: a region that left the cache has no
            // route.
            if self.regions.read().unwrap().as_ref().is_some_and(|regions| {
                regions.iter().all(|cached| cached.ver_id() != region.ver_id())
            }) {
                return Err(crate::pd::no_candidate_error());
            }
            if config.stale_read
                || matches!(
                    config.read_type,
                    crate::ReplicaReadType::Follower | crate::ReplicaReadType::Mixed
                )
            {
                let leader_id = region.leader.as_ref().map(|peer| peer.id);
                if let Some(follower) = region
                    .region
                    .peers
                    .iter()
                    .find(|peer| Some(peer.id) != leader_id)
                    .cloned()
                {
                    return Ok(RegionStore::new(region, Arc::new(self.client.clone()))
                        .with_target_peer(follower)
                        .with_stale_read(config.stale_read)
                        .with_busy_threshold(config.busy_threshold_ms));
                }
            }
            let store = self.map_region_to_store(region).await?;
            Ok(match self.forced_leader.lock().unwrap().clone() {
                Some(peer) => store.with_target_peer(peer).with_force_leader_read(),
                None => store,
            })
        }
    }

    fn region_for_key(&self, key: &Key) -> impl std::future::Future<Output = Result<RegionWithLeader>> + Send {
        self.region_lookups.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        async move {
            let bytes: &[_] = key.into();
            if let Some(regions) = self.regions.read().unwrap().as_ref() {
                return regions
                    .iter()
                    .find(|region| {
                        region.region.start_key.as_slice() <= bytes
                            && (region.region.end_key.is_empty()
                                || bytes < region.region.end_key.as_slice())
                    })
                    .cloned()
                    .ok_or_else(|| Error::StringError("mock region not found for key".to_owned()));
            }
            let region = if bytes.is_empty() || bytes < &[10][..] {
                Self::region1()
            } else if bytes >= &[10][..] && bytes < &[250, 250][..] {
                Self::region2()
            } else {
                Self::region3()
            };

            Ok(region)
        }
    }

    async fn region_for_end_key(&self, key: &Key) -> Result<RegionWithLeader> {
        let bytes: &[_] = key.into();
        if let Some(regions) = self.regions.read().unwrap().as_ref() {
            return regions
                .iter()
                .find(|region| {
                    (bytes.is_empty() || region.region.start_key.as_slice() < bytes)
                        && (region.region.end_key.is_empty()
                            || bytes <= region.region.end_key.as_slice())
                })
                .cloned()
                .ok_or_else(|| Error::StringError("mock region not found for end key".to_owned()));
        }
        let region = if bytes.is_empty() || bytes <= &[10][..] {
            Self::region1()
        } else if bytes <= &[250, 250][..] {
            Self::region2()
        } else {
            Self::region3()
        };
        Ok(region)
    }

    async fn region_for_id(&self, id: RegionId) -> Result<RegionWithLeader> {
        if let Some(regions) = self.regions.read().unwrap().as_ref() {
            return regions
                .iter()
                .find(|region| region.id() == id)
                .cloned()
                .ok_or(Error::RegionNotFoundInResponse { region_id: id });
        }
        match id {
            1 => Ok(Self::region1()),
            2 => Ok(Self::region2()),
            3 => Ok(Self::region3()),
            _ => Err(Error::RegionNotFoundInResponse { region_id: id }),
        }
    }

    async fn all_stores(&self) -> Result<Vec<Store>> {
        Ok(vec![Store::new(Arc::new(self.client.clone()))])
    }

    async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
        if let Some(sequence) = self.timestamp_sequence.lock().unwrap().as_mut() {
            return Ok(sequence
                .pop_front()
                .expect("empty mock PD timestamp sequence"));
        }
        Ok(self.timestamp.lock().unwrap().clone())
    }

    async fn split_regions(
        self: Arc<Self>,
        split_keys: Vec<Vec<u8>>,
        _retry_limit: u64,
    ) -> Result<Vec<u64>> {
        self.split_region_keys.lock().unwrap().push(split_keys);
        Ok(Vec::new())
    }

    async fn scatter_regions(
        self: Arc<Self>,
        region_ids: Vec<u64>,
        _group: Option<String>,
    ) -> Result<pdpb::ScatterRegionResponse> {
        self.scattered_region_ids.lock().unwrap().push(region_ids);
        Ok(pdpb::ScatterRegionResponse::default())
    }

    async fn get_operator(self: Arc<Self>, region_id: u64) -> Result<pdpb::GetOperatorResponse> {
        self.operator_region_ids.lock().unwrap().push(region_id);
        let mut operators = self.operators.lock().unwrap();
        if !operators.is_empty() {
            return Ok(operators.remove(0));
        }
        Ok(pdpb::GetOperatorResponse {
            status: pdpb::OperatorStatus::Success as i32,
            ..Default::default()
        })
    }

    async fn update_safepoint(self: Arc<Self>, _safepoint: u64) -> Result<bool> {
        unimplemented!()
    }

    async fn update_leader(
        &self,
        _ver_id: crate::region::RegionVerId,
        _leader: metapb::Peer,
    ) -> Result<crate::pd::LeaderUpdate> {
        todo!()
    }

    async fn switch_leader(&self, ver_id: RegionVerId, leader: metapb::Peer) {
        self.switched_leaders.lock().unwrap().push((ver_id, leader));
    }

    async fn update_region_cache(&self, regions: Vec<RegionWithLeader>) -> Result<()> {
        self.epoch_not_match_regions.lock().unwrap().extend(regions);
        Ok(())
    }

    async fn update_buckets(&self, ver_id: RegionVerId, version: u64, keys: Vec<Vec<u8>>) {
        self.bucket_updates
            .lock()
            .unwrap()
            .push((ver_id, version, keys));
    }

    async fn invalidate_region_cache(&self, ver_id: crate::region::RegionVerId) {
        self.invalidate_cached_region_with_reason(ver_id, crate::region_cache::InvalidReason::Other)
            .await;
    }

    async fn invalidate_cached_region_with_reason(
        &self,
        ver_id: crate::region::RegionVerId,
        reason: crate::region_cache::InvalidReason,
    ) {
        self.invalidated_regions.lock().unwrap().push(ver_id);
        self.invalidation_reasons.lock().unwrap().push(reason);
    }

    async fn invalidate_store_cache(&self, _store_id: crate::region::StoreId) {}

    async fn close_kv_client_addr_ver(&self, address: &str, _version: u64) {
        self.closed_client_addresses
            .lock()
            .unwrap()
            .push(address.to_owned());
    }

    async fn load_keyspace(&self, keyspace: &str) -> Result<keyspacepb::KeyspaceMeta> {
        self.loaded_keyspaces
            .lock()
            .unwrap()
            .push(keyspace.to_owned());
        self.keyspace_meta
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| Error::KeyspaceNotFound(keyspace.to_owned()))
    }
}
