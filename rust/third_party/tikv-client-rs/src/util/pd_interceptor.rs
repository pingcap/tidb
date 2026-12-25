// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::kv::ReplicaReadConfig;
use crate::locate::{ReplicaSelectorState, RouteRequest};
use crate::pd::PdClient;
use crate::proto::{keyspacepb, metapb};
use crate::region::{RegionId, RegionVerId, RegionWithLeader, StoreId};
use crate::retry::RetryBackoffer;
use crate::store::{RegionStore, Store};
use crate::{Key, Result, Timestamp};

/// client-go `util.recordPDWaitTime(ctx, start)`: charge the PD wait since
/// `started` to the statement's `ExecDetails` (`ctx.Value(ExecDetailsKey)`).
pub(crate) fn record_pd_wait_time(started: Instant) {
    if let Some(details) = super::execdetails::current_stmt_exec_details() {
        details.add_wait_pd_response(started.elapsed());
    }
}

/// Transparent PD client decorator.
///
/// client-go's `InterceptedPDClient` wraps the raw `pd.Client`; client-rust's
/// counterpart is the PD RPC client itself, which already charges every
/// call client-go intercepts (`GetRegion`, `GetPrevRegion`, `GetRegionByID`,
/// `ScanRegions`, `GetStore`, `GetTS`/`GetTSAsync`) to the statement's
/// `ExecDetails`. This decorator therefore only forwards; wrapping a client
/// in it never charges a wait twice.
pub struct InterceptedPdClient<C> {
    inner: Arc<C>,
}

impl<C> InterceptedPdClient<C> {
    pub fn new(inner: Arc<C>) -> Self {
        Self { inner }
    }

    pub fn inner(&self) -> &Arc<C> {
        &self.inner
    }
}

async fn record_wait<F>(future: F) -> F::Output
where
    F: Future,
{
    future.await
}

#[async_trait]
impl<C> PdClient for InterceptedPdClient<C>
where
    C: PdClient,
{
    type KvClient = C::KvClient;

    async fn map_region_to_store(&self, region: RegionWithLeader) -> Result<RegionStore> {
        self.inner.map_region_to_store(region).await
    }

    fn map_region_to_store_with_replica(
        &self,
        region: RegionWithLeader,
        config: &ReplicaReadConfig,
        selector_state: &ReplicaSelectorState,
        request: RouteRequest<'_>,
    ) -> impl Future<Output = Result<RegionStore>> + Send {
        self.inner
            .map_region_to_store_with_replica(region, config, selector_state, request)
    }

    async fn map_region_to_tiflash_store(
        &self,
        region: RegionWithLeader,
        load_balance: bool,
        labels: &[metapb::StoreLabel],
    ) -> Result<RegionStore> {
        self.inner
            .map_region_to_tiflash_store(region, load_balance, labels)
            .await
    }

    fn region_for_key(&self, key: &Key) -> impl Future<Output = Result<RegionWithLeader>> + Send {
        record_wait(self.inner.region_for_key(key))
    }

    async fn region_for_end_key(&self, key: &Key) -> Result<RegionWithLeader> {
        record_wait(self.inner.region_for_end_key(key)).await
    }

    async fn region_for_id(&self, id: RegionId) -> Result<RegionWithLeader> {
        record_wait(self.inner.region_for_id(id)).await
    }

    async fn batch_load_regions_from_key(
        &self,
        key: &Key,
        count: usize,
        backoffer: &mut RetryBackoffer,
    ) -> Result<Vec<RegionWithLeader>> {
        record_wait(
            self.inner
                .batch_load_regions_from_key(key, count, backoffer),
        )
        .await
    }

    async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
        record_wait(self.inner.clone().get_timestamp()).await
    }

    async fn split_regions(
        self: Arc<Self>,
        split_keys: Vec<Vec<u8>>,
        retry_limit: u64,
    ) -> Result<Vec<u64>> {
        self.inner
            .clone()
            .split_regions(split_keys, retry_limit)
            .await
    }

    async fn cluster_id(&self) -> u64 {
        self.inner.cluster_id().await
    }

    async fn get_min_timestamp(self: Arc<Self>) -> Result<Timestamp> {
        self.inner.clone().get_min_timestamp().await
    }

    async fn set_external_timestamp(self: Arc<Self>, timestamp: u64) -> Result<()> {
        self.inner.clone().set_external_timestamp(timestamp).await
    }

    async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
        self.inner.clone().get_external_timestamp().await
    }

    async fn update_safepoint(self: Arc<Self>, safepoint: u64) -> Result<bool> {
        self.inner.clone().update_safepoint(safepoint).await
    }

    async fn update_safepoint_value(self: Arc<Self>, safepoint: u64) -> Result<u64> {
        self.inner.clone().update_safepoint_value(safepoint).await
    }

    async fn get_gc_state(self: Arc<Self>) -> Result<crate::proto::pdpb::GcState> {
        self.inner.clone().get_gc_state().await
    }

    async fn advance_transaction_safe_point(
        self: Arc<Self>,
        target: u64,
    ) -> Result<crate::proto::pdpb::AdvanceTxnSafePointResponse> {
        self.inner
            .clone()
            .advance_transaction_safe_point(target)
            .await
    }

    async fn advance_gc_safe_point(
        self: Arc<Self>,
        target: u64,
    ) -> Result<crate::proto::pdpb::AdvanceGcSafePointResponse> {
        self.inner.clone().advance_gc_safe_point(target).await
    }

    async fn set_gc_barrier(
        self: Arc<Self>,
        barrier_id: &str,
        barrier_ts: u64,
        ttl_seconds: i64,
    ) -> Result<crate::proto::pdpb::GcBarrierInfo> {
        self.inner.clone().set_gc_barrier(barrier_id, barrier_ts, ttl_seconds).await
    }

    async fn delete_gc_barrier(self: Arc<Self>, barrier_id: &str) -> Result<()> {
        self.inner.clone().delete_gc_barrier(barrier_id).await
    }

    async fn set_keyspace_gc_barrier(
        self: Arc<Self>,
        keyspace_id: u32,
        barrier_id: &str,
        barrier_ts: u64,
        ttl_seconds: i64,
    ) -> Result<crate::proto::pdpb::GcBarrierInfo> {
        self.inner
            .clone()
            .set_keyspace_gc_barrier(keyspace_id, barrier_id, barrier_ts, ttl_seconds)
            .await
    }

    async fn delete_keyspace_gc_barrier(self: Arc<Self>, keyspace_id: u32, barrier_id: &str) -> Result<()> {
        self.inner.clone().delete_keyspace_gc_barrier(keyspace_id, barrier_id).await
    }

    async fn scatter_regions(
        self: Arc<Self>,
        region_ids: Vec<u64>,
        group: Option<String>,
    ) -> Result<crate::proto::pdpb::ScatterRegionResponse> {
        self.inner.clone().scatter_regions(region_ids, group).await
    }

    async fn get_operator(
        self: Arc<Self>,
        region_id: u64,
    ) -> Result<crate::proto::pdpb::GetOperatorResponse> {
        self.inner.clone().get_operator(region_id).await
    }

    async fn load_keyspace(&self, keyspace: &str) -> Result<keyspacepb::KeyspaceMeta> {
        self.inner.load_keyspace(keyspace).await
    }

    async fn get_keyspace_meta(&self, name: &str) -> Result<keyspacepb::KeyspaceMeta> {
        self.inner.get_keyspace_meta(name).await
    }

    async fn get_keyspace_id(&self, name: &str) -> Result<u32> {
        self.inner.get_keyspace_id(name).await
    }

    async fn store_for_key(self: Arc<Self>, key: &Key) -> Result<RegionStore> {
        record_wait(self.inner.clone().store_for_key(key)).await
    }

    async fn store_for_id(self: Arc<Self>, id: RegionId) -> Result<RegionStore> {
        record_wait(self.inner.clone().store_for_id(id)).await
    }

    async fn all_stores(&self) -> Result<Vec<Store>> {
        self.inner.all_stores().await
    }

    async fn update_leader(&self, id: RegionVerId, leader: metapb::Peer) -> Result<crate::pd::LeaderUpdate> {
        self.inner.update_leader(id, leader).await
    }

    async fn switch_leader(&self, id: RegionVerId, leader: metapb::Peer) {
        self.inner.switch_leader(id, leader).await;
    }

    async fn update_region_cache(&self, regions: Vec<RegionWithLeader>) -> Result<()> {
        self.inner.update_region_cache(regions).await
    }

    async fn update_buckets(&self, id: RegionVerId, version: u64, keys: Vec<Vec<u8>>) {
        self.inner.update_buckets(id, version, keys).await;
    }

    fn record_server_load(&self, store_id: StoreId, estimated_wait_ms: u32) {
        self.inner.record_server_load(store_id, estimated_wait_ms);
    }

    fn cached_region_for_key(&self, key: &Key) -> Option<RegionWithLeader> {
        self.inner.cached_region_for_key(key)
    }

    fn cached_region(&self, ver_id: &RegionVerId) -> Option<RegionWithLeader> {
        self.inner.cached_region(ver_id)
    }

    fn update_buckets_if_needed(&self, ver_id: RegionVerId, request_version: u64, latest_version: u64) {
        self.inner
            .update_buckets_if_needed(ver_id, request_version, latest_version);
    }

    fn store_estimated_wait(&self, store_id: StoreId) -> Duration {
        self.inner.store_estimated_wait(store_id)
    }

    async fn region_for_id_from_pd(&self, id: RegionId) -> Result<RegionWithLeader> {
        self.inner.region_for_id_from_pd(id).await
    }

    async fn record_forwarding_proxy(&self, id: RegionVerId, store_id: StoreId) {
        self.inner.record_forwarding_proxy(id, store_id).await;
    }

    async fn on_send_failure(self: Arc<Self>, route: Option<&RegionStore>) -> bool {
        self.inner.clone().on_send_failure(route).await
    }

    async fn invalidate_region_cache(&self, id: RegionVerId) {
        self.inner.invalidate_region_cache(id).await;
    }

    async fn invalidate_cached_region_with_reason(
        &self,
        id: RegionVerId,
        reason: crate::region_cache::InvalidReason,
    ) {
        self.inner.invalidate_cached_region_with_reason(id, reason).await;
    }

    async fn invalidate_store_cache(&self, store_id: StoreId) {
        self.inner.invalidate_store_cache(store_id).await;
    }

    async fn close_kv_client_addr_ver(&self, address: &str, version: u64) {
        self.inner.close_kv_client_addr_ver(address, version).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock::MockPdClient;
    use crate::util::{with_exec_details, ExecDetails};

    #[tokio::test]
    async fn pd_waits_charge_the_statement_exec_details_once() {
        let details = Arc::new(ExecDetails::default());
        // The statement ctx's `ExecDetailsKey`, through the trace context.
        let context = crate::util::context_with_exec_details(
            &crate::trace::TraceContext::new(),
            details.clone(),
        );
        crate::trace::with_trace_context(context, async {
            record_pd_wait_time(Instant::now() - std::time::Duration::from_millis(3));
        })
        .await;
        let charged = details.snapshot().wait_pd_response_duration_ns;
        assert!(charged >= 3_000_000, "{charged}");

        // The task-local scope is honoured too.
        with_exec_details(details.clone(), async {
            record_pd_wait_time(Instant::now() - std::time::Duration::from_millis(1));
        })
        .await;
        assert!(details.snapshot().wait_pd_response_duration_ns >= charged + 1_000_000);

        // Outside a statement nothing is charged, and the decorator only
        // forwards: the PD RPC client underneath does the charging.
        let before = details.snapshot();
        record_pd_wait_time(Instant::now());
        let client = Arc::new(InterceptedPdClient::new(Arc::new(MockPdClient::default())));
        with_exec_details(details.clone(), async {
            client.region_for_key(&Key::from(vec![1])).await.unwrap();
            client.clone().get_timestamp().await.unwrap();
        })
        .await;
        assert_eq!(details.snapshot(), before);
    }
}
