// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go capture `zzprobe/o15_store.TestResourceGroupsControllerKeyspace`.
use tidb_goruntime::proc::GoBlockOn as _;
use super::*;
use async_trait::async_trait;
use tidb_unistore::embedded_resource_groups::EmbeddedResourceGroupProvider;
use tikv_client::pd_metastorage::{Client, WatchResponse};
use tikv_client::pd_options::MetaStorageOption;
use tikv_client::pd_resource_group::controller::ResourceGroupProvider;
use tikv_client::pd_resource_manager::GetResourceGroupOption;
use tikv_client::proto::resource_manager::{
    ResourceGroup, TokenBucketResponse, TokenBucketsRequest,
};
use tikv_client::proto::{keyspacepb, meta_storagepb};

/// Go probe provider: a real controller config with a tenant-specific RU policy.
#[derive(Default)]
struct PolicyProvider(EmbeddedResourceGroupProvider);
#[async_trait]
impl Client for PolicyProvider {
    async fn get(
        &self,
        _: &[u8],
        _: &[MetaStorageOption],
    ) -> tikv_client::Result<meta_storagepb::GetResponse> {
        let mut response = meta_storagepb::GetResponse::default();
        response.kvs.push(Default::default());
        response.kvs[0].value =
            br#"{"ru-version-policy":{"default":1,"overrides":{"42":2}}}"#.to_vec();
        Ok(response)
    }
    async fn put(
        &self,
        key: &[u8],
        value: &[u8],
        opts: &[MetaStorageOption],
    ) -> tikv_client::Result<meta_storagepb::PutResponse> {
        self.0.put(key, value, opts).await
    }
    async fn watch(
        &self,
        key: &[u8],
        opts: &[MetaStorageOption],
    ) -> tikv_client::Result<tokio::sync::mpsc::Receiver<WatchResponse>> {
        self.0.watch(key, opts).await
    }
}
#[async_trait]
impl ResourceGroupProvider for PolicyProvider {
    async fn get_resource_group(
        &self,
        name: &str,
        opts: &[GetResourceGroupOption],
    ) -> tikv_client::Result<Option<ResourceGroup>> {
        self.0.get_resource_group(name, opts).await
    }
    async fn list_resource_groups(
        &self,
        opts: &[GetResourceGroupOption],
    ) -> tikv_client::Result<Vec<ResourceGroup>> {
        self.0.list_resource_groups(opts).await
    }
    async fn add_resource_group(&self, group: ResourceGroup) -> tikv_client::Result<String> {
        self.0.add_resource_group(group).await
    }
    async fn modify_resource_group(&self, group: ResourceGroup) -> tikv_client::Result<String> {
        self.0.modify_resource_group(group).await
    }
    async fn delete_resource_group(&self, name: &str) -> tikv_client::Result<String> {
        self.0.delete_resource_group(name).await
    }
    async fn acquire_token_buckets(
        &self,
        request: TokenBucketsRequest,
    ) -> tikv_client::Result<Vec<TokenBucketResponse>> {
        self.0.acquire_token_buckets(request).await
    }
    async fn load_resource_groups(&self) -> tikv_client::Result<(Vec<ResourceGroup>, i64)> {
        self.0.load_resource_groups().await
    }
}

/// Go `Domain.initResourceGroupsController` and captured controller RU policy.
/// Observe the actual controller's selected RU version, not just a codec getter.
#[test]
fn test_resource_groups_controller_keyspace() {
    use tidb_kv::driver::tikv_store::{TikvStore, store_runtime};
    let runtime = store_runtime().unwrap();
    for (name, id, expected_version) in [("", u32::MAX, 1), ("tenant", 42, 2)] {
        let pd = Arc::new(tikv_client::mock::MockPdClient::default());
        pd.set_keyspace_meta(keyspacepb::KeyspaceMeta {
            name: name.into(),
            keyspace: Some(keyspacepb::keyspace_meta::Keyspace::Id(id)),
            state: keyspacepb::KeyspaceState::Enabled as i32,
            ..Default::default()
        });
        let config = if name.is_empty() {
            tikv_client::Config::default()
        } else {
            tikv_client::Config::default().with_keyspace(name)
        };
        let inner = runtime
            .go_block_on(tikv_client::tikv::KvStore::new_with_pd_client(
                pd,
                Arc::new(tikv_client::tikv::MockSafePointKv::new()),
                config,
            ))
            .unwrap();
        let store = TikvStore::new(Arc::clone(&runtime), inner);
        let controller =
            start_resource_groups_controller_over(&store, 1, Arc::new(PolicyProvider::default()))
                .unwrap();
        let version = controller.get_ru_version();
        stop_resource_groups_controller(&store, &controller);
        runtime.go_block_on(store.store().clone().close()).unwrap();
        assert_eq!(version, expected_version, "keyspace {name}");
    }
}

/// A resource manager with one RU group `rg` whose token bucket has
/// `burst_limit`. It grants the group's tokens under the same settings.
#[derive(Default)]
struct OneGroupProvider {
    meta: EmbeddedResourceGroupProvider,
    burst_limit: i64,
}

impl OneGroupProvider {
    fn bucket(&self) -> tikv_client::proto::resource_manager::TokenBucket {
        tikv_client::proto::resource_manager::TokenBucket {
            settings: Some(tikv_client::proto::resource_manager::TokenLimitSettings {
                fill_rate: 1000,
                burst_limit: self.burst_limit,
                ..Default::default()
            }),
            tokens: 1000.0,
        }
    }

    fn group(&self) -> ResourceGroup {
        use tikv_client::proto::resource_manager::{GroupMode, GroupRequestUnitSettings};
        ResourceGroup {
            name: "rg".to_owned(),
            mode: GroupMode::RuMode as i32,
            r_u_settings: Some(GroupRequestUnitSettings {
                r_u: Some(self.bucket()),
            }),
            ..ResourceGroup::default()
        }
    }
}

#[async_trait]
impl Client for OneGroupProvider {
    async fn get(
        &self,
        key: &[u8],
        opts: &[MetaStorageOption],
    ) -> tikv_client::Result<meta_storagepb::GetResponse> {
        self.meta.get(key, opts).await
    }
    async fn put(
        &self,
        key: &[u8],
        value: &[u8],
        opts: &[MetaStorageOption],
    ) -> tikv_client::Result<meta_storagepb::PutResponse> {
        self.meta.put(key, value, opts).await
    }
    async fn watch(
        &self,
        key: &[u8],
        opts: &[MetaStorageOption],
    ) -> tikv_client::Result<tokio::sync::mpsc::Receiver<WatchResponse>> {
        self.meta.watch(key, opts).await
    }
}

#[async_trait]
impl ResourceGroupProvider for OneGroupProvider {
    async fn get_resource_group(
        &self,
        name: &str,
        _: &[GetResourceGroupOption],
    ) -> tikv_client::Result<Option<ResourceGroup>> {
        Ok((name == "rg").then(|| self.group()))
    }
    async fn list_resource_groups(
        &self,
        _: &[GetResourceGroupOption],
    ) -> tikv_client::Result<Vec<ResourceGroup>> {
        Ok(vec![self.group()])
    }
    async fn add_resource_group(&self, _: ResourceGroup) -> tikv_client::Result<String> {
        Ok(String::new())
    }
    async fn modify_resource_group(&self, _: ResourceGroup) -> tikv_client::Result<String> {
        Ok(String::new())
    }
    async fn delete_resource_group(&self, _: &str) -> tikv_client::Result<String> {
        Ok(String::new())
    }
    async fn acquire_token_buckets(
        &self,
        request: TokenBucketsRequest,
    ) -> tikv_client::Result<Vec<TokenBucketResponse>> {
        use tikv_client::proto::resource_manager::GrantedRuTokenBucket;
        Ok(request
            .requests
            .iter()
            .map(|request| TokenBucketResponse {
                resource_group_name: request.resource_group_name.clone(),
                granted_r_u_tokens: vec![GrantedRuTokenBucket {
                    granted_tokens: Some(self.bucket()),
                    ..Default::default()
                }],
                ..Default::default()
            })
            .collect())
    }
    async fn load_resource_groups(&self) -> tikv_client::Result<(Vec<ResourceGroup>, i64)> {
        Ok((vec![self.group()], 0))
    }
}

/// A started controller over [`OneGroupProvider`] that has cached `rg`'s
/// runtime state.
fn controller_with_cached_group(
    runtime: &tokio::runtime::Runtime,
    burst_limit: i64,
) -> Arc<tikv_client::pd_resource_group::controller::ResourceGroupsController> {
    use tikv_client::pd_resource_group::controller as rmclient;
    let provider = Arc::new(OneGroupProvider {
        burst_limit,
        ..OneGroupProvider::default()
    });
    let controller = runtime
        .block_on(rmclient::new_resource_group_controller(
            1,
            provider,
            None,
            tikv_client::tikv::NULLSPACE_ID,
            vec![],
        ))
        .unwrap();
    {
        let _runtime = runtime.enter();
        controller.start();
    }
    runtime
        .block_on(controller.get_resource_group("rg"))
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while controller
        .get_resource_group_runtime_state("rg")
        .map(|state| state.has_limited_burst)
        != Some(burst_limit >= 0)
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the controller never cached rg"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    controller
}

/// Two keyspaces each have a group `rg` with opposite burst settings, and
/// each keyspace's controller has cached its own. A statement reads its own
/// domain's controller in both startup orders. Closing one keyspace's
/// runtime leaves the other keyspace's answer in place.
#[test]
fn each_keyspace_reads_its_own_resource_groups_controller() {
    use tidb_executor::stmt_ctx_build::StmtCtxSession as _;
    let runtime = tidb_kv::driver::tikv_store::store_runtime().unwrap();
    let limited = controller_with_cached_group(&runtime, 1000);
    let unlimited = controller_with_cached_group(&runtime, -1);
    let a = crate::domain::mock_store::MockStoreDomain::create().unwrap();
    let b = crate::domain::mock_store::MockStoreDomain::create().unwrap();
    let has_limited_burst = |domain: &Arc<crate::domain::mock_store::MockStoreDomain>| {
        let session = domain.new_session().unwrap();
        session
            .resource_group_runtime_state()
            .and_then(|state| state("rg"))
    };
    for a_first in [true, false] {
        if a_first {
            bind_resource_groups_controller(a.factory(), &limited);
            bind_resource_groups_controller(b.factory(), &unlimited);
        } else {
            bind_resource_groups_controller(b.factory(), &unlimited);
            bind_resource_groups_controller(a.factory(), &limited);
        }
        assert_eq!(
            (has_limited_burst(&a), has_limited_burst(&b)),
            (Some(true), Some(false)),
            "A bound first: {a_first}"
        );
    }
    // Closing A's runtime stops its controllers; B keeps its own.
    drop(a);
    runtime.block_on(limited.stop()).unwrap();
    assert_eq!(has_limited_burst(&b), Some(false));
    runtime.block_on(unlimited.stop()).unwrap();
}

/// A statement's runaway settings come from the controller's cache when the
/// group is cached (Go `GetResourceGroup`'s first branch) and are the ones
/// the blocking lookup returns; a group the cache lacks takes that lookup.
#[test]
fn runaway_settings_read_the_cached_group_in_place() {
    use tidb_kv::driver::tikv_store::{TikvStore, store_runtime};
    use tidb_resourcegroup_runaway::ResourceGroupsController as _;
    let runtime = store_runtime().unwrap();
    let pd = Arc::new(tikv_client::mock::MockPdClient::default());
    let inner = runtime
        .go_block_on(tikv_client::tikv::KvStore::new_with_pd_client(
            pd,
            Arc::new(tikv_client::tikv::MockSafePointKv::new()),
            tikv_client::Config::default(),
        ))
        .unwrap();
    let store = TikvStore::new(Arc::clone(&runtime), inner);
    let provider = Arc::new(PolicyProvider::default());
    let settings = tikv_client::proto::resource_manager::RunawaySettings::default();
    for (name, runaway) in [("limited", Some(settings.clone())), ("plain", None)] {
        runtime
            .go_block_on(ResourceGroupProvider::add_resource_group(
                &*provider,
                ResourceGroup {
                    name: name.into(),
                    mode: tikv_client::proto::resource_manager::GroupMode::RuMode as i32,
                    r_u_settings: Some(tikv_client::proto::resource_manager::GroupRequestUnitSettings {
                        r_u: Some(tikv_client::proto::resource_manager::TokenBucket {
                            settings: Some(tikv_client::proto::resource_manager::TokenLimitSettings {
                                fill_rate: 1000,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }),
                    }),
                    runaway_settings: runaway,
                    ..Default::default()
                },
            ))
            .unwrap();
    }
    let controller = start_resource_groups_controller_over(&store, 1, provider).unwrap();
    let groups = RunawayResourceGroups { store: store.clone(), controller: Arc::clone(&controller) };
    let through_lookup =
        |name: &str| groups.get_resource_group(name).map(|group| group.map(|group| group.runaway_settings.clone()));

    assert!(controller.cached_resource_group("limited", |_| ()).is_none(), "nothing is cached yet");
    assert_eq!(groups.runaway_settings("limited"), Ok(Some(Some(settings.clone()))));
    assert!(controller.cached_resource_group("limited", |_| ()).is_some(), "the lookup cached the group");
    for name in ["limited", "plain", "missing"] {
        assert_eq!(groups.runaway_settings(name), through_lookup(name), "group {name}");
    }
    assert_eq!(groups.runaway_settings("plain"), Ok(Some(None)));

    stop_resource_groups_controller(&store, &controller);
    runtime.go_block_on(store.store().clone().close()).unwrap();
}
