// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! This branch's tests of each keyspace's resource groups controller, kept out of upstream's
//! `resource_groups_keyspace_test.rs` (`rust/docs/multi-keyspace/CONTRIBUTING.md`, 5.4).

use super::*;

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
            .and_then(|state| state.has_limited_burst("rg"))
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

/// Existing sessions see a replacement in their own domain. A statement
/// that already holds a provider keeps it until the statement finishes.
#[test]
fn replacing_a_domains_ru_version_provider_leaves_other_domains_alone() {
    use tidb_executor::stmt_ctx_build::StmtCtxSession as _;
    use tidb_pd_client::rm_client::RuVersion;

    struct Fixed(RuVersion);
    impl tidb_topsql_stmtstats::RuVersionProvider for Fixed {
        fn get_ru_version(&self) -> RuVersion {
            self.0
        }
    }

    let a = crate::domain::mock_store::MockStoreDomain::create().unwrap();
    let b = crate::domain::mock_store::MockStoreDomain::create().unwrap();
    let first = a.new_session().unwrap();
    let second = b.new_session().unwrap();
    a.factory()
        .install_ru_version_provider(Arc::new(Fixed(RuVersion(1))));
    b.factory()
        .install_ru_version_provider(Arc::new(Fixed(RuVersion(2))));
    let held = first.ru_version_provider().unwrap();
    assert_eq!(first.domain_ru_version(), RuVersion(1));
    assert_eq!(second.domain_ru_version(), RuVersion(2));

    b.factory()
        .install_ru_version_provider(Arc::new(Fixed(RuVersion(1))));
    a.factory()
        .install_ru_version_provider(Arc::new(Fixed(RuVersion(2))));
    assert_eq!(held.get_ru_version(), RuVersion(1));
    assert_eq!(first.domain_ru_version(), RuVersion(2));
    assert_eq!(second.domain_ru_version(), RuVersion(1));
}
