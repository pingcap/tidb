// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! This branch's inherent `MockStoreDomain` methods, kept out of upstream's
//! `mock_store.rs` (`rust/docs/multi-keyspace/CONTRIBUTING.md`, 5.1).

use std::sync::Arc;

use super::MockStoreDomain;

/// A keyspace runtime of a multi-keyspace node over mock stores.
pub struct MockTenant {
    // Before the store: a runtime retires its services first.
    _import_store: Option<tidb_vardef::runtime_slot::Bound<dyn tidb_dxf_importinto::ImportStore>>,
    _managers: tidb_dxf_storage::KeyspaceManagers,
    _ext_storage: tidb_vardef::runtime_slot::Bound<tidb_planner_extstore::keyspaces::KeyspaceStorage>,
    store: Arc<MockStoreDomain>,
}

impl std::ops::Deref for MockTenant {
    type Target = Arc<MockStoreDomain>;

    fn deref(&self) -> &Self::Target {
        &self.store
    }
}

impl MockTenant {
    /// Keyspace `keyspace` with its own scope (`VardefSnapshot`), its DXF
    /// task managers over its own store and `system`'s, its external
    /// storage, and `import_store`.
    ///
    /// # Errors
    ///
    /// The store does not boot.
    pub fn open(
        keyspace: &str,
        system: &Arc<MockStoreDomain>,
        import_store: Option<Arc<dyn tidb_dxf_importinto::ImportStore>>,
    ) -> Result<Self, String> {
        Self::open_with_mock_tiflash(keyspace, system, import_store, 0)
    }

    /// [`Self::open`] over a store with `mock_tiflash` TiFlash stores.
    ///
    /// # Errors
    ///
    /// As [`Self::open`].
    pub fn open_with_mock_tiflash(
        keyspace: &str,
        system: &Arc<MockStoreDomain>,
        import_store: Option<Arc<dyn tidb_dxf_importinto::ImportStore>>,
        mock_tiflash: usize,
    ) -> Result<Self, String> {
        let users = super::ConfiguredUserStore::parse("root\t%\tmysql_native_password\t\n")
            .map_err(|error| format!("configured user store: {error:?}"))?
            .with_global_vars(tidb_domain::global_sysvars::GlobalSysvars::new().with_keyspace_vardef());
        let store = MockStoreDomain::create_for_keyspace_with(keyspace, users, mock_tiflash)?;
        let manager = |of: &Arc<MockStoreDomain>| {
            Arc::new(tidb_dxf_storage::TaskManager::new(of.stack.factory.dxf_session_pool()))
        };
        let scope = store.stack.factory.vardef();
        let managers = tidb_dxf_storage::KeyspaceManagers::bind(scope.clone(), manager(&store), manager(system))
            .map_err(|error| error.to_string())?;
        let ext_storage = tidb_planner_extstore::keyspaces::bind_keyspace_storage(scope.clone(), keyspace)?;
        let import_store = import_store.map(|own| tidb_dxf_importinto::bind_import_store(scope, own)).transpose()?;
        Ok(Self { _import_store: import_store, _managers: managers, _ext_storage: ext_storage, store })
    }

    /// Give the test sole control of histogram loading after initial stats
    /// publication. The positive lease still leaves histograms evicted.
    ///
    /// # Errors
    ///
    /// The store is already shared with a session or the loader failed to stop.
    pub fn stop_async_stats_loader(&mut self) -> Result<(), String> {
        let store = Arc::get_mut(&mut self.store).ok_or("stop the loader before opening sessions")?;
        let loader = &mut store.stack.loops.async_stats_loader;
        loader.initialization().wait(|| false);
        loader.shutdown().map_err(|error| error.to_string())
    }

    /// The scope this keyspace's statements enter.
    #[must_use]
    pub fn scope(&self) -> Arc<tidb_vardef::VardefSnapshot> {
        self.store.stack.factory.vardef()
    }
}

impl MockStoreDomain {
    /// Go `dom.InfoSyncer()`: the PD managers this store's sessions and DDL
    /// use (design §6.2), which a test replaces with its own.
    ///
    /// # Panics
    ///
    /// Never: every mock store's domain has one.
    pub fn info_syncer(&self) -> Arc<tidb_domain_infosync::info_syncer::InfoSyncer> {
        Arc::clone(
            self.stack
                .factory
                .info_syncer()
                .expect("a mock store's domain has an info syncer"),
        )
    }

    /// Go `dom.ResourceGroupsController()`: the controller this store's
    /// requests are charged to.
    #[must_use]
    pub fn resource_groups_controller(
        &self,
    ) -> Arc<tikv_client::pd_resource_group::controller::ResourceGroupsController> {
        Arc::clone(self.stack.resource_groups.controller())
    }
}
