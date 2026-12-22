// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! This branch's inherent `MockStoreDomain` methods, kept out of upstream's
//! `mock_store.rs` (`rust/docs/multi-keyspace/CONTRIBUTING.md`, 5.1).

use std::sync::Arc;

use super::MockStoreDomain;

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
        Arc::clone(self.stack._resource_groups.controller())
    }
}
