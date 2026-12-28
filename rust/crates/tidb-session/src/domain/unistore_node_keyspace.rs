// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! This branch's inherent `ResourceGroups` methods, kept out of
//! upstream's `new_domain.rs` (`rust/docs/multi-keyspace/CONTRIBUTING.md`, 5.1).

use std::sync::Arc;

use super::ResourceGroups;

impl<S: super::StoreClient> ResourceGroups<S> {
    /// Go `dom.ResourceGroupsController()`: the store's controller.
    #[must_use]
    pub fn controller(
        &self,
    ) -> &Arc<tikv_client::pd_resource_group::controller::ResourceGroupsController> {
        &self.controller
    }
}
