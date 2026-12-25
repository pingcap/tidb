// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! This branch's inherent `NodeConn` methods, kept out of upstream's
//! `cluster_session_node/mod.rs` (`rust/docs/multi-keyspace/CONTRIBUTING.md`, 5.1).

use std::sync::Arc;

use super::NodeConn;

impl NodeConn {
    /// The keyspace this connection acts for (design §6.1): a cross-keyspace
    /// target store's, else its domain's, else its own store's. `None` only
    /// over an API-V1 store.
    pub(crate) fn keyspace_context(&self) -> Option<Arc<tidb_keyspace::KeyspaceContext>> {
        if let Some(target) = &self.cross_ks_store {
            return tidb_keyspace::KeyspaceContext::of_store(
                &target.keyspace,
                target.transactions.keyspace_id(),
            )
            .map(Arc::new);
        }
        if let Some(domain) = &self.domain {
            return domain.keyspace_context().cloned();
        }
        tidb_keyspace::KeyspaceContext::of_store(
            &self.transactions.store_keyspace(),
            self.transactions.keyspace_id(),
        )
        .map(Arc::new)
    }
}
