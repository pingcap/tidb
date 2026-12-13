// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use super::{Connection, ConnectionInfo, KvClient, KvRpcClient};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::sync::OwnedMutexGuard;

pub(super) enum LocalRoute {
    Reuse(Arc<KvRpcClient>),
    Dial(OwnedMutexGuard<()>),
}

impl Connection {
    /// A worker has one private stream. Keep it for its current store until
    /// retirement. Other stores already have their own shared pools.
    pub(super) fn local_route(&self, identity: &Arc<ConnectionInfo>) -> Option<LocalRoute> {
        let pool = self.pool.borrow();
        if let Some((owner, client)) = pool.as_ref() {
            if !client.is_idle() {
                if Arc::ptr_eq(owner, identity) {
                    return Some(LocalRoute::Reuse(Arc::clone(client)));
                }
                if !owner.closed.load(Ordering::Acquire) {
                    return None;
                }
            }
        }
        // A dial suspends the caller. Other requests on the worker can use
        // their shared pools immediately, even while the first dial is pending.
        self.dial
            .clone()
            .try_lock_owned()
            .ok()
            .map(LocalRoute::Dial)
    }
}
