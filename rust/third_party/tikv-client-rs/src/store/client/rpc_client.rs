// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError};

use crossbeam_utils::sync::ShardedLock;
use tokio::sync::Mutex;

use super::{ClientEventListener, KvClient, KvConnect};
use crate::store::EndpointType;
use crate::util::fx_hash::FxHashMap;
use crate::{Error, Result};

/// client-go `connPool`: the connection to one address, and its version.
struct ConnPool<C> {
    client: C,
    /// `client` as the trait object requests are sent on, one per thread:
    /// each request holds it for its life, so a single one's reference count
    /// would be written four times a request by every thread.
    shared: Box<[Arc<dyn KvClient + Send + Sync>]>,
    ver: u64,
}

const SHARED_THREADS: usize = 32;

impl<C: KvClient + Clone + Send + Sync + 'static> ConnPool<C> {
    fn new(client: C, ver: u64) -> Self {
        let shared = (0..SHARED_THREADS)
            .map(|_| Arc::new(client.clone()) as Arc<dyn KvClient + Send + Sync>)
            .collect();
        ConnPool { client, shared, ver }
    }

    /// The calling thread's handle.
    fn shared(&self) -> Arc<dyn KvClient + Send + Sync> {
        Arc::clone(&self.shared[crate::async_util::thread_token() % SHARED_THREADS])
    }
}

/// client-go `RPCClient`: the connections to the stores, by address.
pub(crate) struct RpcClient<KvC: KvConnect> {
    kv_connect: KvC,
    conn_pools: ShardedLock<FxHashMap<String, ConnPool<KvC::KvClient>>>,
    /// The version of each address's last pool. Its lock is client-go's
    /// `RPCClient` write lock: pools are made and closed under it.
    vers: Mutex<HashMap<String, u64>>,
    is_closed: AtomicBool,
    event_listener: Arc<dyn ClientEventListener>,
}

impl<KvC: KvConnect> RpcClient<KvC> {
    /// `event_listener` is attached to every connection once, on dial.
    pub(crate) fn new(kv_connect: KvC, event_listener: Arc<dyn ClientEventListener>) -> Self {
        RpcClient {
            kv_connect,
            conn_pools: ShardedLock::default(),
            vers: Mutex::default(),
            is_closed: AtomicBool::new(false),
            event_listener,
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.is_closed.load(Ordering::Acquire)
    }

    /// The live connection to `addr`, if there is one.
    fn live<T>(&self, addr: &str, of: impl FnOnce(&ConnPool<KvC::KvClient>) -> T) -> Option<T> {
        let pools = self.conn_pools.read().unwrap_or_else(PoisonError::into_inner);
        pools.get(addr).filter(|pool| pool.client.is_live()).map(of)
    }

    /// [`Self::get_conn_pool`]'s map hit, `None` when `addr` must be dialled.
    pub(crate) fn cached(&self, addr: &str) -> Option<Arc<dyn KvClient + Send + Sync>> {
        self.live(addr, ConnPool::shared)
    }

    /// client-go `getConnPool`, as the trait object requests are sent on.
    pub(crate) async fn shared(&self, addr: &str) -> Result<Arc<dyn KvClient + Send + Sync>> {
        self.check_open()?;
        if let Some(shared) = self.cached(addr) {
            return Ok(shared);
        }
        // A dial is the cold path: behind one box, its future is not part of
        // every routed request's.
        Box::pin(self.create_conn_pool(addr, EndpointType::TiKv, ConnPool::shared)).await
    }

    /// client-go `getConnPool`: the connection to `addr`, dialled for
    /// `store_type` when there is none.
    pub(crate) async fn get_conn_pool(&self, addr: &str, store_type: EndpointType) -> Result<KvC::KvClient> {
        self.check_open()?;
        if let Some(client) = self.live(addr, |pool| pool.client.clone()) {
            return Ok(client);
        }
        self.create_conn_pool(addr, store_type, |pool| pool.client.clone()).await
    }

    fn check_open(&self) -> Result<()> {
        if self.is_closed() {
            return Err(Error::StringError("rpc client is closed".to_owned()));
        }
        Ok(())
    }

    /// client-go `createConnPool`.
    async fn create_conn_pool<T>(
        &self,
        addr: &str,
        store_type: EndpointType,
        of: impl Fn(&ConnPool<KvC::KvClient>) -> T,
    ) -> Result<T> {
        let mut vers = self.vers.lock().await;
        self.check_open()?;
        if let Some(pool) = self.live(addr, &of) {
            return Ok(pool);
        }
        // client-go `recycleIdleConnArray`: an idle pool is closed and the
        // request gets a new one.
        self.close_pool(addr, |pool| !pool.client.is_live());
        let client = self.kv_connect.connect_with_store_type(addr, store_type).await?;
        let ver = vers.get(addr).copied().unwrap_or(0).wrapping_add(1);
        vers.insert(addr.to_owned(), ver);
        let client = client.with_connection_info(addr.to_owned(), ver);
        client.set_event_listener(Arc::clone(&self.event_listener));
        let pool = ConnPool::new(client, ver);
        let made = of(&pool);
        self.conn_pools.write().unwrap_or_else(PoisonError::into_inner).insert(addr.to_owned(), pool);
        Ok(made)
    }

    fn close_pool(&self, addr: &str, retire: impl FnOnce(&ConnPool<KvC::KvClient>) -> bool) {
        let retired = {
            let mut pools = self.conn_pools.write().unwrap_or_else(PoisonError::into_inner);
            if pools.get(addr).is_some_and(retire) { pools.remove(addr) } else { None }
        };
        if let Some(retired) = retired {
            retired.client.close();
        }
    }

    /// client-go `CloseAddrVer`: closes the connection to `addr` unless it is
    /// newer than `ver`.
    pub(crate) async fn close_addr_ver(&self, addr: &str, ver: u64) {
        let _vers = self.vers.lock().await;
        self.close_pool(addr, |pool| pool.ver <= ver);
    }

    /// client-go `CloseAddr`.
    pub(crate) async fn close_addr(&self, addr: &str) {
        self.close_addr_ver(addr, u64::MAX).await;
    }

    /// Refuses requests from now on; [`Self::close`] closes the connections.
    pub(crate) fn refuse(&self) {
        self.is_closed.store(true, Ordering::Release);
    }

    /// client-go `Close`.
    pub(crate) async fn close(&self) {
        self.refuse();
        let _vers = self.vers.lock().await;
        let retired = std::mem::take(&mut *self.conn_pools.write().unwrap_or_else(PoisonError::into_inner));
        for pool in retired.into_values() {
            pool.client.close();
        }
    }

    /// The version of the connection to `addr`.
    #[cfg(test)]
    pub(crate) fn ver(&self, addr: &str) -> Option<u64> {
        self.conn_pools.read().unwrap().get(addr).map(|pool| pool.ver)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock::MockKvClient;

    /// A thread always gets its own handle, whose reference count no other
    /// thread's requests write.
    #[test]
    fn each_thread_takes_its_own_handle_of_a_connection() {
        let pool = ConnPool::new(MockKvClient::default(), 1);
        let mine = pool.shared();
        assert!(Arc::ptr_eq(&mine, &pool.shared()));
        for (thread, handle) in pool.shared.iter().enumerate() {
            let own = thread == crate::async_util::thread_token() % SHARED_THREADS;
            assert_eq!(Arc::ptr_eq(&mine, handle), own);
            assert_eq!(Arc::strong_count(handle), if own { 2 } else { 1 });
        }
    }
}
