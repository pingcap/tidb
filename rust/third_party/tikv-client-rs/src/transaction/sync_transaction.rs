use crate::pd::{PdClient, PdRpcClient};
use crate::transaction::sync_client::safe_block_on;
use crate::{
    transaction::Mutation, BoundRange, Key, KvPair, Priority, Result, RpcInterceptorHandle,
    RuDetails, Timestamp, Transaction, Value,
};
use std::sync::Arc;

/// A synchronous transaction.
///
/// This is a wrapper around the async [`Transaction`] that provides blocking methods.
/// All operations block the current thread until completed.
///
/// The PD client is a type parameter, mirroring [`Transaction`], so downstream
/// synchronous consumers (client-go's `KVTxn` is natively synchronous, and
/// TiDB's store driver is written against that shape) can run the same wrapper
/// over an injected in-process client instead of only over a live cluster.
pub struct SyncTransaction<PdC: PdClient = PdRpcClient> {
    inner: Transaction<PdC>,
    runtime: Arc<tokio::runtime::Runtime>,
}

impl<PdC: PdClient> SyncTransaction<PdC> {
    /// Wraps one async transaction with a runtime that blocks on its futures.
    pub fn new(inner: Transaction<PdC>, runtime: Arc<tokio::runtime::Runtime>) -> Self {
        Self { inner, runtime }
    }

    /// client-go `KVTxn.GetUnionStore`, blocking on this wrapper's runtime.
    pub fn get_union_store(&self) -> SyncUnionStore<PdC> {
        SyncUnionStore {
            store: self.inner.get_union_store(),
            runtime: Arc::clone(&self.runtime),
        }
    }

    /// client-go `KVTxn.GetSnapshot`, blocking on this wrapper's runtime.
    pub fn get_snapshot(&self) -> SyncKvSnapshot<PdC> {
        SyncKvSnapshot {
            snapshot: Arc::clone(self.inner.get_snapshot()),
            runtime: Arc::clone(&self.runtime),
        }
    }

    /// Borrows the underlying transaction for immutable buffer inspection.
    pub fn inner(&self) -> &Transaction<PdC> {
        &self.inner
    }

    /// Borrows the wrapped asynchronous transaction.
    pub fn inner_mut(&mut self) -> &mut Transaction<PdC> {
        &mut self.inner
    }

    /// Runs one synchronous transaction operation (Go's `KVTxn` call) inside
    /// this wrapper's runtime, whose reactor its waits use off a goroutine.
    pub fn run_blocking<T>(&mut self, operation: impl FnOnce(&mut Transaction<PdC>) -> Result<T>) -> Result<T> {
        let inner = &mut self.inner;
        crate::transaction::sync_client::in_runtime_unless_goroutine(&self.runtime, move || operation(inner))
    }

    /// Runs one asynchronous transaction operation to completion on this
    /// wrapper's runtime, under the same nested-runtime guard as every other
    /// method here.
    ///
    /// The blocking methods below cover client-go's `KVTxn` surface; this is
    /// the escape hatch for the option-carrying variants (mutation
    /// assertions, prewrite constraint checks) that a store driver needs
    /// without having to build a second runtime beside this one.
    #[inline(always)]
    pub fn block_on<'a, F, T>(
        &'a mut self,
        operation: impl FnOnce(&'a mut Transaction<PdC>) -> F,
    ) -> Result<T>
    where
        F: std::future::Future<Output = Result<T>> + 'a,
    {
        safe_block_on(&self.runtime, operation(&mut self.inner))
    }

    /// Set the priority for subsequent read and write requests.
    pub fn set_priority(&mut self, priority: Priority) {
        self.inner.set_priority(priority);
    }

    /// Replace the RPC interceptor used by this transaction.
    pub fn set_rpc_interceptor(&mut self, interceptor: RpcInterceptorHandle) {
        self.inner.set_rpc_interceptor(interceptor);
    }

    /// Add an RPC interceptor after the existing transaction chain.
    pub fn add_rpc_interceptor(&mut self, interceptor: RpcInterceptorHandle) {
        self.inner.add_rpc_interceptor(interceptor);
    }

    /// Assign the source-compatible resource group to subsequent transaction RPCs.
    pub fn set_resource_group_name(&mut self, resource_group_name: impl Into<String>) {
        self.inner.set_resource_group_name(resource_group_name);
    }

    /// Attach a PD resource-group controller to subsequent transaction RPCs.
    pub fn set_resource_control(&mut self, controller: crate::ResourceGroupControllerHandle) {
        self.inner.set_resource_control(controller);
    }

    /// Attach resource-unit accounting to subsequent transaction RPCs.
    pub fn set_ru_details(&mut self, ru_details: Arc<RuDetails>) {
        self.inner.set_ru_details(ru_details);
    }

    /// Charge subsequent operations to client-go's statement `util.ExecDetails`
    /// (see [`crate::Transaction::set_exec_details`]).
    pub fn set_exec_details(&mut self, exec_details: Arc<crate::util::ExecDetails>) {
        self.inner.set_exec_details(exec_details);
    }

    /// Get the value associated with the given key.
    pub fn get(&mut self, key: impl Into<Key>) -> Result<Option<Value>> {
        safe_block_on(&self.runtime, self.inner.get(key))
    }

    /// Get the value associated with the given key, and lock the key.
    pub fn get_for_update(&mut self, key: impl Into<Key>) -> Result<Option<Value>> {
        safe_block_on(&self.runtime, self.inner.get_for_update(key))
    }

    /// Check if the given key exists.
    pub fn key_exists(&mut self, key: impl Into<Key>) -> Result<bool> {
        safe_block_on(&self.runtime, self.inner.key_exists(key))
    }

    /// Get the values associated with the given keys.
    pub fn batch_get(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
    ) -> Result<impl Iterator<Item = KvPair>> {
        safe_block_on(&self.runtime, self.inner.batch_get(keys))
    }

    /// Get the values associated with the given keys, and lock the keys.
    pub fn batch_get_for_update(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
    ) -> Result<Vec<KvPair>> {
        safe_block_on(&self.runtime, self.inner.batch_get_for_update(keys))
    }

    /// Scan a range and return the key-value pairs.
    pub fn scan(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = KvPair>> {
        safe_block_on(&self.runtime, self.inner.scan(range, limit))
    }

    /// Scan a range and return only the keys.
    pub fn scan_keys(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = Key>> {
        safe_block_on(&self.runtime, self.inner.scan_keys(range, limit))
    }

    /// Scan a range in reverse order.
    pub fn scan_reverse(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = KvPair>> {
        safe_block_on(&self.runtime, self.inner.scan_reverse(range, limit))
    }

    /// Scan keys in a range in reverse order.
    pub fn scan_keys_reverse(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = Key>> {
        safe_block_on(&self.runtime, self.inner.scan_keys_reverse(range, limit))
    }

    /// Set the value associated with the given key.
    pub fn put(&mut self, key: impl Into<Key>, value: impl Into<Value>) -> Result<()> {
        safe_block_on(&self.runtime, self.inner.put(key, value))
    }

    /// Insert the key-value pair. Returns an error if the key already exists.
    pub fn insert(&mut self, key: impl Into<Key>, value: impl Into<Value>) -> Result<()> {
        safe_block_on(&self.runtime, self.inner.insert(key, value))
    }

    /// Delete the given key.
    pub fn delete(&mut self, key: impl Into<Key>) -> Result<()> {
        safe_block_on(&self.runtime, self.inner.delete(key))
    }

    /// Apply multiple mutations atomically.
    pub fn batch_mutate(&mut self, mutations: impl IntoIterator<Item = Mutation>) -> Result<()> {
        safe_block_on(&self.runtime, self.inner.batch_mutate(mutations))
    }

    /// Returns the exact staged MemDB used by reads and commit.
    pub fn get_mem_buffer(&mut self) -> &Arc<crate::transaction::unionstore::MemDb> {
        self.inner.get_mem_buffer()
    }

    /// Lock the given keys without associating any values.
    pub fn lock_keys(&mut self, keys: impl IntoIterator<Item = impl Into<Key>>) -> Result<()> {
        safe_block_on(&self.runtime, self.inner.lock_keys(keys))
    }

    /// Commit the transaction.
    pub fn commit(&mut self) -> Result<Option<Timestamp>> {
        safe_block_on(&self.runtime, self.inner.commit())
    }

    /// Rollback the transaction.
    pub fn rollback(&mut self) -> Result<()> {
        safe_block_on(&self.runtime, self.inner.rollback())
    }

    /// Send a heart beat message to keep the transaction alive.
    pub fn send_heart_beat(&mut self) -> Result<u64> {
        safe_block_on(&self.runtime, self.inner.send_heart_beat())
    }
}

/// A transaction's [`crate::KvSnapshot`] with blocking reads: client-go's
/// `KVSnapshot` is natively synchronous, and its readers share it.
pub struct SyncKvSnapshot<PdC: PdClient = PdRpcClient> {
    snapshot: Arc<crate::KvSnapshot<PdC>>,
    runtime: Arc<tokio::runtime::Runtime>,
}

impl<PdC: PdClient> Clone for SyncKvSnapshot<PdC> {
    fn clone(&self) -> Self {
        Self {
            snapshot: Arc::clone(&self.snapshot),
            runtime: Arc::clone(&self.runtime),
        }
    }
}

impl<PdC: PdClient> SyncKvSnapshot<PdC> {
    /// `snapshot` with blocking reads on `runtime`: a snapshot read without a
    /// transaction ([`crate::transaction::Client::read_only_kv_snapshot`]).
    pub fn new(
        snapshot: Arc<crate::KvSnapshot<PdC>>,
        runtime: Arc<tokio::runtime::Runtime>,
    ) -> Self {
        Self { snapshot, runtime }
    }

    /// The snapshot, for its settings.
    pub fn inner(&self) -> &Arc<crate::KvSnapshot<PdC>> {
        &self.snapshot
    }

    /// Runs one async operation on the snapshot, blocking on the runtime, as
    /// [`SyncUnionStore::block_on`] runs a transaction's reads.
    pub fn block_on<'a, F, T>(
        &'a self,
        operation: impl FnOnce(&'a crate::KvSnapshot<PdC>) -> F,
    ) -> Result<T>
    where
        F: std::future::Future<Output = Result<T>> + 'a,
    {
        safe_block_on(&self.runtime, operation(&self.snapshot))
    }

    /// client-go `KVSnapshot.Get`.
    pub fn get(&self, key: impl Into<Key>) -> Result<Option<Value>> {
        safe_block_on(&self.runtime, self.snapshot.get(key))
    }

    /// client-go `KVSnapshot.BatchGet`.
    pub fn batch_get(&self, keys: impl IntoIterator<Item = impl Into<Key>>) -> Result<Vec<KvPair>> {
        safe_block_on(&self.runtime, self.snapshot.batch_get(keys))
    }

    /// client-go `KVSnapshot.Iter` / `IterReverse` drained to `limit`.
    pub fn scan(&self, range: impl Into<BoundRange>, limit: u32, reverse: bool) -> Result<Vec<KvPair>> {
        safe_block_on(&self.runtime, self.snapshot.scan(range, limit, reverse))
    }
}

/// A transaction's [`crate::UnionStore`] with blocking reads, shared by its
/// readers.
pub struct SyncUnionStore<PdC: PdClient = PdRpcClient> {
    store: crate::UnionStore<PdC>,
    runtime: Arc<tokio::runtime::Runtime>,
}

impl<PdC: PdClient> Clone for SyncUnionStore<PdC> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            runtime: Arc::clone(&self.runtime),
        }
    }
}

impl<PdC: PdClient> SyncUnionStore<PdC> {
    /// The store, for its snapshot's settings.
    pub fn inner(&self) -> &crate::UnionStore<PdC> {
        &self.store
    }

    /// The same MemDB read through `snapshot` (client-go `NewUnionStore`
    /// over a snapshot at another version): a reader at a timestamp other
    /// than this store's reads its own snapshot instead of moving this one
    /// (`KVSnapshot.SetSnapshotTS`) under the store's other readers.
    pub fn with_snapshot(&self, snapshot: Arc<crate::transaction::KvSnapshot<PdC>>) -> Self {
        Self {
            store: match self.store.get_mem_buffer() {
                Some(memdb) => crate::UnionStore::new(Arc::clone(memdb), snapshot, self.store.keyspace()),
                None => crate::UnionStore::over_snapshot(snapshot, self.store.keyspace()),
            },
            runtime: Arc::clone(&self.runtime),
        }
    }

    /// client-go `KVStore.GetSnapshot` read through a union store: `snapshot`
    /// with no MemDB, for a reader that buffers no writes (a MaxTS
    /// point read needs no transaction).
    pub fn over_snapshot(snapshot: Arc<crate::transaction::KvSnapshot<PdC>>, runtime: Arc<tokio::runtime::Runtime>) -> Self {
        let keyspace = snapshot.keyspace();
        Self {
            store: crate::UnionStore::over_snapshot(snapshot, keyspace),
            runtime,
        }
    }

    /// Runs one synchronous read of the store (Go's `KVUnionStore` call)
    /// inside this wrapper's runtime, whose reactor its waits use off a
    /// goroutine.
    pub fn run_blocking<T>(&self, operation: impl FnOnce(&crate::UnionStore<PdC>) -> Result<T>) -> Result<T> {
        crate::transaction::sync_client::in_runtime_unless_goroutine(&self.runtime, || operation(&self.store))
    }

    /// Runs one read of the store to completion on this wrapper's runtime,
    /// for a caller that wraps the future (a trace span, a ctx).
    #[inline(always)]
    pub fn block_on<'a, F, T>(&'a self, operation: impl FnOnce(&'a crate::UnionStore<PdC>) -> F) -> Result<T>
    where
        F: std::future::Future<Output = Result<T>> + 'a,
    {
        safe_block_on(&self.runtime, operation(&self.store))
    }

    /// client-go `KVUnionStore.Get`.
    pub fn get(&self, key: impl Into<Key>) -> Result<Option<Value>> {
        safe_block_on(&self.runtime, self.store.get(key))
    }

    /// client-go `KVTxn.BatchGet`.
    pub fn batch_get(&self, keys: impl IntoIterator<Item = impl Into<Key>>) -> Result<Vec<KvPair>> {
        safe_block_on(&self.runtime, self.store.batch_get(keys))
    }

    /// client-go `KVUnionStore.Iter` / `IterReverse` drained to `limit`.
    pub fn scan(&self, range: impl Into<BoundRange>, limit: u32, reverse: bool) -> Result<Vec<KvPair>> {
        safe_block_on(&self.runtime, self.store.scan(range, limit, reverse))
    }
}
