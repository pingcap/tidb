// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! client-go `txnkv/txnsnapshot.KVSnapshot` as a point read uses it.

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use crate::backoff::Backoff;
use crate::interceptor::{RpcInterceptorChain, RpcInterceptorHandle};
use crate::kv::{ReplicaReadAdjuster, ReplicaReadConfig, Variables};
use crate::oracle::ReadTimestampValidator;
use crate::pd::{PdClient, PdRpcClient};
use crate::proto::kvrpcpb;
use crate::proto::pdpb::Timestamp;
use crate::request::{EncodeKeyspace, KeyMode, Keyspace, TruncateKeyspace};
use crate::resource_control::{ResourceControlContextProvider, ResourceGroup, ResourceGroupControllerHandle};
use crate::timestamp::TimestampExt;
use crate::transaction::buffer::{snapshot_cache_entry_size, SNAPSHOT_CACHE_SIZE_LIMIT};
use crate::transaction::transaction::{
    snapshot_read_trace_context_of, snapshot_runtime_interceptor, PointGet,
};
use crate::transaction::{
    Priority, ReadLockContext, RequestSource, ResolveLocksContext, SnapshotResourceGroupTagger,
    SnapshotRuntimeStats, SnapshotVisibilityValidator, TransactionResourceGroupTagger,
};
use crate::{Key, Result, Value, ValueEntry};

/// client-go `txnsnapshot.KVSnapshot`: reads at one version through the
/// store, with the settings a statement gives it and no transaction around
/// it. [`crate::TransactionClient::kv_snapshot`] (`KVStore.GetSnapshot`)
/// makes one.
///
/// A [`crate::Transaction`] also carries a write buffer, its commit state
/// and its own lock and heartbeat bookkeeping. A statement that only reads
/// at one version, as Go's point read at `MaxUint64` does, reads through
/// this instead. Its settings and their setters are the snapshot half of
/// [`crate::Transaction`]'s, and its [`Self::get`] sends the same request.
pub struct KvSnapshot<PdC: PdClient = PdRpcClient> {
    /// client-go `KVSnapshot.store`: the store every snapshot of one client
    /// shares, one count per snapshot.
    store: Arc<SnapshotStore<PdC>>,
    /// client-go `KVSnapshot.mu`: the settings its setters change and the
    /// read cache. A read copies what it needs under the read lock and runs
    /// its RPC without it.
    mu: RwLock<KvSnapshotMu>,
}

/// client-go `KVStore` as a snapshot reads it: the PD/KV client, the
/// keyspace, the lock resolver and the read-timestamp validator. A client
/// builds it once ([`crate::TransactionClient`]); its snapshots share it, as
/// client-go's snapshots share their `*KVStore`.
pub(crate) struct SnapshotStore<PdC: PdClient> {
    pub(crate) rpc: Arc<PdC>,
    pub(crate) keyspace: Keyspace,
    pub(crate) keyspace_name: Option<String>,
    pub(crate) lock_resolver_context: ResolveLocksContext,
    pub(crate) read_timestamp_validator: Option<Arc<dyn ReadTimestampValidator>>,
}

/// The ctx client-go's `KVSnapshot.SetScanContext` binds to a snapshot's
/// iterators: what the statement's `ctx` carries.
#[derive(Clone, Default)]
pub struct ScanContext {
    /// The trace ID and values of the ctx.
    pub caller: crate::trace::TraceContext,
    /// client-go `util.RUDetailsCtxKey`.
    pub ru_details: Option<Arc<crate::RuDetails>>,
    /// client-go `util.ExecDetailsKey`.
    pub exec_details: Option<Arc<crate::util::ExecDetails>>,
}

/// client-go `KVSnapshot.mu` (and the settings Go's setters write beside
/// it, which a statement sets before its readers start).
struct KvSnapshotMu {
    timestamp: Timestamp,
    lock_backoff: Backoff,
    region_backoff: Backoff,
    /// A validator set on this snapshot over the store's.
    read_timestamp_validator: Option<Arc<dyn ReadTimestampValidator>>,
    visibility_validator: Option<Arc<dyn SnapshotVisibilityValidator>>,
    /// A lock resolver context set on this snapshot over the store's.
    lock_resolver_context: Option<ResolveLocksContext>,
    priority: Priority,
    rpc_interceptor: Option<RpcInterceptorChain>,
    runtime_stats: Option<Arc<SnapshotRuntimeStats>>,
    /// The chains a read's and a scan's requests run, built from
    /// `rpc_interceptor` and `runtime_stats` by the first read after either
    /// changes rather than for every read.
    read_interceptors: ReadInterceptors,
    variables: Arc<Variables>,
    resource_group_name: Option<String>,
    snapshot_resource_group_name: Option<String>,
    resource_context: Option<ResourceControlContextProvider>,
    resource_control: Option<ResourceGroupControllerHandle>,
    ru_details: Option<Arc<crate::RuDetails>>,
    exec_details: Option<Arc<crate::util::ExecDetails>>,
    caller_context: Option<crate::trace::TraceContext>,
    scan_context: Option<ScanContext>,
    replica_read_config: ReplicaReadConfig,
    replica_read_adjuster: Option<ReplicaReadAdjuster>,
    not_fill_cache: bool,
    isolation_level: kvrpcpb::IsolationLevel,
    task_id: u64,
    resource_group_tag: Option<Vec<u8>>,
    resource_group_tagger: Option<SnapshotResourceGroupTagger>,
    transaction_resource_group_tagger: Option<TransactionResourceGroupTagger>,
    read_timeout: Option<Duration>,
    read_replica_scope: std::borrow::Cow<'static, str>,
    read_lock_context: ReadLockContext,
    request_source: RequestSource,
    enable_async_batch_get: bool,
    sample_step: u32,
    key_only: bool,
    scan_batch_size: u32,
    cache: SnapshotCache,
}

impl KvSnapshotMu {
    fn resource_group(&self) -> ResourceGroup<'_> {
        ResourceGroup {
            name: self.snapshot_resource_group_name.as_deref().or(self.resource_group_name.as_deref()),
            provider: self.resource_context.as_ref(),
        }
    }

    /// Drops the cached chains so the next read builds them from the
    /// current settings.
    fn refresh_read_interceptors(&mut self) {
        self.read_interceptors = ReadInterceptors::default();
    }

    /// The chain a Get or BatchGet runs: the snapshot's own chain, with the
    /// snapshot-read hook (read SLI and runtime statistics).
    fn get_interceptors(&self) -> RpcInterceptorChain {
        self.get_interceptors_ref().clone()
    }

    fn get_interceptors_ref(&self) -> &RpcInterceptorChain {
        self.read_interceptors
            .get
            .get_or_init(|| read_chain(self.rpc_interceptor.clone(), self.runtime_stats.clone()))
    }

    /// The chain a scan runs: the snapshot's own chain, with the
    /// snapshot-read hook (read SLI only).
    fn scan_interceptors(&self) -> RpcInterceptorChain {
        self.read_interceptors
            .scan
            .get_or_init(|| read_chain(self.rpc_interceptor.clone(), None))
            .clone()
    }
}

/// The interceptor chains of a snapshot's requests
/// ([`snapshot_runtime_interceptor`]), built by the first read after the
/// snapshot's interceptor or statistics settings change rather than for
/// every read.
#[derive(Default)]
struct ReadInterceptors {
    get: OnceLock<RpcInterceptorChain>,
    scan: OnceLock<RpcInterceptorChain>,
}

fn read_chain(
    rpc_interceptor: Option<RpcInterceptorChain>,
    runtime_stats: Option<Arc<SnapshotRuntimeStats>>,
) -> RpcInterceptorChain {
    snapshot_runtime_interceptor(rpc_interceptor, runtime_stats)
        .expect("a snapshot read always carries the snapshot-read hook")
}

/// client-go `KVSnapshot.mu.cached`, `cachedSize` and `hitCnt`: the entries
/// the snapshot read, keyed by physical key; `None` is a key that does not
/// exist.
#[derive(Default)]
struct SnapshotCache {
    cached: BTreeMap<Key, Option<ValueEntry>>,
    cached_size: i64,
    /// Counted under the read lock.
    hit_cnt: std::sync::atomic::AtomicI64,
}

impl SnapshotCache {
    /// client-go `getSnapCacheWithoutLock`, counting the hit
    /// (`atomic.AddInt64(&s.mu.hitCnt, 1)`): a cached entry without a commit
    /// timestamp cannot answer a read that needs one.
    fn get(&self, key: &Key, return_commit_ts: bool) -> Option<Option<ValueEntry>> {
        let value = self.cached.get(key)?;
        if value
            .as_ref()
            .is_some_and(|value| return_commit_ts && value.commit_ts == 0)
        {
            return None;
        }
        self.hit_cnt.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Some(value.as_ref().map(|value| {
            let mut value = value.clone();
            if !return_commit_ts {
                value.commit_ts = 0;
            }
            value
        }))
    }

    /// client-go `UpdateSnapshotCache(keys, m)` after a BatchGet: every key
    /// read, a missing one cached as absent; past the size limit, entries
    /// the read did not find are evicted. The key bytes are charged on every
    /// update and the old entry's value only on replacement, as Go's.
    fn update(&mut self, keys: &[Key], values: &BTreeMap<Key, ValueEntry>) {
        self.update_with_limit(keys, values, SNAPSHOT_CACHE_SIZE_LIMIT);
    }

    fn update_with_limit(&mut self, keys: &[Key], values: &BTreeMap<Key, ValueEntry>, limit: i64) {
        for key in keys {
            self.insert(key.clone(), values.get(key).cloned());
        }
        self.evict_unneeded(|key| values.contains_key(key), limit);
    }

    /// client-go `UpdateSnapshotCache([k], {k: entry})` after a Get: the key
    /// is needed whether or not it exists.
    fn update_point(&mut self, key: Key, value: Option<ValueEntry>) {
        self.update_point_with_limit(key, value, SNAPSHOT_CACHE_SIZE_LIMIT);
    }

    fn update_point_with_limit(&mut self, key: Key, value: Option<ValueEntry>, limit: i64) {
        let added = snapshot_cache_entry_size(&key, &value);
        if self.cached_size.saturating_add(added) < limit {
            self.insert(key, value);
            return;
        }
        self.insert(key.clone(), value);
        self.evict_unneeded(|cached| *cached == key, limit);
    }

    fn insert(&mut self, key: Key, value: Option<ValueEntry>) {
        self.cached_size += snapshot_cache_entry_size(&key, &value);
        if let Some(old) = self.cached.insert(key, value) {
            self.cached_size -= old
                .as_ref()
                .map_or(std::mem::size_of::<ValueEntry>() as i64, |value| value.size() as i64);
        }
    }

    fn evict_unneeded(&mut self, needed: impl Fn(&Key) -> bool, limit: i64) {
        if self.cached_size < limit {
            return;
        }
        let evictable = self
            .cached
            .keys()
            .filter(|cached| !needed(cached))
            .cloned()
            .collect::<Vec<_>>();
        for evicted in evictable {
            if let Some(value) = self.cached.remove(&evicted) {
                self.cached_size -= snapshot_cache_entry_size(&evicted, &value);
            }
            if self.cached_size < limit {
                break;
            }
        }
    }

    /// client-go `CleanCache`: the key bytes are charged even for an absent
    /// key.
    fn clean(&mut self, keys: impl IntoIterator<Item = Key>) {
        for key in keys {
            self.cached_size -= key.len() as i64;
            if let Some(value) = self.cached.remove(&key) {
                self.cached_size -= value
                    .as_ref()
                    .map_or(std::mem::size_of::<ValueEntry>() as i64, |value| value.size() as i64);
            }
        }
    }
}

impl<PdC: PdClient> KvSnapshot<PdC> {
    /// A snapshot at `timestamp` over an injected PD/KV client, with the
    /// store's lock resolver and read validation, and every other setting at
    /// the default an optimistic [`crate::Transaction`] starts with.
    ///
    /// [`crate::TransactionClient::kv_snapshot`] builds one for its store;
    /// like [`crate::Transaction::new`], this serves embedded and
    /// in-process stores that hold their own PD/KV client.
    #[doc(hidden)]
    pub fn new(
        timestamp: Timestamp,
        rpc: Arc<PdC>,
        keyspace: Keyspace,
        keyspace_name: Option<String>,
        lock_resolver_context: ResolveLocksContext,
        read_timestamp_validator: Option<Arc<dyn ReadTimestampValidator>>,
        visibility_validator: Option<Arc<dyn SnapshotVisibilityValidator>>,
    ) -> Self {
        let store = Arc::new(SnapshotStore {
            rpc,
            keyspace,
            keyspace_name,
            lock_resolver_context,
            read_timestamp_validator,
        });
        Self::over_store(timestamp, store, visibility_validator)
    }

    /// client-go `KVStore.GetSnapshot(ts)`: a snapshot at `timestamp` over
    /// `store`, every setting at the default an optimistic
    /// [`crate::Transaction`] starts with.
    pub(crate) fn over_store(
        timestamp: Timestamp,
        store: Arc<SnapshotStore<PdC>>,
        visibility_validator: Option<Arc<dyn SnapshotVisibilityValidator>>,
    ) -> Self {
        // client-go `NewTiKVSnapshot`'s sanity check.
        let version = timestamp.version();
        assert!(
            version < i64::MAX as u64 || version == u64::MAX,
            "try to get snapshot with a large ts {version}"
        );
        KvSnapshot {
            store,
            mu: RwLock::new(KvSnapshotMu {
                timestamp,
                // An optimistic transaction's (`TransactionOptions::new_optimistic`).
                lock_backoff: crate::request::RetryOptions::default_optimistic().lock_backoff,
                region_backoff: crate::request::RetryOptions::default_optimistic().region_backoff,
                read_timestamp_validator: None,
                visibility_validator,
                lock_resolver_context: None,
                priority: Priority::Normal,
                rpc_interceptor: None,
                runtime_stats: None,
                read_interceptors: ReadInterceptors::default(),
                variables: crate::kv::default_variables(),
                resource_group_name: None,
                snapshot_resource_group_name: None,
                resource_context: None,
                resource_control: None,
                ru_details: None,
                exec_details: None,
                caller_context: None,
                scan_context: None,
                replica_read_config: ReplicaReadConfig::default(),
                replica_read_adjuster: None,
                not_fill_cache: false,
                isolation_level: kvrpcpb::IsolationLevel::Si,
                task_id: 0,
                resource_group_tag: None,
                resource_group_tagger: None,
                transaction_resource_group_tagger: None,
                read_timeout: None,
                read_replica_scope: std::borrow::Cow::Borrowed(""),
                read_lock_context: ReadLockContext::default(),
                request_source: RequestSource::default(),
                enable_async_batch_get: false,
                sample_step: 0,
                key_only: false,
                scan_batch_size: crate::transaction::transaction::DEFAULT_SNAPSHOT_SCAN_BATCH_SIZE,
                cache: SnapshotCache::default(),
            }),
        }
    }

    /// The keyspace the snapshot's store reads.
    pub(crate) fn keyspace(&self) -> Keyspace {
        self.store.keyspace
    }

    /// The snapshot's read-timestamp validator: its own, else the store's.
    fn read_timestamp_validator<'a>(&'a self, mu: &'a KvSnapshotMu) -> Option<&'a Arc<dyn ReadTimestampValidator>> {
        mu.read_timestamp_validator.as_ref().or(self.store.read_timestamp_validator.as_ref())
    }

    /// The snapshot's lock resolver context: its own, else the store's.
    fn lock_resolver_context<'a>(&'a self, mu: &'a KvSnapshotMu) -> &'a ResolveLocksContext {
        mu.lock_resolver_context.as_ref().unwrap_or(&self.store.lock_resolver_context)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_for_transaction(
        timestamp: Timestamp,
        store: Arc<SnapshotStore<PdC>>,
        lock_backoff: Backoff,
        region_backoff: Backoff,
        priority: Priority,
        read_lock_context: ReadLockContext,
        visibility_validator: Option<Arc<dyn SnapshotVisibilityValidator>>,
        enable_async_batch_get: bool,
    ) -> Self {
        let version = timestamp.version();
        assert!(
            version < i64::MAX as u64 || version == u64::MAX,
            "try to get snapshot with a large ts {version}"
        );
        KvSnapshot {
            store,
            mu: RwLock::new(KvSnapshotMu {
                timestamp,
                lock_backoff,
                region_backoff,
                read_timestamp_validator: None,
                visibility_validator,
                lock_resolver_context: None,
                priority,
                rpc_interceptor: None,
                runtime_stats: None,
                read_interceptors: ReadInterceptors::default(),
                variables: crate::kv::default_variables(),
                resource_group_name: None,
                snapshot_resource_group_name: None,
                resource_context: None,
                resource_control: None,
                ru_details: None,
                exec_details: None,
                caller_context: None,
                scan_context: None,
                replica_read_config: ReplicaReadConfig::default(),
                replica_read_adjuster: None,
                not_fill_cache: false,
                isolation_level: kvrpcpb::IsolationLevel::Si,
                task_id: 0,
                resource_group_tag: None,
                resource_group_tagger: None,
                transaction_resource_group_tagger: None,
                read_timeout: None,
                read_replica_scope: std::borrow::Cow::Borrowed(""),
                read_lock_context,
                request_source: RequestSource::default(),
                enable_async_batch_get,
                sample_step: 0,
                key_only: false,
                scan_batch_size: crate::transaction::transaction::DEFAULT_SNAPSHOT_SCAN_BATCH_SIZE,
                cache: SnapshotCache::default(),
            }),
        }
    }

    /// client-go `KVSnapshot.Get`: the value of `key` at the snapshot's
    /// version, from the snapshot's cache or else read from TiKV, resolving
    /// the locks the read meets. A read at `u64::MAX` is never cached.
    pub async fn get(&self, key: impl Into<Key>) -> Result<Option<Value>>
    where
        PdC: 'static,
    {
        Ok(self.get_with_options(key, &[]).await?.map(|entry| entry.value))
    }

    /// client-go `KVSnapshot.Get` with `GetOption`s: with
    /// [`crate::GetOption::ReturnCommitTs`] the entry carries TiKV's commit
    /// timestamp, and a cached entry without one is read again.
    #[inline]
    pub async fn get_with_options(
        &self,
        key: impl Into<Key>,
        options: &[crate::GetOption],
    ) -> Result<Option<ValueEntry>>
    where
        PdC: 'static,
    {
        let key = key.into();
        crate::go::run_sync(|| self.get_blocking(key, options))
    }

    /// client-go `KVSnapshot.Get` on the caller's goroutine (Part F of the
    /// go-shaped hot path plan): the snapshot cache, then the direct first
    /// pass built under the statement's trace scope and run outside it, the
    /// goroutine parked on the reply. A response the retry layers handle, a
    /// key the first pass hands back, and a read the first pass does not
    /// take (follower or stale reads, a client span) continue in the async
    /// Get, waited for on the goroutine.
    pub fn get_blocking(
        &self,
        key: impl Into<Key>,
        options: &[crate::GetOption],
    ) -> Result<Option<ValueEntry>>
    where
        PdC: 'static,
    {
        let key = key.into();
        let mut get_options = crate::kv::GetOptions::default();
        get_options.apply(options);
        let return_commit_ts = get_options.return_commit_ts();
        let mut key = key.encode_keyspace(self.store.keyspace, KeyMode::Txn);
        // client-go `KVSnapshot.get`'s loop, first pass: the request sent on
        // the key's region with no retry machinery around it. Anything but an
        // answer hands the key to the request plan below.
        let direct = {
            let mu = self.read_mu();
            let internal = mu.request_source.is_internal();
            if let Some(entry) = mu.cache.get(&key, return_commit_ts) {
                drop(mu);
                let _timer = crate::stats::txn_command_timer("get", internal);
                return Ok(entry);
            }
            let leader_read = !mu.replica_read_config.read_type.is_follower_read()
                && !mu.replica_read_config.stale_read;
            if leader_read && crate::trace::current_client_span_context().is_none() {
                let trace = snapshot_read_trace_context_of(
                    mu.exec_details.as_ref(),
                    mu.caller_context.as_ref(),
                    mu.timestamp.version(),
                );
                let resource_group = mu.resource_group();
                // `UpdateSnapshotCache` needs the key the request takes; a
                // read at `MaxUint64` reads the latest data and is not cached.
                let cache_key = (mu.timestamp.version() != u64::MAX).then(|| key.clone());
                let request_key = std::mem::take(&mut key);
                let build = || {
                    PointGet::run_entry_direct_blocking(
                        self.store.rpc.clone(),
                        self.store.keyspace,
                        self.store.keyspace_name.as_deref(),
                        &mu.timestamp,
                        Some(mu.get_interceptors_ref()),
                        mu.runtime_stats.as_ref(),
                        &mu.variables,
                        resource_group,
                        mu.resource_control.as_ref(),
                        mu.ru_details.as_ref(),
                        mu.priority,
                        mu.not_fill_cache,
                        mu.isolation_level,
                        mu.task_id,
                        mu.resource_group_tag.as_ref(),
                        mu.resource_group_tagger.as_ref(),
                        mu.transaction_resource_group_tagger.as_ref(),
                        mu.read_timeout,
                        self.read_timestamp_validator(&mu),
                        mu.visibility_validator.clone(),
                        &mu.read_replica_scope,
                        mu.replica_read_config.clone(),
                        &mu.read_lock_context,
                        mu.request_source.get_request_source(),
                        request_key,
                        return_commit_ts,
                    )
                };
                let read = match &trace {
                    Some(statement) => crate::trace::with_trace_context_sync(statement.clone(), build),
                    None => build(),
                };
                Some((internal, trace, cache_key, read))
            } else {
                None
            }
        };
        let Some((internal, _trace, cache_key, attempt)) = direct else {
            return crate::go::block_on(self.get_planned(key, return_commit_ts, None));
        };
        let timer = crate::stats::txn_command_timer("get", internal);
        match attempt.run()? {
            crate::transaction::transaction::DirectGet::Done(entry) => {
                if let Some(cache_key) = cache_key {
                    self.write_mu().cache.update_point(cache_key, entry.clone());
                }
                crate::transaction::transaction::ensure_snapshot_commit_ts(return_commit_ts, entry.as_ref())?;
                drop(timer);
                Ok(entry.map(|mut entry| {
                    if !return_commit_ts {
                        entry.commit_ts = 0;
                    }
                    entry
                }))
            }
            crate::transaction::transaction::DirectGet::Resume(resume) => {
                let entry = crate::go::block_on(self.get_resumed(*resume, cache_key, return_commit_ts));
                drop(timer);
                entry
            }
            crate::transaction::transaction::DirectGet::Retry(returned) => {
                crate::go::block_on(self.get_planned(returned, return_commit_ts, Some(timer)))
            }
        }
    }

    /// client-go `KVSnapshot.get`'s loop from the direct pass's first
    /// response on, under the statement's trace scope.
    async fn get_resumed(
        &self,
        resume: crate::transaction::transaction::DirectGetResume<PdC>,
        cache_key: Option<Key>,
        return_commit_ts: bool,
    ) -> Result<Option<ValueEntry>> {
        let (trace, read) = {
            let mu = self.read_mu();
            let trace = snapshot_read_trace_context_of(
                mu.exec_details.as_ref(),
                mu.caller_context.as_ref(),
                mu.timestamp.version(),
            );
            let build = || {
                resume.run(
                    self.store.keyspace,
                    &mu.timestamp,
                    &mu.lock_backoff,
                    mu.runtime_stats.as_ref(),
                    &mu.variables,
                    &mu.read_lock_context,
                    self.lock_resolver_context(&mu),
                )
            };
            let read = match &trace {
                Some(statement) => crate::trace::with_trace_context_sync(statement.clone(), build),
                None => build(),
            };
            (trace, read)
        };
        let entry = match trace {
            Some(trace) => crate::trace::with_trace_context(trace, read).await,
            None => read.await,
        }?;
        if let Some(cache_key) = cache_key {
            self.write_mu().cache.update_point(cache_key, entry.clone());
        }
        crate::transaction::transaction::ensure_snapshot_commit_ts(
            return_commit_ts,
            entry.as_ref(),
        )?;
        Ok(entry.map(|mut entry| {
            if !return_commit_ts {
                entry.commit_ts = 0;
            }
            entry
        }))
    }

    /// The Get's request plan, where the direct first pass does not apply or
    /// handed the key back.
    async fn get_planned(
        &self,
        key: Key,
        return_commit_ts: bool,
        timer: Option<crate::stats::TxnCommandTimer>,
    ) -> Result<Option<ValueEntry>> {
        let (internal, trace, cache_key, run_entry) = {
            let mu = self.read_mu();
            let internal = mu.request_source.is_internal();
            let trace = snapshot_read_trace_context_of(
                mu.exec_details.as_ref(),
                mu.caller_context.as_ref(),
                mu.timestamp.version(),
            );
            let cache_key = (mu.timestamp.version() != u64::MAX).then(|| key.clone());
            let has_user_callbacks = mu.resource_group_tagger.is_some()
                || mu.transaction_resource_group_tagger.is_some()
                || (mu.replica_read_config.read_type.is_follower_read()
                    && mu.replica_read_adjuster.is_some());
            if !has_user_callbacks && crate::trace::current_client_span_context().is_none() {
                // Build the Get plan directly from borrowed `mu` fields without
                // constructing/moving an owned 800B+ `PointGet` or cloning strings
                // when no user-supplied callbacks or client-span scopes are active.
                let replica_read_config = mu.replica_read_config.clone();
                let resource_group = mu.resource_group();
                let build_run_entry = || {
                    PointGet::run_entry_borrowed(
                        self.store.rpc.clone(),
                        self.store.keyspace,
                        self.store.keyspace_name.as_deref(),
                        &mu.timestamp,
                        &mu.lock_backoff,
                        Some(mu.get_interceptors_ref()),
                        mu.runtime_stats.as_ref(),
                        &mu.variables,
                        resource_group,
                        mu.resource_control.as_ref(),
                        mu.ru_details.as_ref(),
                        mu.priority,
                        mu.not_fill_cache,
                        mu.isolation_level,
                        mu.task_id,
                        mu.resource_group_tag.as_ref(),
                        None,
                        None,
                        mu.read_timeout,
                        self.read_timestamp_validator(&mu),
                        mu.visibility_validator.clone(),
                        &mu.read_replica_scope,
                        replica_read_config,
                        &mu.read_lock_context,
                        self.lock_resolver_context(&mu),
                        mu.request_source.get_request_source(),
                        key,
                        return_commit_ts,
                    )
                };
                let run_entry = match &trace {
                    Some(statement) => crate::trace::with_trace_context_sync(
                        statement.clone(),
                        build_run_entry,
                    ),
                    None => build_run_entry(),
                };
                (internal, trace, cache_key, futures::future::Either::Left(run_entry))
            } else {
                let mut point_get = self.read_settings(&mu);
                let adjuster = point_get
                    .replica_read_config
                    .read_type
                    .is_follower_read()
                    .then(|| mu.replica_read_adjuster.clone())
                    .flatten();
                drop(mu);
                if let Some(adjuster) = adjuster {
                    point_get.replica_read_config.apply_adjustment(adjuster(1));
                }
                (
                    internal,
                    trace,
                    cache_key,
                    futures::future::Either::Right(point_get.run_entry(key, return_commit_ts)),
                )
            }
        };
        let read = async move {
            let _timer = timer.unwrap_or_else(|| crate::stats::txn_command_timer("get", internal));
            // client-go `KVSnapshot.get` opens its span and discards the
            // derived ctx.
            let entry = crate::trace::detached_client_span("tikvSnapshot.get", run_entry).await?;
            // `UpdateSnapshotCache` before the ReturnCommitTS check: a read at
            // `MaxUint64` reads the latest data and is not cached.
            if let Some(cache_key) = cache_key {
                self.write_mu().cache.update_point(cache_key, entry.clone());
            }
            crate::transaction::transaction::ensure_snapshot_commit_ts(
                return_commit_ts,
                entry.as_ref(),
            )?;
            Ok(entry.map(|mut entry| {
                if !return_commit_ts {
                    entry.commit_ts = 0;
                }
                entry
            }))
        };
        match trace {
            Some(trace) => crate::trace::with_trace_context(trace, read).await,
            None => read.await,
        }
    }

    fn read_mu(&self) -> std::sync::RwLockReadGuard<'_, KvSnapshotMu> {
        self.mu.read().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn write_mu(&self) -> std::sync::RwLockWriteGuard<'_, KvSnapshotMu> {
        self.mu.write().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn point_get_with_adjuster(
        &self,
        mu: &KvSnapshotMu,
    ) -> (PointGet<PdC>, Option<ReplicaReadAdjuster>) {
        let point_get = self.read_settings(mu);
        let adjuster = point_get
            .replica_read_config
            .read_type
            .is_follower_read()
            .then(|| mu.replica_read_adjuster.clone())
            .flatten();
        (point_get, adjuster)
    }

    /// client-go `KVSnapshot.BatchGet`: the values of `keys` at the
    /// snapshot's version, the cached ones from the cache (a cached miss is
    /// a hit with no pair) and the rest read from TiKV. Missing keys have no
    /// pair.
    pub async fn batch_get(
        &self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
    ) -> Result<Vec<crate::KvPair>> {
        Ok(self
            .batch_get_with_options(keys, &[])
            .await?
            .into_iter()
            .map(|(key, entry)| crate::KvPair(key, entry.value))
            .collect())
    }

    /// client-go `KVSnapshot.BatchGet` with `GetOption`s: the entries of the
    /// keys that exist, logical keys.
    pub async fn batch_get_with_options(
        &self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
        options: &[crate::GetOption],
    ) -> Result<BTreeMap<Key, ValueEntry>>
    where
        PdC: 'static,
    {
        let keys: Vec<Key> = keys.into_iter().map(Into::into).collect();
        crate::go::run_sync(|| self.batch_get_with_options_blocking(keys, options))
    }

    /// client-go `KVSnapshot.BatchGet` on the caller's goroutine (Part F of the
    /// go-shaped hot path plan): the snapshot cache, then the BatchGet plan run
    /// synchronously, each region's batch on a goroutine of its own.
    pub fn batch_get_with_options_blocking(
        &self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
        options: &[crate::GetOption],
    ) -> Result<BTreeMap<Key, ValueEntry>>
    where
        PdC: 'static,
    {
        let mut get_options = crate::kv::GetOptions::default();
        get_options.apply(options);
        let return_commit_ts = get_options.return_commit_ts();
        let keyspace = self.store.keyspace;
        let keys = keys
            .into_iter()
            .map(|key| key.into().encode_keyspace(keyspace, KeyMode::Txn));
        let (mut entries, missing, batch, trace) = {
            let mu = self.read_mu();
            let mut entries = BTreeMap::new();
            let mut missing = Vec::new();
            for key in keys {
                match mu.cache.get(&key, return_commit_ts) {
                    Some(Some(entry)) => {
                        entries.insert(key, entry);
                    }
                    Some(None) => {}
                    None => missing.push(key),
                }
            }
            let trace = snapshot_read_trace_context_of(
                mu.exec_details.as_ref(),
                mu.caller_context.as_ref(),
                mu.timestamp.version(),
            );
            (entries, missing, self.batch_get_request_in(&mu), trace)
        };
        if !missing.is_empty() {
            let cache_read = batch.settings.timestamp.version() != u64::MAX;
            let read = || batch.run_entries_blocking(missing.clone(), return_commit_ts);
            let fetched = match trace {
                Some(statement) => crate::trace::with_trace_context_blocking(statement, read)?,
                None => read()?,
            };
            if cache_read {
                self.write_mu().cache.update(&missing, &fetched);
            }
            entries.extend(fetched.into_iter().map(|(key, mut entry)| {
                if !return_commit_ts {
                    entry.commit_ts = 0;
                }
                (key, entry)
            }));
        }
        Ok(entries
            .into_iter()
            .map(|(key, entry)| (key.truncate_keyspace(keyspace), entry))
            .collect())
    }

    /// client-go `KVSnapshot.Iter` / `IterReverse` drained to `limit`: the
    /// pairs of `range` at the snapshot's version, in key order (descending
    /// when `reverse`). A scan never fills the read cache.
    pub async fn scan(
        &self,
        range: impl Into<crate::BoundRange>,
        limit: u32,
        reverse: bool,
    ) -> Result<Vec<crate::KvPair>> {
        let keyspace = self.store.keyspace;
        let range = range.into().encode_keyspace(keyspace, KeyMode::Txn);
        Ok(self
            .scan_physical(range, limit, false, reverse)
            .await?
            .into_iter()
            .map(|pair| pair.truncate_keyspace(keyspace))
            .collect())
    }

    /// [`Self::scan`] over a physical range, answering physical keys.
    pub(crate) async fn scan_physical(
        &self,
        range: crate::BoundRange,
        limit: u32,
        key_only: bool,
        reverse: bool,
    ) -> Result<Vec<crate::KvPair>> {
        let scan = self.scan_request(key_only, reverse);
        crate::trace::with_trace_context(self.scan_trace_context(), scan.run(range, limit)).await
    }

    /// The ctx of client-go `Scanner.Next`: the scan context, or a
    /// background ctx without the statement's details, under the snapshot's
    /// version.
    pub(crate) fn scan_trace_context(&self) -> crate::trace::TraceContext {
        let mu = self.read_mu();
        let mut context = crate::trace::TraceContext::default();
        if let Some(scan) = &mu.scan_context {
            context = scan.caller.clone();
            if let Some(exec_details) = &scan.exec_details {
                context.exec_details = Some(Arc::clone(exec_details));
            }
        }
        context.txn_start_ts = Some(mu.timestamp.version());
        context
    }

    /// client-go `KVSnapshot.SetScanContext`: binds statement accounting to
    /// the iterators, which otherwise run under a background ctx. `None`
    /// restores it.
    pub fn set_scan_context(&self, context: Option<ScanContext>) {
        self.write_mu().scan_context = context;
    }

    /// The lock and region backoffs of the owning transaction's retry
    /// options.
    pub fn set_backoffs(&self, lock_backoff: Backoff, region_backoff: Backoff) {
        let mut mu = self.write_mu();
        mu.lock_backoff = lock_backoff;
        mu.region_backoff = region_backoff;
    }

    /// See [`crate::Transaction::set_lock_resolver_context`].
    pub fn set_lock_resolver_context(&self, context: ResolveLocksContext) {
        self.write_mu().lock_resolver_context = Some(context);
    }

    /// See [`crate::Transaction::set_read_timestamp_validator`].
    pub fn set_read_timestamp_validator(&self, validator: Arc<dyn ReadTimestampValidator>) {
        self.write_mu().read_timestamp_validator = Some(validator);
    }

    /// See [`crate::Transaction::set_snapshot_visibility_validator`].
    pub fn set_visibility_validator(&self, validator: Arc<dyn SnapshotVisibilityValidator>) {
        self.write_mu().visibility_validator = Some(validator);
    }

    /// See [`crate::Transaction::set_snapshot_key_only`].
    pub fn set_key_only(&self, key_only: bool) {
        self.write_mu().key_only = key_only;
    }

    /// See [`crate::Transaction::set_snapshot_scan_batch_size`].
    pub fn set_scan_batch_size(&self, batch_size: u32) {
        self.write_mu().scan_batch_size = batch_size;
    }

    /// See [`crate::Transaction::set_sample_step`].
    pub fn set_sample_step(&self, sample_step: u32) {
        self.write_mu().sample_step = sample_step;
    }


    /// The request of a BatchGet for the keys its cache missed.
    pub(crate) fn batch_get_request(&self) -> crate::transaction::transaction::BatchGet<PdC> {
        self.batch_get_request_in(&self.read_mu())
    }

    fn batch_get_request_in(&self, mu: &KvSnapshotMu) -> crate::transaction::transaction::BatchGet<PdC> {
        crate::transaction::transaction::BatchGet {
            settings: self.read_settings(mu),
            replica_read_adjuster: mu.replica_read_adjuster.clone(),
            region_backoff: mu.region_backoff.clone(),
            internal: mu.request_source.is_internal(),
            enable_async_batch_get: mu.enable_async_batch_get,
        }
    }

    /// The request of a scan; `key_only` adds to the snapshot's own.
    pub(crate) fn scan_request(
        &self,
        key_only: bool,
        reverse: bool,
    ) -> crate::transaction::transaction::SnapshotScan<PdC> {
        let (mut scan, adjuster) = {
            let mu = self.read_mu();
            self.scan_request_in(&mu, key_only, reverse)
        };
        if let Some(adjuster) = adjuster {
            scan.get.replica_read_config.apply_adjustment(adjuster(1));
        }
        scan
    }

    fn scan_request_in(
        &self,
        mu: &KvSnapshotMu,
        key_only: bool,
        reverse: bool,
    ) -> (
        crate::transaction::transaction::SnapshotScan<PdC>,
        Option<ReplicaReadAdjuster>,
    ) {
        let (mut get, adjuster) = self.point_get_with_adjuster(mu);
        get.ru_details = mu.scan_context.as_ref().and_then(|scan| scan.ru_details.clone());
        (
            crate::transaction::transaction::SnapshotScan {
                get,
            scan_rpc_interceptor: Some(mu.scan_interceptors()),
            replica_read_config: ReplicaReadConfig {
                read_type: mu.replica_read_config.read_type,
                busy_threshold_ms: mu.replica_read_config.busy_threshold_ms,
                ..Default::default()
            },
            region_backoff: mu.region_backoff.clone(),
            sample_step: mu.sample_step,
            key_only: key_only || mu.key_only,
            // client-go `newScanner` normalizes a batch size of 0 or 1.
            scan_batch_size: if mu.scan_batch_size <= 1 {
                    crate::transaction::transaction::DEFAULT_SNAPSHOT_SCAN_BATCH_SIZE
                } else {
                    mu.scan_batch_size
                },
                reverse,
            },
            adjuster,
        )
    }

    /// The snapshot's settings for one read request.
    fn read_settings(&self, mu: &KvSnapshotMu) -> PointGet<PdC> {
        PointGet {
            timestamp: mu.timestamp.clone(),
            rpc: self.store.rpc.clone(),
            keyspace: self.store.keyspace,
            keyspace_name: self.store.keyspace_name.clone(),
            lock_backoff: mu.lock_backoff.clone(),
            rpc_interceptor: Some(mu.get_interceptors()),
            runtime_stats: mu.runtime_stats.clone(),
            variables: mu.variables.clone(),
            resource_group_name: mu.resource_group().name.map(str::to_owned),
            resource_context: mu.resource_context.clone(),
            resource_control: mu.resource_control.clone(),
            ru_details: mu.ru_details.clone(),
            priority: mu.priority,
            not_fill_cache: mu.not_fill_cache,
            isolation_level: mu.isolation_level,
            task_id: mu.task_id,
            resource_group_tag: mu.resource_group_tag.clone(),
            resource_group_tagger: mu.resource_group_tagger.clone(),
            transaction_resource_group_tagger: mu.transaction_resource_group_tagger.clone(),
            read_timeout: mu.read_timeout,
            read_timestamp_validator: self.read_timestamp_validator(mu).cloned(),
            visibility_validator: mu.visibility_validator.clone(),
            read_replica_scope: mu.read_replica_scope.clone(),
            replica_read_config: mu.replica_read_config.clone(),
            read_lock_context: mu.read_lock_context.clone(),
            lock_resolver_context: self.lock_resolver_context(mu).clone(),
            request_source: mu.request_source.get_request_source(),
        }
    }

    /// client-go `KVSnapshot.SetSnapshotTS`: later reads are at `timestamp`;
    /// the cached reads go (the hit count and the cached size stay, as Go's).
    pub fn set_snapshot_timestamp(&self, timestamp: Timestamp) {
        let version = timestamp.version();
        assert!(
            version < i64::MAX as u64 || version == u64::MAX,
            "try to get snapshot with a large ts {version}"
        );
        let mut mu = self.write_mu();
        mu.timestamp = timestamp;
        // `s.mu.cached = nil`; the cached size and the hit count stay.
        mu.cache.cached.clear();
        // `s.resolvedLocks = util.TSSet{}`; the committed hints stay.
        mu.read_lock_context.clear_resolved();
    }

    /// See [`crate::Transaction::set_replica_read_config`].
    pub fn set_replica_read_config(&self, config: ReplicaReadConfig) {
        self.write_mu().replica_read_config = config;
    }

    /// The owning transaction's request source (client-go `KVTxn` sets its
    /// snapshot's with its own).
    pub fn set_request_source(&self, source: RequestSource) {
        let mut mu = self.write_mu();
        mu.request_source = source;
    }

    /// The owning transaction's RPC interceptor chain.
    pub fn set_rpc_interceptor_chain(&self, chain: Option<RpcInterceptorChain>) {
        let mut mu = self.write_mu();
        mu.rpc_interceptor = chain;
        mu.refresh_read_interceptors();
    }

    #[cfg(test)]
    /// The owning transaction's lock hints, shared with it: a lock the
    /// transaction marks resolved is resolved for its snapshot's reads.
    pub(crate) fn set_read_lock_context(&self, context: ReadLockContext) {
        self.write_mu().read_lock_context = context;
    }

    /// client-go `KVSnapshot.SnapCacheHitCount`.
    pub fn snap_cache_hit_count(&self) -> i64 {
        self.read_mu().cache.hit_cnt.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The existing value the snapshot already read for the physical `key`,
    /// without counting a hit.
    pub(crate) fn cached_value(&self, key: &Key) -> Option<Value> {
        self.read_mu()
            .cache
            .cached
            .get(key)
            .and_then(|value| value.as_ref().map(|value| value.value.clone()))
    }

    /// client-go `KVSnapshot.UpdateSnapshotCache`, logical keys.
    pub fn update_snapshot_cache(
        &self,
        keys: impl IntoIterator<Item = Key>,
        values: BTreeMap<Key, ValueEntry>,
    ) {
        let mut mu = self.write_mu();
        if mu.timestamp.version() == u64::MAX {
            return;
        }
        let keyspace = self.store.keyspace;
        let keys = keys
            .into_iter()
            .map(|key| key.encode_keyspace(keyspace, KeyMode::Txn))
            .collect::<Vec<_>>();
        let values = values
            .into_iter()
            .map(|(key, value)| (key.encode_keyspace(keyspace, KeyMode::Txn), value))
            .collect();
        mu.cache.update(&keys, &values);
    }

    /// client-go `KVSnapshot.CleanCache`, logical keys.
    pub fn clean_cache(&self, keys: impl IntoIterator<Item = Key>) {
        let keyspace = self.store.keyspace;
        self.write_mu()
            .cache
            .clean(keys.into_iter().map(|key| key.encode_keyspace(keyspace, KeyMode::Txn)));
    }

    /// client-go `KVSnapshot.SnapCache`: a copy, logical keys, a cached miss
    /// as an empty entry.
    pub fn snap_cache(&self) -> BTreeMap<Key, ValueEntry> {
        let keyspace = self.store.keyspace;
        self.read_mu()
            .cache
            .cached
            .iter()
            .map(|(key, value)| {
                (key.clone().truncate_keyspace(keyspace), value.clone().unwrap_or_default())
            })
            .collect()
    }

    /// client-go `KVSnapshot.SnapCacheSize`.
    pub fn snap_cache_size(&self) -> usize {
        self.read_mu().cache.cached.len()
    }

    /// See [`crate::Transaction::set_enable_async_batch_get`].
    pub fn set_enable_async_batch_get(&self, enabled: bool) {
        self.write_mu().enable_async_batch_get = enabled;
    }

    #[cfg(test)]
    /// The replica read a request for `item_count` items uses, after the
    /// adjuster's say.
    pub(crate) fn replica_read_config_for_items(&self, item_count: usize) -> ReplicaReadConfig {
        let (mut config, adjuster) = {
            let mu = self.read_mu();
            let config = mu.replica_read_config.clone();
            let adjuster = config
                .read_type
                .is_follower_read()
                .then(|| mu.replica_read_adjuster.clone())
                .flatten();
            (config, adjuster)
        };
        if let Some(adjuster) = adjuster {
            config.apply_adjustment(adjuster(item_count));
        }
        config
    }

    /// The replica read the snapshot's requests use.
    pub fn replica_read_config(&self) -> ReplicaReadConfig {
        self.read_mu().replica_read_config.clone()
    }

    /// See [`crate::Transaction::snapshot_read_timeout`].
    pub fn read_timeout(&self) -> Option<Duration> {
        self.read_mu().read_timeout
    }

    /// The scanner batch size (client-go `KVSnapshot.scanBatchSize`).
    pub fn scan_batch_size(&self) -> u32 {
        self.read_mu().scan_batch_size
    }

    /// The snapshot's version.
    pub fn timestamp(&self) -> Timestamp {
        self.read_mu().timestamp.clone()
    }

    /// See [`crate::Transaction::set_replica_read`].
    pub fn set_replica_read(&self, read_type: crate::ReplicaReadType) {
        let mut mu = self.write_mu();
        mu.replica_read_config = ReplicaReadConfig {
            read_type,
            ..Default::default()
        };
    }

    /// See [`crate::Transaction::set_stale_read`].
    pub fn set_stale_read(&self, stale_read: bool) {
        let mut mu = self.write_mu();
        mu.replica_read_config.stale_read = stale_read;
    }

    /// See [`crate::Transaction::set_match_store_labels`].
    pub fn set_match_store_labels(&self, labels: Vec<crate::proto::metapb::StoreLabel>) {
        let mut mu = self.write_mu();
        mu.replica_read_config.labels = labels;
    }

    /// See [`crate::Transaction::set_load_based_replica_read_threshold`].
    pub fn set_load_based_replica_read_threshold(&self, busy_threshold: Duration) {
        let mut mu = self.write_mu();
        mu.replica_read_config.busy_threshold_ms = u32::try_from(busy_threshold.as_millis())
            .ok()
            .filter(|threshold| *threshold != 0)
            .unwrap_or_default();
    }

    /// See [`crate::Transaction::set_replica_read_adjuster`].
    pub fn set_replica_read_adjuster(&self, adjuster: ReplicaReadAdjuster) {
        let mut mu = self.write_mu();
        mu.replica_read_adjuster = Some(adjuster);
    }

    /// Clears any previously installed replica-read adjuster.
    pub fn clear_replica_read_adjuster(&self) {
        let mut mu = self.write_mu();
        mu.replica_read_adjuster = None;
    }

    /// See [`crate::Transaction::set_isolation_level`].
    pub fn set_isolation_level(&self, isolation_level: kvrpcpb::IsolationLevel) {
        let mut mu = self.write_mu();
        mu.isolation_level = isolation_level;
    }

    /// See [`crate::Transaction::set_read_replica_scope`].
    pub fn set_read_replica_scope(&self, scope: impl AsRef<str>) {
        let mut mu = self.write_mu();
        mu.read_replica_scope = crate::oracle::txn_scope_of(scope.as_ref());
    }

    /// See [`crate::Transaction::set_snapshot_read_timeout`].
    pub fn set_snapshot_read_timeout(&self, timeout: Duration) {
        let mut mu = self.write_mu();
        mu.read_timeout = (!timeout.is_zero()).then_some(timeout);
    }

    /// See [`crate::Transaction::set_snapshot_resource_group_name`].
    pub fn set_snapshot_resource_group_name(&self, name: Option<String>) {
        let mut mu = self.write_mu();
        mu.snapshot_resource_group_name = name;
    }

    /// client-go `KVSnapshot.SetResourceControlContextProvider`: asked before
    /// a read batch is admitted.
    pub fn set_resource_control_context_provider(&self, provider: Option<ResourceControlContextProvider>) {
        self.write_mu().resource_context = provider;
    }

    /// See [`crate::Transaction::set_resource_group_name`].
    pub fn set_resource_group_name(&self, resource_group_name: impl Into<String>) {
        let mut mu = self.write_mu();
        mu.resource_group_name = Some(resource_group_name.into());
        mu.snapshot_resource_group_name = None;
    }

    /// See [`crate::Transaction::set_resource_control`].
    pub fn set_resource_control(&self, controller: ResourceGroupControllerHandle) {
        let mut mu = self.write_mu();
        mu.resource_control = Some(controller);
    }

    /// See [`crate::Transaction::set_ru_details`].
    pub fn set_ru_details(&self, ru_details: Arc<crate::RuDetails>) {
        let mut mu = self.write_mu();
        mu.ru_details = Some(ru_details);
    }

    /// See [`crate::Transaction::set_exec_details`].
    pub fn set_exec_details(&self, exec_details: Arc<crate::util::ExecDetails>) {
        let mut mu = self.write_mu();
        mu.exec_details = Some(exec_details);
    }

    /// See [`crate::Transaction::set_caller_context`]: the ctx client-go's
    /// `KVSnapshot.Get(ctx, k)` is called with, whose RPC interceptor the
    /// read runs.
    pub fn set_caller_context(&self, context: crate::trace::TraceContext) {
        let mut mu = self.write_mu();
        mu.caller_context = Some(context);
    }

    /// See [`crate::Transaction::set_resource_group_tagger`]: the tagger a
    /// transaction's requests share, which a snapshot read applies after its
    /// own tag and tagger.
    pub fn set_resource_group_tagger(
        &self,
        resource_group_tagger: Option<TransactionResourceGroupTagger>,
    ) {
        self.write_mu().transaction_resource_group_tagger = resource_group_tagger;
    }

    /// See [`crate::Transaction::set_snapshot_resource_group_tagger`].
    pub fn set_snapshot_resource_group_tagger(
        &self,
        resource_group_tagger: Option<SnapshotResourceGroupTagger>,
    ) {
        self.write_mu().resource_group_tagger = resource_group_tagger;
    }

    /// See [`crate::Transaction::set_resource_group_tag`].
    pub fn set_resource_group_tag(&self, resource_group_tag: Option<Vec<u8>>) {
        let mut mu = self.write_mu();
        mu.resource_group_tag = resource_group_tag;
    }

    /// See [`crate::Transaction::set_request_source_type`].
    pub fn set_request_source_type(&self, source_type: impl Into<std::borrow::Cow<'static, str>>) {
        let mut mu = self.write_mu();
        mu.request_source.source_type = source_type.into();
    }

    /// See [`crate::Transaction::set_explicit_request_source_type`].
    pub fn set_explicit_request_source_type(&self, source_type: impl Into<String>) {
        let mut mu = self.write_mu();
        mu.request_source.explicit_source_type = source_type.into();
    }

    /// See [`crate::Transaction::set_request_source_internal`].
    pub fn set_request_source_internal(&self, internal: bool) {
        let mut mu = self.write_mu();
        mu.request_source.internal = internal;
    }

    /// See [`crate::Transaction::add_rpc_interceptor`].
    pub fn add_rpc_interceptor(&self, interceptor: RpcInterceptorHandle) {
        let mut mu = self.write_mu();
        match &mut mu.rpc_interceptor {
            Some(chain) => {
                chain.link(interceptor);
            }
            None => {
                let mut chain = RpcInterceptorChain::new();
                chain.link(interceptor);
                mu.rpc_interceptor = Some(chain);
            }
        }
        mu.refresh_read_interceptors();
    }

    /// See [`crate::Transaction::set_snapshot_runtime_stats`].
    pub fn set_snapshot_runtime_stats(&self, stats: Option<Arc<SnapshotRuntimeStats>>) {
        let mut mu = self.write_mu();
        mu.runtime_stats = stats;
        mu.refresh_read_interceptors();
    }

    /// See [`crate::Transaction::set_snapshot_variables`].
    pub fn set_snapshot_variables(&self, variables: Arc<Variables>) {
        let mut mu = self.write_mu();
        mu.variables = variables;
    }

    /// See [`crate::Transaction::set_priority`].
    pub fn set_priority(&self, priority: Priority) {
        let mut mu = self.write_mu();
        mu.priority = priority;
    }

    /// See [`crate::Transaction::set_not_fill_cache`].
    pub fn set_not_fill_cache(&self, not_fill_cache: bool) {
        let mut mu = self.write_mu();
        mu.not_fill_cache = not_fill_cache;
    }

    /// See [`crate::Transaction::set_task_id`].
    pub fn set_task_id(&self, task_id: u64) {
        let mut mu = self.write_mu();
        mu.task_id = task_id;
    }

    /// Every setting a read takes from the snapshot, for comparing two
    /// snapshots' configuration: values by `Debug`, handles by presence.
    #[cfg(test)]
    pub(crate) fn settings_fingerprint(&self) -> String {
        let mu = self.read_mu();
        format!(
            "ts={:?} keyspace={:?}/{:?} lock_bo={:?} region_bo={:?} read_ts_validator={} \
             visibility={} priority={:?} interceptors={:?} runtime_stats={} variables={:?} \
             group={:?}/{:?} resource_control={} ru={} exec={} caller={} replica={:?} \
             adjuster={} not_fill_cache={} isolation={:?} task={} tag={:?} taggers={}/{} \
             read_timeout={:?} scope={:?} source={:?} async_batch_get={} sample={} key_only={} \
             scan_batch={} cached={}",
            mu.timestamp,
            self.store.keyspace,
            self.store.keyspace_name,
            mu.lock_backoff,
            mu.region_backoff,
            self.read_timestamp_validator(&mu).is_some(),
            mu.visibility_validator.is_some(),
            mu.priority,
            mu.rpc_interceptor.as_ref().map(RpcInterceptorChain::len),
            mu.runtime_stats.is_some(),
            Arc::as_ptr(&mu.variables),
            mu.resource_group_name,
            mu.snapshot_resource_group_name,
            mu.resource_control.is_some(),
            mu.ru_details.is_some(),
            mu.exec_details.is_some(),
            mu.caller_context.is_some(),
            mu.replica_read_config,
            mu.replica_read_adjuster.is_some(),
            mu.not_fill_cache,
            mu.isolation_level,
            mu.task_id,
            mu.resource_group_tag,
            mu.resource_group_tagger.is_some(),
            mu.transaction_resource_group_tagger.is_some(),
            mu.read_timeout,
            mu.read_replica_scope,
            mu.request_source,
            mu.enable_async_batch_get,
            mu.sample_step,
            mu.key_only,
            mu.scan_batch_size,
            mu.cache.cached.len(),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::Mutex;

    use super::*;
    use crate::kv::{ReplicaReadAdjustment, ReplicaReadSelectorOption};
    use crate::mock::{MockKvClient, MockPdClient};
    use crate::timestamp::TimestampExt;
    use crate::{CheckLevel, ReplicaReadType, Transaction, TransactionOptions};

    type Requests = Arc<Mutex<Vec<kvrpcpb::GetRequest>>>;

    /// A store that records every Get and answers `value`, or not found for
    /// the key `missing`.
    fn recording_store() -> (Arc<MockPdClient>, Requests) {
        let requests = Requests::default();
        let captured = Arc::clone(&requests);
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request: &dyn Any| {
                let request = request.downcast_ref::<kvrpcpb::GetRequest>().unwrap();
                captured.lock().unwrap().push(request.clone());
                let not_found = request.key == b"missing";
                Ok(Box::new(kvrpcpb::GetResponse {
                    value: if not_found {
                        Vec::new()
                    } else {
                        b"value".to_vec()
                    },
                    not_found,
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        (pd_client, requests)
    }

    fn read_pair(
        pd_client: &Arc<MockPdClient>,
        version: u64,
    ) -> (Transaction<MockPdClient>, KvSnapshot<MockPdClient>) {
        let transaction = Transaction::new(
            Timestamp::from_version(version),
            Arc::clone(pd_client),
            TransactionOptions::new_optimistic()
                .read_only()
                .drop_check(CheckLevel::None),
            Keyspace::Disable,
        );
        let snapshot = KvSnapshot::new(
            Timestamp::from_version(version),
            Arc::clone(pd_client),
            Keyspace::Disable,
            None,
            ResolveLocksContext::default(),
            None,
            None,
        );
        (transaction, snapshot)
    }

    /// A read's chain is the snapshot's own, carrying the snapshot-read hook
    /// (read SLI and, for Get and BatchGet, the runtime statistics; not a
    /// linked interceptor since upstream's typed hook); it follows each
    /// setter.
    #[test]
    fn a_reads_interceptor_chain_follows_the_snapshots_settings() {
        let (pd_client, _) = recording_store();
        let (_transaction, snapshot) = read_pair(&pd_client, 7);
        let names = |snapshot: &KvSnapshot<MockPdClient>| {
            let mu = snapshot.read_mu();
            let get = snapshot.read_settings(&mu).rpc_interceptor.unwrap();
            let scan = snapshot
                .scan_request_in(&mu, false, false)
                .0
                .scan_rpc_interceptor
                .unwrap();
            assert!(get.snapshot_read().is_some() && scan.snapshot_read().is_some());
            (get.names(), scan.names())
        };
        let none: Vec<String> = Vec::new();
        assert_eq!(names(&snapshot), (none.clone(), none.clone()));

        snapshot.add_rpc_interceptor(crate::new_rpc_interceptor("call", |_, _, next| next()));
        snapshot.set_snapshot_runtime_stats(Some(Arc::new(SnapshotRuntimeStats::default())));
        // Setting up a snapshot builds no chain; its first read does.
        {
            let mu = snapshot.read_mu();
            assert!(mu.read_interceptors.get.get().is_none());
            assert!(mu.read_interceptors.scan.get().is_none());
        }
        let (get, scan) = names(&snapshot);
        assert_eq!(get, ["call"]);
        assert_eq!(scan, ["call"]);

        snapshot.add_rpc_interceptor(crate::new_rpc_interceptor("topsql", |_, _, next| next()));
        let (get, _) = names(&snapshot);
        assert_eq!(get, ["call", "topsql"]);

        snapshot.set_snapshot_runtime_stats(None);
        snapshot.set_rpc_interceptor_chain(None);
        assert_eq!(names(&snapshot), (none.clone(), none));
    }

    /// The statistics collector of the cached chain is the installed one:
    /// each Get counts once in the statistics in force when it was sent.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reads_count_in_the_statistics_installed_when_they_are_sent() {
        let (pd_client, requests) = recording_store();
        let (_transaction, snapshot) = read_pair(&pd_client, 7);
        let first = Arc::new(SnapshotRuntimeStats::default());
        let second = Arc::new(SnapshotRuntimeStats::default());
        snapshot.set_snapshot_runtime_stats(Some(Arc::clone(&first)));
        snapshot.get(b"a".to_vec()).await.unwrap();
        snapshot.get(b"b".to_vec()).await.unwrap();
        snapshot.set_snapshot_runtime_stats(Some(Arc::clone(&second)));
        snapshot.get(b"c".to_vec()).await.unwrap();
        assert_eq!(first.rpc_count(crate::SnapshotRpcCommand::Get), 2);
        assert_eq!(second.rpc_count(crate::SnapshotRpcCommand::Get), 1);
        assert_eq!(requests.lock().unwrap().len(), 3);
    }

    /// Applies the same setters to a transaction and a snapshot.
    macro_rules! on_both {
        ($transaction:expr, $snapshot:expr, |$reader:ident| $body:block) => {{
            {
                let $reader = &mut $transaction;
                $body
            }
            {
                let $reader = &mut $snapshot;
                $body
            }
        }};
    }

    async fn assert_same_get(
        transaction: &mut Transaction<MockPdClient>,
        snapshot: &KvSnapshot<MockPdClient>,
        requests: &Requests,
    ) {
        requests.lock().unwrap().clear();
        assert_eq!(
            transaction.get(b"key".to_vec()).await.unwrap(),
            Some(b"value".to_vec())
        );
        assert_eq!(
            snapshot.get(b"key".to_vec()).await.unwrap(),
            Some(b"value".to_vec())
        );
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0], requests[1]);
    }

    /// The client's own cost of one autocommit point Get (a fresh snapshot
    /// at MaxTS with its RU details) against an in-process store, in ns.
    /// `cargo test --release --lib bench_snapshot_get -- --ignored --nocapture`
    /// (`BENCH_ROUNDS` rounds of 50k).
    #[test]
    #[ignore]
    fn bench_snapshot_get() {
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_request: &dyn Any| {
                Ok(Box::new(kvrpcpb::GetResponse { value: b"value".to_vec(), ..Default::default() }) as Box<dyn Any>)
            },
        )));
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let run = |n: usize| {
            let started = std::time::Instant::now();
            for _ in 0..n {
                let snapshot = KvSnapshot::new(
                    Timestamp::from_version(u64::MAX),
                    Arc::clone(&pd_client),
                    Keyspace::Disable,
                    None,
                    ResolveLocksContext::default(),
                    None,
                    None,
                );
                snapshot.set_ru_details(Arc::new(crate::RuDetails::new()));
                snapshot.set_exec_details(Arc::new(crate::util::ExecDetails::default()));
                let value = runtime.block_on(snapshot.get(b"key".to_vec())).unwrap();
                assert!(value.is_some());
            }
            started.elapsed().as_nanos() as f64 / n as f64
        };
        run(20_000);
        let rounds: usize = std::env::var("BENCH_ROUNDS").ok().and_then(|v| v.parse().ok()).unwrap_or(7);
        let mut samples: Vec<f64> = (0..rounds).map(|_| run(50_000)).collect();
        samples.sort_by(f64::total_cmp);
        eprintln!("bench_snapshot_get: median {:.0} ns, min {:.0} ns", samples[samples.len() / 2], samples[0]);
    }

    /// The floor under [`bench_snapshot_get`]: the work one Get cannot skip
    /// (region lookup, the leader's store, the request's context, one
    /// dispatch) with none of the request-plan layers, in ns. The difference
    /// is what the layers cost.
    /// `cargo test --release --lib bench_snapshot_get_floor -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn bench_snapshot_get_floor() {
        use crate::request::Shardable as _;
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_request: &dyn Any| {
                Ok(Box::new(kvrpcpb::GetResponse { value: b"value".to_vec(), ..Default::default() }) as Box<dyn Any>)
            },
        )));
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let run = |n: usize| {
            let started = std::time::Instant::now();
            for _ in 0..n {
                let value = runtime.block_on(async {
                    let key = Key::from(b"key".to_vec());
                    let region = pd_client.region_for_key(&key).await.unwrap();
                    let store = pd_client.map_region_to_store(region).await.unwrap();
                    let mut request = crate::transaction::requests::new_get_request(Vec::from(key), u64::MAX);
                    request.apply_store(&store).unwrap();
                    let response = store.client.dispatch(&request).await.unwrap();
                    response.downcast::<kvrpcpb::GetResponse>().unwrap().value
                });
                assert!(!value.is_empty());
            }
            started.elapsed().as_nanos() as f64 / n as f64
        };
        run(20_000);
        let rounds: usize = std::env::var("BENCH_ROUNDS").ok().and_then(|v| v.parse().ok()).unwrap_or(7);
        let mut samples: Vec<f64> = (0..rounds).map(|_| run(50_000)).collect();
        samples.sort_by(f64::total_cmp);
        eprintln!("bench_snapshot_get_floor: median {:.0} ns, min {:.0} ns", samples[samples.len() / 2], samples[0]);
    }

    /// [`bench_snapshot_get`] on `BENCH_THREADS` threads (default 12) that
    /// share one client, as a server's connections do: the ns one Get takes
    /// on each thread. Against the one-thread figure it shows what the
    /// threads cost each other (shared cache lines).
    /// `cargo test --release --lib bench_snapshot_get_parallel -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn bench_snapshot_get_parallel() {
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_request: &dyn Any| {
                Ok(Box::new(kvrpcpb::GetResponse { value: b"value".to_vec(), ..Default::default() }) as Box<dyn Any>)
            },
        )));
        // A client's snapshots share its lock resolver (`Client::kv_snapshot`).
        let lock_resolver_context = ResolveLocksContext::default();
        let threads: usize = std::env::var("BENCH_THREADS").ok().and_then(|v| v.parse().ok()).unwrap_or(12);
        let run = |n: usize| {
            let start = Arc::new(std::sync::Barrier::new(threads));
            let handles = (0..threads)
                .map(|_| {
                    let pd_client = if std::env::var("BENCH_OWN_CLIENT").is_ok() {
                        Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(move |_request: &dyn Any| {
                            Ok(Box::new(kvrpcpb::GetResponse { value: b"value".to_vec(), ..Default::default() }) as Box<dyn Any>)
                        })))
                    } else {
                        Arc::clone(&pd_client)
                    };
                    let start = Arc::clone(&start);
                    let lock_resolver_context = lock_resolver_context.clone();
                    std::thread::spawn(move || {
                        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
                        start.wait();
                        let started = std::time::Instant::now();
                        for _ in 0..n {
                            let snapshot = KvSnapshot::new(
                                Timestamp::from_version(u64::MAX),
                                Arc::clone(&pd_client),
                                Keyspace::Disable,
                                None,
                                lock_resolver_context.clone(),
                                None,
                                None,
                            );
                            snapshot.set_ru_details(Arc::new(crate::RuDetails::new()));
                            snapshot.set_exec_details(Arc::new(crate::util::ExecDetails::default()));
                            let value = runtime.block_on(snapshot.get(b"key".to_vec())).unwrap();
                            assert!(value.is_some());
                        }
                        started.elapsed().as_nanos() as f64 / n as f64
                    })
                })
                .collect::<Vec<_>>();
            let per_thread = handles.into_iter().map(|h| h.join().unwrap()).collect::<Vec<_>>();
            per_thread.iter().sum::<f64>() / per_thread.len() as f64
        };
        run(10_000);
        let rounds: usize = std::env::var("BENCH_ROUNDS").ok().and_then(|v| v.parse().ok()).unwrap_or(5);
        let mut samples: Vec<f64> = (0..rounds).map(|_| run(30_000)).collect();
        samples.sort_by(f64::total_cmp);
        eprintln!(
            "bench_snapshot_get_parallel ({threads} threads): median {:.0} ns, min {:.0} ns",
            samples[samples.len() / 2],
            samples[0]
        );
    }

    /// client-go's `KVTxn.Get` reads through its `KVSnapshot`: a snapshot
    /// read sends the request a transaction's read at the same version and
    /// settings sends.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_snapshot_get_sends_the_request_a_transaction_get_sends() {
        let (pd_client, requests) = recording_store();
        let (mut transaction, mut snapshot) = read_pair(&pd_client, u64::MAX);
        on_both!(transaction, snapshot, |reader| {
            reader.set_priority(Priority::High);
            reader.set_not_fill_cache(true);
            reader.set_task_id(7);
            reader.set_isolation_level(kvrpcpb::IsolationLevel::Rc);
            reader.set_resource_group_name("rg");
            reader.set_resource_group_tag(Some(b"tag".to_vec()));
            reader.set_request_source_internal(true);
            reader.set_request_source_type("lightning");
            reader.set_snapshot_read_timeout(Duration::from_millis(250));
        });
        assert_same_get(&mut transaction, &snapshot, &requests).await;

        // A follower read the adjuster sends to the leader, with load-based
        // replica read and the snapshot's own resource group. The adjuster
        // is asked once per read, for its one key.
        let adjusted = Arc::new(Mutex::new(Vec::new()));
        let (mut transaction, mut snapshot) = read_pair(&pd_client, 10);
        on_both!(transaction, snapshot, |reader| {
            let adjusted = Arc::clone(&adjusted);
            reader.set_replica_read(ReplicaReadType::Follower);
            reader.set_replica_read_adjuster(Arc::new(move |keys| {
                adjusted.lock().unwrap().push(keys);
                ReplicaReadAdjustment::new(
                    Some(ReplicaReadSelectorOption::LeaderOnly),
                    ReplicaReadType::Leader,
                )
            }));
            reader.set_load_based_replica_read_threshold(Duration::from_millis(50));
            reader.set_resource_group_name("rg");
            reader.set_snapshot_resource_group_name(Some("snapshot-rg".to_owned()));
        });
        assert_same_get(&mut transaction, &snapshot, &requests).await;
        assert_eq!(*adjusted.lock().unwrap(), [1, 1]);

        // Re-entering KvSnapshot setters (`write_mu()`) inside user-supplied
        // `replica_read_adjuster` and `resource_group_tagger` closures must not
        // deadlock on `self.mu`.
        let snap_for_adj = Arc::new(KvSnapshot::new(
            Timestamp::from_version(10),
            pd_client.clone(),
            Keyspace::Disable,
            None,
            ResolveLocksContext::default(),
            None,
            None,
        ));
        let snap_adj_cb = Arc::clone(&snap_for_adj);
        snap_for_adj.set_replica_read(ReplicaReadType::Follower);
        snap_for_adj.set_replica_read_adjuster(Arc::new(move |_keys| {
            snap_adj_cb.set_task_id(42);
            ReplicaReadAdjustment::new(
                Some(ReplicaReadSelectorOption::LeaderOnly),
                ReplicaReadType::Leader,
            )
        }));
        let snap_tag_cb = Arc::clone(&snap_for_adj);
        snap_for_adj.set_snapshot_resource_group_tagger(Some(Arc::new(move |_req| {
            snap_tag_cb.set_not_fill_cache(true);
            vec![7]
        })));
        let _ = snap_for_adj.get(b"k1".to_vec()).await.unwrap();

        // A stale read.
        let (mut transaction, mut snapshot) = read_pair(&pd_client, 10);
        on_both!(transaction, snapshot, |reader| {
            reader.set_stale_read(true);
        });
        assert_same_get(&mut transaction, &snapshot, &requests).await;
    }

    fn entry_key(key: &[u8]) -> Key {
        key.to_vec().into()
    }

    /// client-go `TestSnapshotCache`: a cached miss is a hit with no value,
    /// `SetSnapshotTS` drops the entries but keeps the counters, replacement
    /// and `CleanCache` keep Go's accounting, and past the limit only entries
    /// the current read did not need are evicted.
    #[test]
    #[allow(non_snake_case)]
    fn source_go_txnkv_txnsnapshot_snapshot_test_TestSnapshotCache() {
        // Observability: values and misses count.
        let mut cache = SnapshotCache::default();
        let missing = entry_key(b"missing");
        cache.update(std::slice::from_ref(&missing), &BTreeMap::new());
        assert_eq!(cache.get(&missing, false), Some(None));
        assert_eq!(cache.hit_cnt.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(cache.cached.len(), 1);
        let accounted = cache.cached_size;
        cache.cached.clear();
        assert_eq!(cache.hit_cnt.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert!(cache.cached.is_empty());
        assert_eq!(cache.cached_size, accounted);

        // Replacement keeps entries and cached misses.
        let mut cache = SnapshotCache::default();
        let present = entry_key(b"present");
        cache.update(
            &[present.clone(), missing.clone()],
            &BTreeMap::from([(present.clone(), ValueEntry::new(b"first".to_vec(), 41))]),
        );
        assert_eq!(cache.cached[&present], Some(ValueEntry::new(b"first".to_vec(), 41)));
        assert_eq!(cache.cached[&missing], None);
        cache.update(
            std::slice::from_ref(&present),
            &BTreeMap::from([(present.clone(), ValueEntry::new(b"second".to_vec(), 42))]),
        );
        assert_eq!(cache.cached[&present], Some(ValueEntry::new(b"second".to_vec(), 42)));
        cache.clean([present.clone()]);
        assert_eq!(cache.cached, BTreeMap::from([(missing.clone(), None)]));

        // The limit evicts only entries the current fill did not need.
        let mut cache = SnapshotCache::default();
        let old = entry_key(b"old");
        let current = entry_key(b"current");
        let current_value = ValueEntry::new(b"current-value".to_vec(), 2);
        cache.update_with_limit(
            std::slice::from_ref(&old),
            &BTreeMap::from([(old.clone(), ValueEntry::new(b"old-value".to_vec(), 1))]),
            i64::MAX,
        );
        let current_size = snapshot_cache_entry_size(&current, &Some(current_value.clone()));
        cache.update_with_limit(
            std::slice::from_ref(&current),
            &BTreeMap::from([(current.clone(), current_value.clone())]),
            current_size + 1,
        );
        assert_eq!(cache.cached, BTreeMap::from([(current, Some(current_value))]));
        assert_eq!(cache.cached_size, current_size);

        // Replacement charges the key bytes cumulatively; CleanCache charges
        // the key even when absent.
        let mut cache = SnapshotCache::default();
        let absent = entry_key(b"absent");
        let second = Some(ValueEntry::new(b"second".to_vec(), 2));
        cache.update_point_with_limit(present.clone(), Some(ValueEntry::new(b"first".to_vec(), 1)), i64::MAX);
        cache.update_point_with_limit(present.clone(), second.clone(), i64::MAX);
        assert_eq!(
            cache.cached_size,
            snapshot_cache_entry_size(&present, &second) + present.len() as i64
        );
        cache.clean([present.clone(), absent.clone()]);
        assert_eq!(cache.cached_size, present.len() as i64 - absent.len() as i64);
        assert!(cache.cached.is_empty());
    }

    /// A point read's key is needed whether or not it exists: past the
    /// limit, its cached miss stays.
    #[test]
    fn a_point_read_keeps_its_missing_key_past_the_cache_limit() {
        let mut cache = SnapshotCache::default();
        let old = entry_key(b"old");
        let current = entry_key(b"current-missing");
        cache.update_point_with_limit(old, Some(ValueEntry::new(b"old-value".to_vec(), 1)), i64::MAX);
        let current_size = snapshot_cache_entry_size(&current, &None);
        cache.update_point_with_limit(current.clone(), None, current_size + 1);
        assert_eq!(cache.cached, BTreeMap::from([(current, None)]));
        assert_eq!(cache.cached_size, current_size);
    }

    /// client-go `getSnapCacheWithoutLock`: an entry cached without a commit
    /// timestamp answers a read that does not need one, and a read that does
    /// reads again; an absent key answers both.
    #[test]
    fn a_cached_entry_without_a_commit_ts_is_read_again_for_one() {
        let mut cache = SnapshotCache::default();
        let key = entry_key(b"cached");
        let missing = entry_key(b"missing");
        cache.update(
            &[key.clone(), missing.clone()],
            &BTreeMap::from([(key.clone(), ValueEntry::new(vec![42], 0))]),
        );
        assert_eq!(cache.get(&key, true), None);
        assert_eq!(cache.get(&key, false), Some(Some(ValueEntry::new(vec![42], 0))));
        assert_eq!(cache.get(&missing, true), Some(None));
        cache.update(
            std::slice::from_ref(&key),
            &BTreeMap::from([(key.clone(), ValueEntry::new(vec![42], 7))]),
        );
        assert_eq!(cache.get(&key, true), Some(Some(ValueEntry::new(vec![42], 7))));
        assert_eq!(cache.get(&key, false), Some(Some(ValueEntry::new(vec![42], 0))));
    }

    type BatchRequests = Arc<Mutex<Vec<kvrpcpb::BatchGetRequest>>>;

    /// A store that records every BatchGet and answers `value` for each key
    /// but `missing`.
    fn recording_batch_store() -> (Arc<MockPdClient>, BatchRequests) {
        let requests = BatchRequests::default();
        let captured = Arc::clone(&requests);
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request: &dyn Any| {
                let request = request.downcast_ref::<kvrpcpb::BatchGetRequest>().unwrap();
                captured.lock().unwrap().push(request.clone());
                let pairs = request
                    .keys
                    .iter()
                    .filter(|key| key.as_slice() != b"missing")
                    .map(|key| kvrpcpb::KvPair {
                        key: key.clone(),
                        value: b"value".to_vec(),
                        ..Default::default()
                    })
                    .collect();
                Ok(Box::new(kvrpcpb::BatchGetResponse {
                    pairs,
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        (pd_client, requests)
    }

    /// client-go's `KVTxn.BatchGet` reads through its `KVSnapshot`: a snapshot
    /// batch read sends the request a transaction's batch read at the same
    /// version and settings sends, and answers the same pairs.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_snapshot_batch_get_sends_the_request_a_transaction_batch_get_sends() {
        let (pd_client, requests) = recording_batch_store();
        let (mut transaction, mut snapshot) = read_pair(&pd_client, 10);
        on_both!(transaction, snapshot, |reader| {
            reader.set_priority(Priority::High);
            reader.set_not_fill_cache(true);
            reader.set_task_id(7);
            reader.set_isolation_level(kvrpcpb::IsolationLevel::Rc);
            reader.set_resource_group_name("rg");
            reader.set_resource_group_tag(Some(b"tag".to_vec()));
            reader.set_request_source_internal(true);
            reader.set_request_source_type("lightning");
            reader.set_snapshot_read_timeout(Duration::from_millis(250));
        });
        let keys = || vec![b"a".to_vec(), b"missing".to_vec(), b"b".to_vec()];
        let mut from_transaction = transaction.batch_get(keys()).await.unwrap().collect::<Vec<_>>();
        let mut from_snapshot = snapshot.batch_get(keys()).await.unwrap();
        from_transaction.sort_by(|a, b| a.0.cmp(&b.0));
        from_snapshot.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(from_transaction, from_snapshot);
        assert_eq!(from_snapshot.len(), 2);
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0], requests[1]);
    }

    type ScanRequests = Arc<Mutex<Vec<kvrpcpb::ScanRequest>>>;

    /// A store that records every Scan and answers two pairs.
    fn recording_scan_store() -> (Arc<MockPdClient>, ScanRequests) {
        let requests = ScanRequests::default();
        let captured = Arc::clone(&requests);
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request: &dyn Any| {
                let request = request.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
                captured.lock().unwrap().push(request.clone());
                let pairs = [b"k1".to_vec(), b"k2".to_vec()]
                    .into_iter()
                    .map(|key| kvrpcpb::KvPair {
                        key,
                        value: b"value".to_vec(),
                        ..Default::default()
                    })
                    .collect();
                Ok(Box::new(kvrpcpb::ScanResponse {
                    pairs,
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        (pd_client, requests)
    }

    /// client-go's `KVTxn.Iter` scans through its `KVSnapshot`: a snapshot
    /// scan sends the request a transaction's scan at the same version and
    /// settings sends, and answers the same pairs.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_snapshot_scan_sends_the_request_a_transaction_scan_sends() {
        let (pd_client, requests) = recording_scan_store();
        let (mut transaction, mut snapshot) = read_pair(&pd_client, 10);
        on_both!(transaction, snapshot, |reader| {
            reader.set_priority(Priority::High);
            reader.set_not_fill_cache(true);
            reader.set_task_id(7);
            reader.set_resource_group_tag(Some(b"tag".to_vec()));
            reader.set_request_source_type("lightning");
        });
        transaction.set_sample_step(3);
        snapshot.set_sample_step(3);
        let from_transaction = transaction
            .scan(b"a".to_vec()..b"z".to_vec(), 10)
            .await
            .unwrap()
            .collect::<Vec<_>>();
        let from_snapshot = snapshot.scan(b"a".to_vec()..b"z".to_vec(), 10, false).await.unwrap();
        assert_eq!(from_transaction, from_snapshot);
        assert_eq!(from_snapshot.len(), 2);
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0], requests[1]);
        assert_eq!(requests[0].sample_step, 3);
    }

    /// client-go `KVSnapshot.BatchGet` answers keys it read before from its
    /// cache, a missing one included, and counts each as a hit; `SetSnapshotTS`
    /// drops the cache and keeps the count.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_snapshot_batch_get_caches_misses_and_counts_hits() {
        let (pd_client, requests) = recording_batch_store();
        let (_, snapshot) = read_pair(&pd_client, 10);
        let snapshot = Arc::new(snapshot);
        for _ in 0..2 {
            let pairs = snapshot
                .batch_get([b"a".to_vec(), b"missing".to_vec()])
                .await
                .unwrap();
            assert_eq!(pairs, [crate::KvPair(b"a".to_vec().into(), b"value".to_vec())]);
        }
        assert_eq!(requests.lock().unwrap().len(), 1);
        assert_eq!(snapshot.snap_cache_hit_count(), 2);
        assert_eq!(snapshot.snap_cache_size(), 2);

        // Two readers of one snapshot read it at once, through `&self`.
        let (first, second) = (Arc::clone(&snapshot), Arc::clone(&snapshot));
        let (left, right) = futures::join!(first.batch_get([b"c".to_vec()]), second.get(b"a".to_vec()));
        assert_eq!(left.unwrap().len(), 1);
        assert_eq!(right.unwrap(), Some(b"value".to_vec()));

        snapshot.set_snapshot_timestamp(Timestamp::from_version(11));
        assert_eq!(snapshot.snap_cache_size(), 0);
        assert_eq!(snapshot.snap_cache_hit_count(), 3);
    }

    /// client-go `KVSnapshot.Get` answers a key it read before from its cache,
    /// a key that does not exist included, except at `MaxUint64`
    /// (`UpdateSnapshotCache`).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_snapshot_caches_its_reads_except_at_max_ts() {
        let (pd_client, requests) = recording_store();
        let (_, snapshot) = read_pair(&pd_client, 10);
        for _ in 0..2 {
            assert_eq!(
                snapshot.get(b"key".to_vec()).await.unwrap(),
                Some(b"value".to_vec())
            );
            assert_eq!(snapshot.get(b"missing".to_vec()).await.unwrap(), None);
        }
        assert_eq!(requests.lock().unwrap().len(), 2);

        requests.lock().unwrap().clear();
        let (_, snapshot) = read_pair(&pd_client, u64::MAX);
        for _ in 0..2 {
            assert_eq!(
                snapshot.get(b"key".to_vec()).await.unwrap(),
                Some(b"value".to_vec())
            );
        }
        assert_eq!(requests.lock().unwrap().len(), 2);
    }

    /// client-go `KVSnapshot.Get(ctx, k)` runs the RPC interceptor its caller
    /// ctx carries, as `KVTxn.Get` does, whether or not the statement charges
    /// `ExecDetails`; one already in the active ctx is not linked twice.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_snapshot_get_runs_the_caller_contexts_interceptor() {
        let manager = crate::MockInterceptorManager::new();
        let (pd_client, _) = recording_store();
        let (_, snapshot) = read_pair(&pd_client, u64::MAX);
        snapshot.set_caller_context(crate::interceptor::with_rpc_interceptor(
            &crate::trace::TraceContext::default(),
            manager.create_mock_interceptor("CALLER"),
        ));
        assert_eq!(
            snapshot.get(b"key".to_vec()).await.unwrap(),
            Some(b"value".to_vec())
        );
        assert_eq!(manager.exec_log(), ["CALLER"]);
        manager.reset();

        let caller = crate::interceptor::with_rpc_interceptor(
            &crate::trace::TraceContext::default(),
            manager.create_mock_interceptor("CALLER"),
        );
        snapshot.set_caller_context(caller.clone());
        snapshot.set_exec_details(Arc::new(crate::util::ExecDetails::default()));
        let value = crate::trace::with_trace_context(caller, async {
            snapshot.get(b"other".to_vec()).await
        })
        .await
        .unwrap();
        assert_eq!(value, Some(b"value".to_vec()));
        assert_eq!(manager.exec_log(), ["CALLER"]);
    }

    /// client-go `KVSnapshot.Get(ctx, k)`'s request carries the trace ID and
    /// the source statement of the ctx it is called with, also when the
    /// calling thread runs under a ctx without the statement's ID.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_snapshot_get_carries_the_caller_contexts_trace() {
        let (pd_client, requests) = recording_store();
        let (_, snapshot) = read_pair(&pd_client, u64::MAX);
        let connection = crate::trace::TraceContext::new().with_source_stmt(kvrpcpb::SourceStmt {
            connection_id: 9,
            ..Default::default()
        });
        snapshot.set_caller_context(connection.with_trace_id(b"statement".to_vec()));
        snapshot.get(b"key".to_vec()).await.unwrap();
        snapshot.set_exec_details(Arc::new(crate::util::ExecDetails::default()));
        crate::trace::with_trace_context(connection, async { snapshot.get(b"other".to_vec()).await })
            .await
            .unwrap();
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for request in &*requests {
            let context = request.context.as_ref().unwrap();
            assert_eq!(context.trace_id[..], b"statement"[..]);
            assert_eq!(context.source_stmt.as_ref().unwrap().connection_id, 9);
        }
    }

    /// client-go `NewTiKVSnapshot`'s sanity check.
    #[test]
    #[should_panic(expected = "try to get snapshot with a large ts")]
    fn a_snapshot_rejects_a_ts_beyond_max_int64() {
        let (pd_client, _) = recording_store();
        KvSnapshot::new(
            Timestamp::from_version(i64::MAX as u64),
            pd_client,
            Keyspace::Disable,
            None,
            ResolveLocksContext::default(),
            None,
            None,
        );
    }
}
