// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Mutex as StdMutex;
use std::sync::RwLock as StdRwLock;
use std::time::Duration;

use fail::fail_point;
use tokio::sync::{oneshot, Mutex, Notify, RwLock, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::sleep;

use crate::async_util::Cancellation;
use crate::backoff::Backoff;
use crate::backoff::DEFAULT_REGION_BACKOFF;
use crate::backoff::OPTIMISTIC_BACKOFF;
use crate::config::get_global_config;
use crate::config::NEXT_GEN;
use crate::interceptor::RpcInterceptorChain;
use crate::kv::HexRepr;
use crate::pd::PdClient;
use crate::resource_control::ResourceGroupControllerHandle;
use crate::stats;

use crate::proto::kvrpcpb;
use crate::proto::kvrpcpb::TxnInfo;
use crate::proto::pdpb::Timestamp;
use crate::region::RegionVerId;
use crate::request::plan::handle_region_error;
use crate::request::plan::{invalidate_connection_for_error, is_grpc_error};
use crate::request::CollectSingle;
use crate::request::CollectWithShard;
use crate::request::EncodeKeyspace;
use crate::request::KeyMode;
use crate::request::Keyspace;
use crate::request::Plan;
use crate::store::RegionStore;
use crate::timestamp::TimestampExt;
use crate::transaction::requests;
use crate::transaction::requests::new_check_secondary_locks_request;
use crate::transaction::requests::new_check_txn_status_request;
use crate::transaction::requests::SecondaryLocksStatus;
use crate::transaction::requests::TransactionStatus;
use crate::transaction::requests::TransactionStatusKind;
use crate::Error;
use crate::Result;

/// Parsed lock metadata exported by client-go's root `txnkv` package.
///
/// The resolver keeps protobuf lock records internally so shared-lock wrappers
/// retain every nested field. This owned view is the source-compatible public
/// value returned by `txnkv::new_lock`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Lock {
    pub key: Vec<u8>,
    pub primary: Vec<u8>,
    pub txn_id: u64,
    pub ttl: u64,
    pub txn_size: u64,
    pub lock_type: i32,
    pub use_async_commit: bool,
    pub lock_for_update_ts: u64,
    pub min_commit_ts: u64,
    pub is_txn_file: bool,
}

impl Lock {
    pub fn from_lock_info(lock: &kvrpcpb::LockInfo) -> Self {
        Self {
            key: lock.key.clone(),
            primary: lock.primary_lock.clone(),
            txn_id: lock.lock_version,
            ttl: lock.lock_ttl,
            txn_size: lock.txn_size,
            lock_type: lock.lock_type,
            use_async_commit: lock.use_async_commit,
            lock_for_update_ts: lock.lock_for_update_ts,
            min_commit_ts: lock.min_commit_ts,
            is_txn_file: lock.is_txn_file,
        }
    }

    pub fn is_pessimistic(&self) -> bool {
        self.lock_type == kvrpcpb::Op::PessimisticLock as i32
            || self.lock_type == kvrpcpb::Op::SharedPessimisticLock as i32
    }

    pub fn is_shared(&self) -> bool {
        self.lock_type == kvrpcpb::Op::SharedLock as i32
    }

    pub fn operation(&self) -> Option<kvrpcpb::Op> {
        kvrpcpb::Op::try_from(self.lock_type).ok()
    }
}

impl From<&kvrpcpb::LockInfo> for Lock {
    fn from(lock: &kvrpcpb::LockInfo) -> Self {
        Self::from_lock_info(lock)
    }
}

impl fmt::Display for Lock {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let lock_type = self.operation().map_or_else(
            || self.lock_type.to_string(),
            |op| op.as_str_name().to_owned(),
        );
        write!(
            formatter,
            "key: {}, primary: {}, txnStartTS: {}, lockForUpdateTS:{}, minCommitTs:{}, ttl: {}, type: {}, UseAsyncCommit: {}, txnSize: {}, isTxnFile: {}",
            crate::redact::key(&self.key),
            crate::redact::key(&self.primary),
            self.txn_id,
            self.lock_for_update_ts,
            self.min_commit_ts,
            self.ttl,
            lock_type,
            self.use_async_commit,
            self.txn_size,
            self.is_txn_file,
        )
    }
}

pub(crate) fn format_key_for_log(key: &[u8]) -> String {
    let prefix_len = key.len().min(16);
    format!("len={}, prefix={}", key.len(), HexRepr(&key[..prefix_len]))
}

#[derive(Default)]
struct RetryForkCancellations(Vec<Cancellation>);

impl Drop for RetryForkCancellations {
    fn drop(&mut self) {
        for cancellation in &self.0 {
            cancellation.cancel();
        }
    }
}

/// client-go's `txnlock.ResolvedCacheSize`.
pub const RESOLVED_CACHE_SIZE: usize = 2048;
/// client-go `internal/client.MaxWriteExecutionTime`.
const LOCK_RESOLVER_MAX_WRITE_EXECUTION_DURATION: Duration = Duration::from_secs(20);
/// client-go's process-wide `AsyncResolveLockSemaphoreLimit`.
pub const ASYNC_RESOLVE_LOCK_SEMAPHORE_LIMIT: usize = 10_000;
static ASYNC_READ_RESOLVE_LOCKS: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(ASYNC_RESOLVE_LOCK_SEMAPHORE_LIMIT)));

#[derive(Clone)]
struct AsyncResolveTaskPool {
    inner: Arc<AsyncResolveTaskPoolInner>,
}

struct AsyncResolveTaskPoolInner {
    semaphore: Arc<Semaphore>,
    cancellation: Cancellation,
    closed: AtomicBool,
    active: AtomicUsize,
    idle: Notify,
}

impl AsyncResolveTaskPool {
    fn new(semaphore: Arc<Semaphore>) -> Self {
        Self {
            inner: Arc::new(AsyncResolveTaskPoolInner {
                semaphore,
                cancellation: Cancellation::default(),
                closed: AtomicBool::new(false),
                active: AtomicUsize::new(0),
                idle: Notify::new(),
            }),
        }
    }

    /// Admit one detached resolver task without waiting for capacity.
    ///
    /// Returning the future on rejection lets the caller execute the exact
    /// same cleanup inline, matching client-go's saturation fallback.
    fn try_spawn<F>(
        &self,
        resolve: F,
        task_kind: &'static str,
    ) -> std::result::Result<JoinHandle<()>, F>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.try_spawn_with_context(
            resolve,
            task_kind,
            crate::async_util::background_rpc_cancellation(),
        )
    }

    fn try_spawn_with_context<F>(
        &self,
        resolve: F,
        task_kind: &'static str,
        background: Option<Cancellation>,
    ) -> std::result::Result<JoinHandle<()>, F>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.try_spawn_with_factory(move |_| resolve, task_kind, background)
            .map_err(|build| build(false))
    }

    fn try_spawn_with_factory<F, B>(
        &self,
        build: B,
        task_kind: &'static str,
        background: Option<Cancellation>,
    ) -> std::result::Result<JoinHandle<()>, B>
    where
        F: Future<Output = ()> + Send + 'static,
        B: FnOnce(bool) -> F + Send + 'static,
    {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(build);
        }
        let permit = match self.inner.semaphore.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => return Err(build),
        };
        self.inner.active.fetch_add(1, Ordering::AcqRel);
        if self.inner.closed.load(Ordering::Acquire) {
            self.inner.active.fetch_sub(1, Ordering::AcqRel);
            self.inner.idle.notify_waiters();
            return Err(build);
        }

        let inner = self.inner.clone();
        Ok(tokio::spawn(async move {
            let cancellation = inner.cancellation.clone();
            stats::add_lock_resolver_async_running_tasks(task_kind, 1);
            let _completion = AsyncResolveTaskCompletion { inner, task_kind };
            let _permit = permit;
            let run = async {
                tokio::select! {
                    _ = build(true) => {}
                    _ = cancellation.cancelled() => {}
                }
            };
            if let Some(background) = background {
                crate::async_util::with_background_rpc_context(background, run).await;
            } else {
                run.await;
            }
        }))
    }

    fn close_now(&self) {
        if !self.inner.closed.swap(true, Ordering::AcqRel) {
            self.inner.cancellation.cancel();
        }
    }

    async fn close(&self) {
        self.close_now();
        loop {
            let idle = self.inner.idle.notified();
            if self.inner.active.load(Ordering::Acquire) == 0 {
                return;
            }
            idle.await;
        }
    }

    #[cfg(test)]
    fn active(&self) -> usize {
        self.inner.active.load(Ordering::Acquire)
    }
}

struct AsyncResolveTaskCompletion {
    inner: Arc<AsyncResolveTaskPoolInner>,
    task_kind: &'static str,
}

impl Drop for AsyncResolveTaskCompletion {
    fn drop(&mut self) {
        stats::add_lock_resolver_async_running_tasks(self.task_kind, -1);
        let previous = self.inner.active.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous > 0, "async resolver task count underflow");
        self.inner.idle.notify_waiters();
    }
}

#[derive(Default)]
struct ResolvedStatusCache {
    statuses: HashMap<u64, Arc<TransactionStatus>>,
    insertion_order: VecDeque<u64>,
}

#[derive(Default)]
struct ResolvingLocks {
    locks: HashMap<u64, Vec<Option<Vec<kvrpcpb::LockInfo>>>>,
    concurrency: HashMap<u64, usize>,
}

/// A lock operation currently being resolved on behalf of a transaction.
///
/// This is the native representation of client-go's `txnlock.ResolvingLock`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvingLock {
    pub txn_id: u64,
    pub lock_txn_id: u64,
    pub key: Vec<u8>,
    pub primary: Vec<u8>,
}

/// Extract the lock carried by a TiKV key error.
///
/// This mirrors client-go's `ExtractLockFromKeyErr`: a shared-lock wrapper is
/// returned as-is so callers that require exactly one lock retain the source
/// behavior. Use [`extract_locks_from_key_error`] when the caller can resolve
/// every shared holder.
pub fn extract_lock_from_key_error(key_error: &kvrpcpb::KeyError) -> Result<kvrpcpb::LockInfo> {
    key_error
        .locked
        .clone()
        .ok_or_else(|| Error::KeyError(Box::new(key_error.clone())))
}

/// Extract every lock represented by a TiKV key error.
///
/// A shared-lock wrapper has unset transaction fields; client-go expands its
/// `shared_lock_infos` instead of passing that wrapper to the resolver. An
/// exclusive lock remains a single-element result.
pub fn extract_locks_from_key_error(
    key_error: &kvrpcpb::KeyError,
) -> Result<Vec<kvrpcpb::LockInfo>> {
    let lock = extract_lock_from_key_error(key_error)?;
    if lock.shared_lock_infos.is_empty() {
        Ok(vec![lock])
    } else {
        Ok(lock.shared_lock_infos)
    }
}

/// Refuse to resolve a shared-lock wrapper before it can be mis-handled.
///
/// The contract (`kvrpcpb.LockInfo.shared_lock_infos`) is explicit: a shared lock's
/// real holders live ONLY in `shared_lock_infos` — "DO NOT read from the wrapper
/// LockInfo", whose own `key`/`lock_version` are unset. Resolving such a wrapper
/// checks transaction 0 and filtering it silently drops the members.
///
/// `SharedPessimisticLock` is different: it is an embedded, concrete holder and
/// client-go's `Lock.IsPessimistic` resolves it through PessimisticRollback.
pub(crate) fn reject_shared_locks(locks: &[kvrpcpb::LockInfo]) -> Result<()> {
    let shared = |l: &kvrpcpb::LockInfo| {
        !l.shared_lock_infos.is_empty() || l.lock_type == kvrpcpb::Op::SharedLock as i32
    };
    if locks.iter().any(shared) {
        return Err(Error::StringError(
            "shared lock wrappers are not resolver inputs; expand shared_lock_infos before \
             resolving them — resolving the wrapper would target the wrong transaction"
                .to_owned(),
        ));
    }
    Ok(())
}

fn is_pessimistic_lock(lock: &kvrpcpb::LockInfo) -> bool {
    matches!(
        lock.lock_type,
        value if value == kvrpcpb::Op::PessimisticLock as i32
            || value == kvrpcpb::Op::SharedPessimisticLock as i32
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_locks_with_ru_details(
    locks: Vec<kvrpcpb::LockInfo>,
    timestamp: Timestamp,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    rpc_interceptor: Option<RpcInterceptorChain>,
    resource_group_name: Option<&str>,
    resource_control: Option<ResourceGroupControllerHandle>,
    ru_details: Option<Arc<crate::RuDetails>>,
) -> Result<Vec<kvrpcpb::LockInfo> /* live_locks */> {
    resolve_locks_with_context(
        locks,
        timestamp,
        pd_client,
        keyspace,
        keyspace_name,
        ResolveLocksContext {
            rpc_interceptor,
            resource_group_name: resource_group_name.map(ToOwned::to_owned),
            resource_control,
            ru_details,
            ..Default::default()
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_locks_with_context(
    locks: Vec<kvrpcpb::LockInfo>,
    timestamp: Timestamp,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    context: ResolveLocksContext,
) -> Result<Vec<kvrpcpb::LockInfo> /* live_locks */> {
    resolve_locks_with_context_result(
        locks,
        timestamp,
        pd_client,
        keyspace,
        keyspace_name,
        context,
    )
    .await
    .map(|result| result.live_locks)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_locks_with_context_result(
    locks: Vec<kvrpcpb::LockInfo>,
    timestamp: Timestamp,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    context: ResolveLocksContext,
) -> Result<ResolveLocksResult> {
    resolve_locks_with_context_inner(
        locks,
        timestamp,
        pd_client,
        keyspace,
        keyspace_name,
        context,
        None,
    )
    .await
}

/// Source `LockResolver.ResolveLocksForRead`: record final status in the
/// snapshot context so TiKV can ignore or read through the lock on retry.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_locks_for_read_with_context(
    locks: Vec<kvrpcpb::LockInfo>,
    timestamp: Timestamp,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    context: ResolveLocksContext,
    read_lock_context: &ReadLockContext,
) -> Result<Vec<kvrpcpb::LockInfo> /* live_locks */> {
    resolve_locks_for_read_with_context_result(
        locks,
        timestamp,
        pd_client,
        keyspace,
        keyspace_name,
        context,
        read_lock_context,
    )
    .await
    .map(|result| result.live_locks)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_locks_for_read_with_context_result(
    locks: Vec<kvrpcpb::LockInfo>,
    timestamp: Timestamp,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    context: ResolveLocksContext,
    read_lock_context: &ReadLockContext,
) -> Result<ResolveLocksResult> {
    resolve_locks_with_context_inner(
        locks,
        timestamp,
        pd_client,
        keyspace,
        keyspace_name,
        context,
        Some(read_lock_context),
    )
    .await
}

/// The native form of client-go's `ResolveLockResult` used by retry owners.
/// Public Rust compatibility APIs still expose only the live locks.
#[derive(Debug, Default)]
pub(crate) struct ResolveLocksResult {
    pub(crate) live_locks: Vec<kvrpcpb::LockInfo>,
    pub(crate) ms_before_expired: i64,
    pub(crate) ignore_locks: Vec<u64>,
    pub(crate) access_locks: Vec<u64>,
}

#[allow(clippy::too_many_arguments)]
async fn resolve_locks_with_context_inner(
    locks: Vec<kvrpcpb::LockInfo>,
    timestamp: Timestamp,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    context: ResolveLocksContext,
    read_lock_context: Option<&ReadLockContext>,
) -> Result<ResolveLocksResult> {
    if locks.is_empty() {
        return resolve_locks_with_context_body(
            locks,
            timestamp,
            pd_client,
            keyspace,
            keyspace_name,
            context,
            read_lock_context,
        )
        .await;
    }

    let trace_context = context.trace_context.clone();
    let caller_start_ts = timestamp.version();
    let lock_count = locks.len();
    let for_read = read_lock_context.is_some();
    let lite = context.force_lite
        || locks.iter().all(|lock| {
            lock.txn_size < get_global_config().tikv_client.resolve_lock_lite_threshold
        });
    let before_read_locks = read_lock_context.map(ReadLockContext::snapshot);
    if crate::trace::is_category_enabled(crate::trace::Category::TransactionLockResolve) {
        crate::trace::trace_event(
            &trace_context,
            crate::trace::Category::TransactionLockResolve,
            "resolve_locks.start",
            &[
                crate::trace::TraceField::new("callerStartTS", caller_start_ts),
                crate::trace::TraceField::new("lockCount", lock_count),
                crate::trace::TraceField::new("forRead", for_read),
                crate::trace::TraceField::new("lite", lite),
            ],
        );
    }

    let result = crate::trace::with_trace_context(
        trace_context.clone(),
        resolve_locks_with_context_body(
            locks,
            timestamp,
            pd_client,
            keyspace,
            keyspace_name,
            context,
            read_lock_context,
        ),
    )
    .await;
    if crate::trace::is_category_enabled(crate::trace::Category::TransactionLockResolve) {
        let (ignored_locks, accessible_locks) = match (before_read_locks, read_lock_context) {
            (Some((before_resolved, before_committed)), Some(read_lock_context)) => {
                let (after_resolved, after_committed) = read_lock_context.snapshot();
                let before_resolved = before_resolved.into_iter().collect::<HashSet<_>>();
                let before_committed = before_committed.into_iter().collect::<HashSet<_>>();
                (
                    after_resolved
                        .into_iter()
                        .filter(|txn| !before_resolved.contains(txn))
                        .count(),
                    after_committed
                        .into_iter()
                        .filter(|txn| !before_committed.contains(txn))
                        .count(),
                )
            }
            _ => (0, 0),
        };
        let mut fields = vec![
            crate::trace::TraceField::new("callerStartTS", caller_start_ts),
            crate::trace::TraceField::new("lockCount", lock_count),
            crate::trace::TraceField::new(
                "ttl",
                result.as_ref().map_or(0, |result| result.ms_before_expired),
            ),
            crate::trace::TraceField::new("ignoredLocks", ignored_locks),
            crate::trace::TraceField::new("accessibleLocks", accessible_locks),
        ];
        if let Err(error) = &result {
            fields.push(crate::trace::TraceField::new("error", error.to_string()));
        }
        crate::trace::trace_event(
            &trace_context,
            crate::trace::Category::TransactionLockResolve,
            "resolve_locks.finish",
            &fields,
        );
    }
    result
}

/// Go `LockResolver.ResolveLocksWithOpts`, including `resolveAsyncCommitLock`.
#[allow(clippy::too_many_arguments)]
async fn resolve_locks_with_context_body(
    locks: Vec<kvrpcpb::LockInfo>,
    timestamp: Timestamp,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    context: ResolveLocksContext,
    read_lock_context: Option<&ReadLockContext>,
) -> Result<ResolveLocksResult> {
    reject_shared_locks(&locks)?;
    // client-go ResolveLocksWithOpts returns before consulting the oracle when
    // no locks were supplied. This also keeps an empty retry path independent
    // of PD availability.
    if locks.is_empty() {
        return Ok(ResolveLocksResult::default());
    }
    stats::increment_lock_resolver_action("resolve");
    // TTL zero is TiKV's unconditional-resolution protocol. It must also
    // remain usable when the timestamp oracle is unavailable.
    let ts = if locks.iter().any(|lock| lock.lock_ttl != 0) {
        context.store_oracle.get_timestamp(&pd_client).await?
    } else {
        Timestamp::from_version(0)
    };
    let caller_start_ts = timestamp.version();
    let current_ts = ts.version();

    let for_read = read_lock_context.is_some();
    let mut hints = Vec::with_capacity(locks.len());
    let mut live_locks = Vec::new();
    let mut ms_before_expired = None;
    let pessimistic_region_resolve = context.pessimistic_region_resolve;
    let force_lite = context.force_lite;
    let mut lock_resolver = LockResolver::new(context);
    let mut read_lite_cleanups = HashMap::new();
    let mut synchronous_lite_cleanups = HashMap::new();

    // records the commit version of each primary lock (representing the status of the transaction)
    let mut commit_versions: HashMap<u64, u64> = HashMap::new();
    let mut clean_regions: HashMap<u64, HashSet<RegionVerId>> = HashMap::new();
    let mut pessimistic_clean_regions: HashMap<u64, HashSet<RegionVerId>> = HashMap::new();
    let mut fully_resolved_async_txns = HashSet::new();
    // We must check txn status for *all* locks, not only TTL-expired ones.
    //
    // TTL only indicates whether a lock is *possibly* orphaned; it does not mean the transaction
    // is still running. A transaction may already be committed/rolled back while its locks are
    // still visible (e.g. cleanup/resolve hasn't finished, retries after region errors, etc.).
    // If we only resolve TTL-expired locks, we can unnecessarily sleep/backoff until TTL even
    // though `CheckTxnStatus` would already report `Committed`/`RolledBack`.
    //
    // This matches the client-go `LockResolver.ResolveLocksWithOpts` flow: query txn status for
    // each encountered lock, then resolve immediately when the status is final.
    for lock in locks {
        hints.push((lock.lock_version, None));
        let hint = &mut hints.last_mut().unwrap().1;
        if fully_resolved_async_txns.contains(&lock.lock_version) {
            if let Some(status) = lock_resolver.ctx.get_resolved(lock.lock_version).await {
                *hint = lock_status_hint(&status, caller_start_ts, for_read);
            }
            continue;
        }
        if let Some(commit) = commit_versions.get(&lock.lock_version) {
            *hint = Some(commit_lock_hint(*commit, caller_start_ts));
        }
        let region_ver_id = pd_client
            .region_for_key(&lock.key.clone().into())
            .await?
            .ver_id();
        // skip if the region is cleaned
        if hint.is_some()
            && clean_regions
                .get(&lock.lock_version)
                .map(|regions| regions.contains(&region_ver_id))
                .unwrap_or(false)
        {
            continue;
        }

        let commit_version = match commit_versions.get(&lock.lock_version) {
            Some(&commit_version) => Some(commit_version),
            None => {
                // TODO: handle primary mismatch error.
                let mut status = lock_resolver
                    .get_txn_status_from_lock(
                        OPTIMISTIC_BACKOFF,
                        &lock,
                        caller_start_ts,
                        current_ts,
                        false,
                        pd_client.clone(),
                        keyspace,
                        keyspace_name,
                    )
                    .await?;
                *hint = lock_status_hint(&status, caller_start_ts, for_read);
                let cached_async_primary = if status.is_status_determined() {
                    lock_resolver
                        .ctx
                        .get_resolved_async_commit_primary(lock.lock_version)
                        .await
                } else {
                    None
                };
                if let Some(primary_lock) = cached_async_primary {
                    stats::increment_lock_resolver_action("expired");
                    stats::increment_lock_resolver_action("resolve_async_commit");
                    let commit_version = status.commit_ts();
                    *hint = Some(commit_lock_hint(commit_version, caller_start_ts));
                    // Go `LockResolver.resolveAsyncCommitLock`: cached primary
                    // metadata came from a decoded response. Native routing and
                    // request plans require physical secondary keys as well.
                    let mut keys = primary_lock
                        .secondaries
                        .into_iter()
                        .map(|key| {
                            crate::Key::from(key)
                                .encode_keyspace(keyspace, KeyMode::Txn)
                                .into()
                        })
                        .collect::<Vec<Vec<u8>>>();
                    keys.push(lock.primary_lock.clone());
                    if let Some(read_lock_context) = read_lock_context {
                        schedule_read_async_commit_cleanup(
                            &lock,
                            commit_version,
                            keys,
                            pd_client.clone(),
                            keyspace,
                            keyspace_name,
                            &lock_resolver.ctx,
                        )
                        .await?;
                        record_read_lock_status(
                            read_lock_context,
                            lock.lock_version,
                            commit_version,
                            caller_start_ts,
                            status.action,
                        );
                    } else {
                        commit_versions.insert(lock.lock_version, commit_version);
                        schedule_grouped_read_cleanup(
                            keys,
                            lock.primary_lock.clone(),
                            false,
                            lock.lock_version,
                            commit_version,
                            lock.is_txn_file,
                            pd_client.clone(),
                            keyspace,
                            keyspace_name.map(ToOwned::to_owned),
                            lock_resolver.ctx.request_source.clone(),
                            lock_resolver.ctx.rpc_interceptor.clone(),
                            lock_resolver.ctx.resource_group_name.clone(),
                            lock_resolver.ctx.resource_control.clone(),
                            lock_resolver.ctx.ru_details.clone(),
                            lock_resolver.ctx.async_resolve_pool.clone(),
                            OPTIMISTIC_BACKOFF,
                            lock_resolver.ctx.retry_owner.clone(),
                            true,
                            false,
                            "resolve_async_commit_region",
                            "async_resolve_async_commit_region_fallback",
                        )
                        .await?;
                    }
                    fully_resolved_async_txns.insert(lock.lock_version);
                    continue;
                }

                let async_primary = status
                    .primary_lock
                    .as_ref()
                    .filter(|primary| {
                        primary.use_async_commit && (status.ttl() == 0 || status.is_expired)
                    })
                    .map(|primary| {
                        (
                            primary.secondaries.clone(),
                            primary.min_commit_ts,
                            primary.clone(),
                        )
                    });

                if let Some((secondary_keys, primary_min_commit_ts, primary_lock)) = async_primary {
                    stats::increment_lock_resolver_action("expired");
                    stats::increment_lock_resolver_action("resolve_async_commit");
                    let mut secondary_status = lock_resolver
                        .check_all_secondaries(
                            pd_client.clone(),
                            keyspace,
                            keyspace_name,
                            secondary_keys,
                            lock.lock_version,
                        )
                        .await?;

                    if let Some(commit_version) = secondary_status
                        .determine_commit_ts(lock.lock_version, primary_min_commit_ts)?
                    {
                        *hint = Some(commit_lock_hint(commit_version, caller_start_ts));
                        let mut determined_status = (*status).clone();
                        determined_status.kind = if commit_version == 0 {
                            TransactionStatusKind::RolledBack
                        } else {
                            TransactionStatusKind::Committed(Timestamp::from_version(
                                commit_version,
                            ))
                        };
                        determined_status.is_expired = false;
                        let determined_status = Arc::new(determined_status);
                        lock_resolver
                            .ctx
                            .save_resolved_with_async_commit_primary(
                                lock.lock_version,
                                determined_status,
                                Some(primary_lock),
                            )
                            .await;

                        if let Some(read_lock_context) = read_lock_context {
                            let keys =
                                secondary_status.keys_to_resolve(&lock.primary_lock, keyspace);
                            schedule_read_async_commit_cleanup(
                                &lock,
                                commit_version,
                                keys,
                                pd_client.clone(),
                                keyspace,
                                keyspace_name,
                                &lock_resolver.ctx,
                            )
                            .await?;
                            record_read_lock_status(
                                read_lock_context,
                                lock.lock_version,
                                commit_version,
                                caller_start_ts,
                                status.action,
                            );
                            fully_resolved_async_txns.insert(lock.lock_version);
                            continue;
                        }

                        commit_versions.insert(lock.lock_version, commit_version);
                        schedule_grouped_read_cleanup(
                            secondary_status.keys_to_resolve(&lock.primary_lock, keyspace),
                            lock.primary_lock.clone(),
                            false,
                            lock.lock_version,
                            commit_version,
                            lock.is_txn_file,
                            pd_client.clone(),
                            keyspace,
                            keyspace_name.map(ToOwned::to_owned),
                            lock_resolver.ctx.request_source.clone(),
                            lock_resolver.ctx.rpc_interceptor.clone(),
                            lock_resolver.ctx.resource_group_name.clone(),
                            lock_resolver.ctx.resource_control.clone(),
                            lock_resolver.ctx.ru_details.clone(),
                            lock_resolver.ctx.async_resolve_pool.clone(),
                            OPTIMISTIC_BACKOFF,
                            lock_resolver.ctx.retry_owner.clone(),
                            true,
                            false,
                            "resolve_async_commit_region",
                            "async_resolve_async_commit_region_fallback",
                        )
                        .await?;
                        fully_resolved_async_txns.insert(lock.lock_version);
                        continue;
                    }

                    // A complete secondary response containing a non-async
                    // lock is client-go's nonAsyncCommitLock fallback.
                    status = lock_resolver
                        .get_txn_status_from_lock(
                            OPTIMISTIC_BACKOFF,
                            &lock,
                            caller_start_ts,
                            current_ts,
                            true,
                            pd_client.clone(),
                            keyspace,
                            keyspace_name,
                        )
                        .await?;
                }

                *hint = lock_status_hint(&status, caller_start_ts, for_read);
                if let (Some(read_context), Some(hint)) = (read_lock_context, hint.as_ref()) {
                    match hint {
                        LockResultHint::Ignore => read_context.add_resolved(lock.lock_version),
                        LockResultHint::Access => read_context.add_committed(lock.lock_version),
                    }
                }
                if for_read && status.ttl() != 0 && hint.is_some() {
                    continue;
                }
                if is_pessimistic_lock(&lock) {
                    if let TransactionStatusKind::Locked(ttl, lock_info) = &status.kind {
                        // client-go treats a nonzero CheckTxnStatus TTL as
                        // live here. TiKV owns expiry/rollback for ordinary
                        // pessimistic locks; only async-commit locks use the
                        // separate client-side expiry path above.
                        stats::increment_lock_resolver_action("not_expired");
                        update_ms_before_expired(
                            &mut ms_before_expired,
                            lock_until_expired_ms(
                                lock.lock_version,
                                *ttl,
                                lock_resolver
                                    .last_status_timestamp
                                    .clone()
                                    .unwrap_or_else(|| Timestamp::from_version(current_ts)),
                            ),
                        );
                        live_locks.push(lock_info.clone());
                        continue;
                    }
                    stats::increment_lock_resolver_action("expired");
                    let cleaned_regions = pessimistic_clean_regions
                        .entry(lock.lock_version)
                        .or_default();
                    lock_resolver
                        .resolve_pessimistic_lock(
                            pd_client.clone(),
                            keyspace,
                            keyspace_name,
                            &lock,
                            pessimistic_region_resolve,
                            cleaned_regions,
                        )
                        .await?;
                    continue;
                }
                match &status.kind {
                    TransactionStatusKind::Committed(ts) => {
                        stats::increment_lock_resolver_action("expired");
                        let commit_version = ts.version();
                        if let Some(read_lock_context) = read_lock_context {
                            schedule_or_collect_read_lite_cleanup(
                                &mut read_lite_cleanups,
                                &lock,
                                commit_version,
                                pd_client.clone(),
                                keyspace,
                                keyspace_name,
                                &lock_resolver.ctx,
                                force_lite,
                            )
                            .await?;
                            record_read_lock_status(
                                read_lock_context,
                                lock.lock_version,
                                commit_version,
                                caller_start_ts,
                                status.action,
                            );
                            continue;
                        }
                        commit_versions.insert(lock.lock_version, commit_version);
                        Some(commit_version)
                    }
                    TransactionStatusKind::RolledBack => {
                        stats::increment_lock_resolver_action("expired");
                        if let Some(read_lock_context) = read_lock_context {
                            schedule_or_collect_read_lite_cleanup(
                                &mut read_lite_cleanups,
                                &lock,
                                0,
                                pd_client.clone(),
                                keyspace,
                                keyspace_name,
                                &lock_resolver.ctx,
                                force_lite,
                            )
                            .await?;
                            if status.is_rolled_back()
                                || status.action == kvrpcpb::Action::MinCommitTsPushed
                            {
                                read_lock_context.add_resolved(lock.lock_version);
                            }
                            continue;
                        }
                        if status.is_status_determined() {
                            commit_versions.insert(lock.lock_version, 0);
                        }
                        Some(0)
                    }
                    TransactionStatusKind::Locked(ttl, lock_info) => {
                        if let Some(read_lock_context) = read_lock_context {
                            if status.action == kvrpcpb::Action::MinCommitTsPushed {
                                read_lock_context.add_resolved(lock.lock_version);
                                continue;
                            }
                        }
                        if status.is_expired {
                            stats::increment_lock_resolver_action("expired");
                        } else {
                            stats::increment_lock_resolver_action("not_expired");
                        }
                        update_ms_before_expired(
                            &mut ms_before_expired,
                            lock_until_expired_ms(
                                lock.lock_version,
                                *ttl,
                                lock_resolver
                                    .last_status_timestamp
                                    .clone()
                                    .unwrap_or_else(|| Timestamp::from_version(current_ts)),
                            ),
                        );
                        live_locks.push(lock_info.clone());
                        None
                    }
                }
            }
        };

        if let Some(commit_version) = commit_version {
            if let Some(read_lock_context) = read_lock_context {
                schedule_or_collect_read_lite_cleanup(
                    &mut read_lite_cleanups,
                    &lock,
                    commit_version,
                    pd_client.clone(),
                    keyspace,
                    keyspace_name,
                    &lock_resolver.ctx,
                    force_lite,
                )
                .await?;
                record_read_lock_status(
                    read_lock_context,
                    lock.lock_version,
                    commit_version,
                    caller_start_ts,
                    kvrpcpb::Action::NoAction,
                );
                continue;
            }
            let resolve_lite = force_lite
                || lock.txn_size < get_global_config().tikv_client.resolve_lock_lite_threshold;
            if resolve_lite {
                if lock.key != lock.primary_lock {
                    let cleanup = synchronous_lite_cleanups
                        .entry(lock.lock_version)
                        .or_insert_with(|| ReadLiteCleanup {
                            lock: lock.clone(),
                            commit_version,
                            keys: Vec::new(),
                        });
                    debug_assert_eq!(cleanup.commit_version, commit_version);
                    cleanup.keys.push(lock.key.clone());
                }
                continue;
            }
            let cleaned_region = resolve_lock_with_retry_inner(
                &Lock::from(&lock),
                commit_version,
                force_lite,
                pd_client.clone(),
                keyspace,
                keyspace_name,
                &lock_resolver.ctx.request_source,
                lock_resolver.ctx.rpc_interceptor.clone(),
                lock_resolver.ctx.resource_group_name.as_deref(),
                lock_resolver.ctx.resource_control.clone(),
                lock_resolver.ctx.ru_details.clone(),
                OPTIMISTIC_BACKOFF,
                lock_resolver.ctx.retry_owner.clone(),
                false,
            )
            .await?;
            if !resolve_lite {
                clean_regions
                    .entry(lock.lock_version)
                    .or_default()
                    .insert(cleaned_region);
            }
        }
    }
    for cleanup in synchronous_lite_cleanups.into_values() {
        resolve_lite_locks_with_retry_for_read_cleanup(
            &cleanup.keys,
            &cleanup.lock.primary_lock,
            false,
            cleanup.lock.lock_version,
            cleanup.commit_version,
            cleanup.lock.is_txn_file,
            pd_client.clone(),
            keyspace,
            keyspace_name,
            &lock_resolver.ctx.request_source,
            lock_resolver.ctx.rpc_interceptor.clone(),
            lock_resolver.ctx.resource_group_name.as_deref(),
            lock_resolver.ctx.resource_control.clone(),
            lock_resolver.ctx.ru_details.clone(),
            OPTIMISTIC_BACKOFF,
            lock_resolver.ctx.retry_owner.clone(),
            true,
            true,
        )
        .await?;
    }
    for cleanup in read_lite_cleanups.into_values() {
        schedule_read_lite_cleanup(
            cleanup,
            pd_client.clone(),
            keyspace,
            keyspace_name,
            &lock_resolver.ctx,
        )
        .await;
    }
    let ignore_locks = hints
        .iter()
        .filter_map(|(id, hint)| matches!(hint, Some(LockResultHint::Ignore)).then_some(*id))
        .collect();
    let access_locks = hints
        .iter()
        .filter_map(|(id, hint)| matches!(hint, Some(LockResultHint::Access)).then_some(*id))
        .collect();
    if ms_before_expired.is_some_and(|ttl| ttl > 0) {
        stats::increment_lock_resolver_action("wait_expired");
    }
    Ok(ResolveLocksResult {
        live_locks,
        ms_before_expired: ms_before_expired.unwrap_or(0),
        ignore_locks,
        access_locks,
    })
}

fn update_ms_before_expired(current: &mut Option<i64>, remaining_ms: i64) {
    let remaining_ms = remaining_ms.max(0);
    *current = Some(current.map_or(remaining_ms, |existing| existing.min(remaining_ms)));
}

struct ReadLiteCleanup {
    lock: kvrpcpb::LockInfo,
    commit_version: u64,
    keys: Vec<Vec<u8>>,
}

#[allow(clippy::too_many_arguments)]
async fn schedule_or_collect_read_lite_cleanup(
    cleanups: &mut HashMap<u64, ReadLiteCleanup>,
    lock: &kvrpcpb::LockInfo,
    commit_version: u64,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    context: &ResolveLocksContext,
    force_lite: bool,
) -> Result<()> {
    if force_lite || lock.txn_size < get_global_config().tikv_client.resolve_lock_lite_threshold {
        let cleanup = cleanups
            .entry(lock.lock_version)
            .or_insert_with(|| ReadLiteCleanup {
                lock: lock.clone(),
                commit_version,
                keys: Vec::new(),
            });
        debug_assert_eq!(cleanup.commit_version, commit_version);
        cleanup.keys.push(lock.key.clone());
    } else {
        schedule_read_lock_cleanup(
            lock,
            commit_version,
            pd_client,
            keyspace,
            keyspace_name,
            context,
        )
        .await?;
    }
    Ok(())
}

fn record_read_lock_status(
    read_lock_context: &ReadLockContext,
    txn_id: u64,
    commit_version: u64,
    caller_start_ts: u64,
    action: kvrpcpb::Action,
) {
    if action == kvrpcpb::Action::MinCommitTsPushed
        || commit_version == 0
        || commit_version > caller_start_ts
    {
        read_lock_context.add_resolved(txn_id);
    } else {
        read_lock_context.add_committed(txn_id);
    }
}

/// Client-go schedules read cleanup outside the caller's context when the
/// pool admits it; saturation falls back to inline cleanup and
/// propagates its error, as in client-go's ordinary resolveLock path.
#[allow(clippy::too_many_arguments)]
async fn schedule_read_lock_cleanup(
    lock: &kvrpcpb::LockInfo,
    commit_version: u64,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    context: &ResolveLocksContext,
) -> Result<()> {
    let lock = lock.clone();
    let keyspace_name = keyspace_name.map(ToOwned::to_owned);
    schedule_read_cleanup_with_policy(
        context.clone(),
        true,
        move |context| async move {
            resolve_lock_with_retry_inner(
                &Lock::from(&lock),
                commit_version,
                false,
                pd_client,
                keyspace,
                keyspace_name.as_deref(),
                &context.request_source,
                context.rpc_interceptor,
                context.resource_group_name.as_deref(),
                context.resource_control,
                context.ru_details,
                OPTIMISTIC_BACKOFF,
                context.retry_owner,
                true,
            )
            .await
            .map(|_| ())
        },
        "read_resolve",
        "read_async_resolve_fallback",
    )
    .await
}

/// Resolve the collected lite keys once per current region. The source defers
/// this work until every lock status is known so a read neither waits for
/// cleanup nor sends one key-scoped ResolveLock RPC per encountered lock.
#[allow(clippy::too_many_arguments)]
async fn schedule_read_lite_cleanup(
    cleanup: ReadLiteCleanup,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    context: &ResolveLocksContext,
) {
    let keyspace_name = keyspace_name.map(ToOwned::to_owned);
    let _ = schedule_read_cleanup_with_policy(
        context.clone(),
        true,
        move |context| async move {
            schedule_grouped_read_cleanup(
                cleanup.keys,
                cleanup.lock.primary_lock,
                true,
                cleanup.lock.lock_version,
                cleanup.commit_version,
                cleanup.lock.is_txn_file,
                pd_client,
                keyspace,
                keyspace_name,
                context.request_source.clone(),
                context.rpc_interceptor,
                context.resource_group_name,
                context.resource_control,
                context.ru_details,
                context.async_resolve_pool,
                OPTIMISTIC_BACKOFF,
                context.retry_owner,
                false,
                true,
                "read_resolve",
                "read_async_resolve_fallback",
            )
            .await
        },
        "read_resolve",
        "read_async_resolve_fallback",
    )
    .await;
}

/// Expired async-commit recovery determines the full transaction outcome, so
/// client-go resolves its recovered secondary set plus primary rather than
/// only the lock which caused the read retry.
#[allow(clippy::too_many_arguments)]
async fn schedule_read_async_commit_cleanup(
    lock: &kvrpcpb::LockInfo,
    commit_version: u64,
    keys: Vec<Vec<u8>>,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    context: &ResolveLocksContext,
) -> Result<()> {
    let lock = lock.clone();
    let keyspace_name = keyspace_name.map(ToOwned::to_owned);
    schedule_read_cleanup_with_policy(
        context.clone(),
        false,
        move |context| async move {
            schedule_grouped_read_cleanup(
                keys,
                lock.primary_lock,
                false,
                lock.lock_version,
                commit_version,
                lock.is_txn_file,
                pd_client,
                keyspace,
                keyspace_name,
                context.request_source.clone(),
                context.rpc_interceptor,
                context.resource_group_name,
                context.resource_control,
                context.ru_details,
                context.async_resolve_pool,
                OPTIMISTIC_BACKOFF,
                context.retry_owner,
                true,
                false,
                "resolve_async_commit_region",
                "async_resolve_async_commit_region_fallback",
            )
            .await
        },
        "resolve_async_commit",
        "async_resolve_async_commit_fallback",
    )
    .await
}

async fn schedule_read_cleanup_with_policy<F, B>(
    context: ResolveLocksContext,
    preserve_request_source: bool,
    build: B,
    task_kind: &'static str,
    fallback_action: &'static str,
) -> Result<()>
where
    F: Future<Output = Result<()>> + Send + 'static,
    B: FnOnce(ResolveLocksContext) -> F + Send + 'static,
{
    let pool = context.async_resolve_pool.clone();
    let (result_tx, result_rx) = oneshot::channel();
    let deferred = move |admitted| async move {
        let context = if admitted {
            context.for_async_cleanup(preserve_request_source)
        } else {
            context
        };
        let _ = result_tx.send(build(context).await);
    };
    match pool.try_spawn_with_factory(deferred, task_kind, Some(pool.inner.cancellation.clone())) {
        Ok(_) => Ok(()),
        Err(deferred) => {
            stats::increment_lock_resolver_action(fallback_action);
            deferred(false).await;
            result_rx
                .await
                .map_err(|_| Error::StringError("resolver cleanup cancelled".into()))?
        }
    }
}

#[cfg(test)]
async fn schedule_read_cleanup_task<F>(
    pool: AsyncResolveTaskPool,
    resolve: F,
    task_kind: &'static str,
    fallback_action: &'static str,
) -> Option<JoinHandle<()>>
where
    F: Future<Output = ()> + Send + 'static,
{
    // Go uses the resolver context only after admission. A rejected task
    // runs under its caller's context, which may itself be a background task.
    match pool.try_spawn_with_context(resolve, task_kind, Some(pool.inner.cancellation.clone())) {
        Ok(task) => Some(task),
        Err(resolve) => {
            stats::increment_lock_resolver_action(fallback_action);
            resolve.await;
            None
        }
    }
}

/// client-go schedules one task to group a multi-key cleanup, then fans its
/// region RPCs back out through the same bounded pool. Each child retains the
/// native per-key retry and regrouping behavior when a region changes.
#[allow(clippy::too_many_arguments)]
async fn schedule_grouped_read_cleanup(
    keys: Vec<Vec<u8>>,
    primary_lock: Vec<u8>,
    skip_checked_primary: bool,
    start_version: u64,
    commit_version: u64,
    is_txn_file: bool,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    keyspace_name: Option<String>,
    request_source: String,
    rpc_interceptor: Option<RpcInterceptorChain>,
    resource_group_name: Option<String>,
    resource_control: Option<ResourceGroupControllerHandle>,
    ru_details: Option<Arc<crate::RuDetails>>,
    async_resolve_pool: AsyncResolveTaskPool,
    region_backoff: Backoff,
    retry_owner: Option<Arc<Mutex<crate::retry::RetryBackoffer>>>,
    always_fan_out: bool,
    lite_batch: bool,
    region_task_kind: &'static str,
    region_fallback_action: &'static str,
) -> Result<()> {
    if keys.len() == 1 && !always_fan_out {
        return resolve_lite_locks_with_retry_for_read_cleanup(
            &keys,
            &primary_lock,
            skip_checked_primary,
            start_version,
            commit_version,
            is_txn_file,
            pd_client,
            keyspace,
            keyspace_name.as_deref(),
            &request_source,
            rpc_interceptor,
            resource_group_name.as_deref(),
            resource_control,
            ru_details,
            region_backoff,
            retry_owner,
            lite_batch,
            lite_batch,
        )
        .await;
    }

    let mut regions: HashMap<RegionVerId, Vec<Vec<u8>>> = HashMap::new();
    for key in &keys {
        let store = pd_client.clone().store_for_key(&key.clone().into()).await?;
        regions
            .entry(store.region_with_leader.ver_id())
            .or_default()
            .push(key.clone());
    }

    let mut region_results = Vec::with_capacity(regions.len());
    let mut cancellations = RetryForkCancellations::default();
    let last_completed = Arc::new(StdMutex::new(None::<crate::retry::RetryBackoffer>));
    for region_keys in regions.into_values() {
        let primary_lock = primary_lock.clone();
        let pd_client = pd_client.clone();
        let keyspace_name = keyspace_name.clone();
        let backoff = region_backoff.clone();
        let mut context = ResolveLocksContext {
            request_source: request_source.clone(),
            rpc_interceptor: rpc_interceptor.clone(),
            resource_group_name: resource_group_name.clone(),
            resource_control: resource_control.clone(),
            ru_details: ru_details.clone(),
            async_resolve_pool: async_resolve_pool.clone(),
            retry_owner: retry_owner.clone(),
            ..Default::default()
        };
        if !lite_batch {
            if let Some(owner) = &retry_owner {
                let (child, cancellation) = owner.lock().await.fork();
                cancellations.0.push(cancellation);
                context.retry_owner = Some(Arc::new(Mutex::new(child)));
            }
        }
        let child = context.retry_owner.clone();
        let resolve = move |context: ResolveLocksContext| async move {
            resolve_lite_locks_with_retry_for_read_cleanup(
                &region_keys,
                &primary_lock,
                false,
                start_version,
                commit_version,
                is_txn_file,
                pd_client,
                keyspace,
                keyspace_name.as_deref(),
                &context.request_source,
                context.rpc_interceptor,
                context.resource_group_name.as_deref(),
                context.resource_control,
                context.ru_details,
                backoff,
                context.retry_owner,
                false,
                lite_batch,
            )
            .await
        };
        if lite_batch {
            // Go's for-read lite children are independently admitted and are
            // not joined. Only accepted children receive a background budget.
            let _ = schedule_read_cleanup_with_policy(
                context,
                true,
                resolve,
                region_task_kind,
                region_fallback_action,
            )
            .await;
            continue;
        }
        let (result_tx, result_rx) = oneshot::channel();
        let last_completed = last_completed.clone();
        let resolve = async move {
            let result = resolve(context).await;
            if let Some(child) = child {
                *last_completed.lock().unwrap() = Some(child.lock().await.clone());
            }
            let _ = result_tx.send(result);
        };
        // Async-commit region workers are joined children of the caller;
        // scheduling alone must not detach foreground cancellation.
        if let Err(resolve) = async_resolve_pool.try_spawn(resolve, region_task_kind) {
            stats::increment_lock_resolver_action(region_fallback_action);
            resolve.await;
        }
        region_results.push(result_rx);
    }

    let mut errors = Vec::new();
    for result in region_results {
        match result.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => errors.push(error.to_string()),
            Err(_) => errors.push("async resolver task was cancelled".to_owned()),
        }
    }
    if let Some(parent) = &retry_owner {
        let completed = last_completed.lock().unwrap().take();
        if let Some(completed) = completed {
            parent.lock().await.update_using_forked(&completed);
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(Error::StringError(format!(
            "async commit recovery finished with errors: {errors:?}"
        )))
    }
}

#[allow(clippy::too_many_arguments)]
async fn resolve_lite_locks_with_retry_for_read_cleanup(
    keys: &[Vec<u8>],
    primary_lock: &[u8],
    skip_checked_primary: bool,
    start_version: u64,
    commit_version: u64,
    is_txn_file: bool,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    request_source: &str,
    rpc_interceptor: Option<RpcInterceptorChain>,
    resource_group_name: Option<&str>,
    resource_control: Option<ResourceGroupControllerHandle>,
    ru_details: Option<Arc<crate::RuDetails>>,
    mut backoff: Backoff,
    retry_owner: Option<Arc<Mutex<crate::retry::RetryBackoffer>>>,
    count_resolve: bool,
    count_lite: bool,
) -> Result<()> {
    // `resolveLock(lite=true)` skips its already-checked primary. A multi-key
    // batch deliberately retains the primary, matching client-go's
    // `resolveRegionLocks` path.
    if skip_checked_primary && keys.len() == 1 && keys[0] == primary_lock {
        return Ok(());
    }

    loop {
        let mut regions: HashMap<RegionVerId, (RegionStore, Vec<Vec<u8>>)> = HashMap::new();
        for key in keys {
            let store = pd_client.clone().store_for_key(&key.clone().into()).await?;
            regions
                .entry(store.region_with_leader.ver_id())
                .or_insert_with(|| (store, Vec::new()))
                .1
                .push(key.clone());
        }

        let mut retry = None;
        for (_, (store, region_keys)) in regions {
            let mut request =
                requests::new_resolve_lock_request(start_version, commit_version, is_txn_file);
            request.keys = region_keys;
            if count_resolve {
                stats::increment_lock_resolver_action("query_resolve_locks");
            }
            if count_lite {
                stats::increment_lock_resolver_action("query_resolve_lock_lite");
            }
            let plan_builder =
                match crate::request::PlanBuilder::new(pd_client.clone(), keyspace, request)
                    .keyspace_name_option(keyspace_name)
                    .request_source(request_source)
                    .rpc_interceptor_option(rpc_interceptor.clone())
                    .resource_group_option(resource_group_name)
                    .resource_control_option(resource_control.clone())
                    .ru_details_option(ru_details.clone())
                    .max_execution_duration(LOCK_RESOLVER_MAX_WRITE_EXECUTION_DURATION)
                    .single_region_with_store(store.clone())
                    .await
                {
                    Ok(plan_builder) => plan_builder,
                    Err(Error::LeaderNotFound { region }) => {
                        pd_client.invalidate_region_cache(region.clone()).await;
                        retry = Some((
                            Some(crate::retry::BO_REGION_SCHEDULING),
                            Error::LeaderNotFound { region },
                        ));
                        break;
                    }
                    Err(err) => return Err(err),
                };
            match plan_builder.extract_error().plan().execute().await {
                Ok(_) => {}
                Err(Error::ExtractedErrors(mut errors)) => match errors.pop() {
                    Some(Error::RegionError(error)) => {
                        let action =
                            handle_region_error(pd_client.clone(), *error.clone(), store).await?;
                        use crate::request::plan::RegionErrorRetry;
                        let config = match action {
                            RegionErrorRetry::Backoff(config)
                            | RegionErrorRetry::BackoffPreservingRegionError(config) => {
                                Some(config)
                            }
                            RegionErrorRetry::Immediate => None,
                            RegionErrorRetry::TerminalAfterBackoff(config) => {
                                let terminal = Error::RegionError(error.clone());
                                backoff_resolve_lock(
                                    &retry_owner,
                                    &mut backoff,
                                    config,
                                    Error::RegionError(error),
                                )
                                .await?;
                                return Err(terminal);
                            }
                        };
                        retry = Some((config, Error::RegionError(error)));
                        break;
                    }
                    Some(Error::KeyError(error)) => return Err(Error::KeyError(error)),
                    Some(error) => return Err(error),
                    None => unreachable!(),
                },
                Err(error) if is_grpc_error(&error) => {
                    pd_client
                        .invalidate_region_cache(store.region_with_leader.ver_id())
                        .await;
                    invalidate_connection_for_error(
                        pd_client.as_ref(),
                        &error,
                        store.region_with_leader.get_store_id().ok(),
                    )
                    .await;
                    retry = Some((Some(crate::retry::BO_TIKV_RPC), error));
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        let Some((config, error)) = retry else {
            return Ok(());
        };
        if let Some(config) = config {
            backoff_resolve_lock(&retry_owner, &mut backoff, config, error).await?;
        } else if retry_owner.is_none() && backoff.next_delay_duration().is_none() {
            return Err(error);
        } else {
            tokio::task::yield_now().await;
        }
    }
}

async fn check_secondary_locks_with_retry(
    keys: Vec<Vec<u8>>,
    txn_id: u64,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    keyspace_name: Option<String>,
    context: ResolveLocksContext,
) -> Result<SecondaryLocksStatus> {
    let request = new_check_secondary_locks_request(keys, txn_id);
    let builder = crate::request::PlanBuilder::new(pd_client, keyspace, request)
        .keyspace_name_option(keyspace_name.as_deref())
        .request_source(context.request_source.clone())
        .rpc_interceptor_option(context.rpc_interceptor)
        .resource_group_option(context.resource_group_name.as_deref())
        .resource_control_option(context.resource_control)
        .ru_details_option(context.ru_details)
        .max_execution_duration(LOCK_RESOLVER_MAX_WRITE_EXECUTION_DURATION)
        .preserve_shard()
        .count_lock_resolver_action("query_check_secondary_locks");
    if let Some(owner) = context.retry_owner {
        builder
            .retry_multi_region_with_source_retry_owner(DEFAULT_REGION_BACKOFF, owner)
            .extract_error()
            .merge(CollectWithShard)
            .plan()
            .execute()
            .await
    } else {
        builder
            .retry_multi_region(DEFAULT_REGION_BACKOFF)
            .extract_error()
            .merge(CollectWithShard)
            .plan()
            .execute()
            .await
    }
}

async fn backoff_resolve_lock(
    owner: &Option<Arc<Mutex<crate::retry::RetryBackoffer>>>,
    legacy: &mut Backoff,
    config: crate::retry::RetryConfig,
    error: Error,
) -> Result<()> {
    if let Some(owner) = owner {
        owner
            .lock()
            .await
            .backoff(config, error.to_string())
            .await?;
    } else {
        let delay = legacy.next_delay_duration().ok_or(error)?;
        sleep(delay).await;
    }
    Ok(())
}

#[cfg(test)]
async fn resolve_lock_with_retry(
    #[allow(clippy::ptr_arg)] key: &Vec<u8>,
    start_version: u64,
    commit_version: u64,
    is_txn_file: bool,
    txn_size: u64,
    force_lite: bool,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    rpc_interceptor: Option<RpcInterceptorChain>,
    resource_group_name: Option<&str>,
    resource_control: Option<ResourceGroupControllerHandle>,
    ru_details: Option<Arc<crate::RuDetails>>,
    backoff: Backoff,
) -> Result<RegionVerId> {
    let lock = Lock {
        key: key.clone(),
        primary: Vec::new(),
        txn_id: start_version,
        ttl: 0,
        txn_size,
        lock_type: 0,
        use_async_commit: false,
        lock_for_update_ts: 0,
        min_commit_ts: 0,
        is_txn_file,
    };
    resolve_lock_with_retry_inner(
        &lock,
        commit_version,
        force_lite,
        pd_client,
        keyspace,
        keyspace_name,
        "",
        rpc_interceptor,
        resource_group_name,
        resource_control,
        ru_details,
        backoff,
        None,
        false,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
/// client-go `LockResolver.resolveLock` for one lock (`l *Lock`), whose
/// text its key-error line reports in full.
async fn resolve_lock_with_retry_inner(
    lock: &Lock,
    commit_version: u64,
    force_lite: bool,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    request_source: &str,
    rpc_interceptor: Option<RpcInterceptorChain>,
    resource_group_name: Option<&str>,
    resource_control: Option<ResourceGroupControllerHandle>,
    ru_details: Option<Arc<crate::RuDetails>>,
    mut backoff: Backoff,
    retry_owner: Option<Arc<Mutex<crate::retry::RetryBackoffer>>>,
    server_side_async: bool,
) -> Result<RegionVerId> {
    let key = &lock.key;
    let (start_version, is_txn_file, txn_size) = (lock.txn_id, lock.is_txn_file, lock.txn_size);
    loop {
        let store = pd_client.clone().store_for_key(key.into()).await?;
        let ver_id = store.region_with_leader.ver_id();
        let mut request =
            requests::new_resolve_lock_request(start_version, commit_version, is_txn_file);
        let resolve_lite =
            force_lite || txn_size < get_global_config().tikv_client.resolve_lock_lite_threshold;
        stats::increment_lock_resolver_action("query_resolve_locks");
        if resolve_lite {
            stats::increment_lock_resolver_action("query_resolve_lock_lite");
            request.keys = vec![key.clone()];
        } else if server_side_async && NEXT_GEN {
            request.is_async = true;
        }
        let plan_builder =
            match crate::request::PlanBuilder::new(pd_client.clone(), keyspace, request)
                .keyspace_name_option(keyspace_name)
                .request_source(request_source)
                .rpc_interceptor_option(rpc_interceptor.clone())
                .resource_group_option(resource_group_name)
                .resource_control_option(resource_control.clone())
                .ru_details_option(ru_details.clone())
                .max_execution_duration(LOCK_RESOLVER_MAX_WRITE_EXECUTION_DURATION)
                .single_region_with_store(store.clone())
                .await
            {
                Ok(plan_builder) => plan_builder,
                Err(Error::LeaderNotFound { region }) => {
                    pd_client.invalidate_region_cache(region.clone()).await;
                    backoff_resolve_lock(
                        &retry_owner,
                        &mut backoff,
                        crate::retry::BO_REGION_SCHEDULING,
                        Error::LeaderNotFound { region },
                    )
                    .await?;
                    continue;
                }
                Err(err) => return Err(err),
            };
        let plan = plan_builder.extract_error().plan();
        match plan.execute().await {
            Ok(_) => {
                return Ok(ver_id);
            }
            // Retry on region error
            Err(Error::ExtractedErrors(mut errors)) => {
                // ResolveLockResponse can have at most 1 error
                match errors.pop() {
                    Some(Error::RegionError(e)) => {
                        let action =
                            handle_region_error(pd_client.clone(), *e.clone(), store.clone())
                                .await?;
                        use crate::request::plan::RegionErrorRetry;
                        match action {
                            RegionErrorRetry::Immediate => {
                                if retry_owner.is_none() && backoff.next_delay_duration().is_none()
                                {
                                    return Err(Error::RegionError(e));
                                }
                            }
                            RegionErrorRetry::Backoff(config)
                            | RegionErrorRetry::BackoffPreservingRegionError(config) => {
                                backoff_resolve_lock(
                                    &retry_owner,
                                    &mut backoff,
                                    config,
                                    Error::RegionError(e),
                                )
                                .await?;
                            }
                            RegionErrorRetry::TerminalAfterBackoff(config) => {
                                let terminal = Error::RegionError(e.clone());
                                backoff_resolve_lock(
                                    &retry_owner,
                                    &mut backoff,
                                    config,
                                    Error::RegionError(e),
                                )
                                .await?;
                                return Err(terminal);
                            }
                        }
                        continue;
                    }
                    Some(Error::KeyError(key_err)) => {
                        // Keyspace is not truncated here because we need full key info for logging.
                        log::error!(
                            error:% = format!(
                                "unexpected resolve err: {}, lock: {}",
                                crate::error::protobuf_text(key_err.as_ref()),
                                lock,
                            ),
                            debugInfo:% = crate::error::extract_debug_info_string(&key_err);
                            "resolveLock error"
                        );
                        return Err(Error::KeyError(key_err));
                    }
                    Some(e) => return Err(e),
                    None => unreachable!(),
                }
            }
            Err(e) if is_grpc_error(&e) => {
                pd_client.invalidate_region_cache(ver_id.clone()).await;
                invalidate_connection_for_error(
                    pd_client.as_ref(),
                    &e,
                    store.region_with_leader.get_store_id().ok(),
                )
                .await;
                backoff_resolve_lock(&retry_owner, &mut backoff, crate::retry::BO_TIKV_RPC, e)
                    .await?;
                continue;
            }
            Err(e) => return Err(e),
        }
    }
}

#[derive(Clone)]
pub struct ResolveLocksContext {
    // Record the status of each transaction.
    resolved: Arc<Mutex<ResolvedStatusCache>>,
    resolving: Arc<StdMutex<ResolvingLocks>>,
    pub(crate) clean_regions: Arc<RwLock<HashMap<u64, HashSet<RegionVerId>>>>,
    pub(crate) rpc_interceptor: Option<RpcInterceptorChain>,
    pub(crate) resource_group_name: Option<String>,
    pub(crate) request_source: String,
    pub(crate) resource_control: Option<ResourceGroupControllerHandle>,
    pub(crate) ru_details: Option<Arc<crate::RuDetails>>,
    pub(crate) trace_context: crate::trace::TraceContext,
    pub(crate) pessimistic_region_resolve: bool,
    pub(crate) force_lite: bool,
    // Per-operation state; the store-owned context is cloned before attaching it.
    pub(crate) retry_owner: Option<Arc<Mutex<crate::retry::RetryBackoffer>>>,
    async_resolve_pool: AsyncResolveTaskPool,
    /// client-go `lr.store.GetOracle()`: the store's oracle.
    pub(crate) store_oracle: crate::oracle::StoreOracle,
}

impl Default for ResolveLocksContext {
    fn default() -> Self {
        Self {
            resolved: Arc::new(Mutex::new(ResolvedStatusCache::default())),
            resolving: Arc::new(StdMutex::new(ResolvingLocks::default())),
            clean_regions: Arc::new(RwLock::new(HashMap::new())),
            rpc_interceptor: None,
            resource_group_name: None,
            resource_control: None,
            ru_details: None,
            request_source: String::new(),
            trace_context: crate::trace::current_trace_context(),
            pessimistic_region_resolve: false,
            force_lite: false,
            retry_owner: None,
            async_resolve_pool: AsyncResolveTaskPool::new(ASYNC_READ_RESOLVE_LOCKS.clone()),
            store_oracle: crate::oracle::StoreOracle::default(),
        }
    }
}

/// Per-snapshot transaction IDs carried in TiKV read contexts.
///
/// client-go owns two `util.TSSet`s on every `KVSnapshot`, rather than on the
/// shared lock resolver: the outcome is valid only for that read timestamp.
#[derive(Default, Clone)]
pub(crate) struct ReadLockContext {
    state: Arc<StdRwLock<ReadLockState>>,
}

#[derive(Default)]
struct ReadLockState {
    resolved: HashSet<u64>,
    committed: HashSet<u64>,
}

impl ReadLockContext {
    pub(crate) fn add_resolved(&self, txn_id: u64) {
        self.state.write().unwrap().resolved.insert(txn_id);
    }

    /// Reset only the timestamp-scoped ignore-lock hints.
    ///
    /// client-go's `KVSnapshot.SetSnapshotTS` leaves committed read-through
    /// hints intact.
    pub(crate) fn clear_resolved(&self) {
        self.state.write().unwrap().resolved.clear();
    }

    pub(crate) fn add_committed(&self, txn_id: u64) {
        self.state.write().unwrap().committed.insert(txn_id);
    }

    pub(crate) fn snapshot(&self) -> (Vec<u64>, Vec<u64>) {
        let state = self.state.read().unwrap();
        (
            state.resolved.iter().copied().collect(),
            state.committed.iter().copied().collect(),
        )
    }

    pub(crate) fn snapshot_for_request(&self) -> (Vec<u64>, Vec<u64>, ReadLockHintsInRequest) {
        let state = self.state.read().unwrap();
        (
            state.resolved.iter().copied().collect(),
            state.committed.iter().copied().collect(),
            ReadLockHintsInRequest {
                resolved: state.resolved.clone(),
                committed: state.committed.clone(),
            },
        )
    }
}

pub(crate) use crate::txnkv::txnlock::LockHintsInRequest as ReadLockHintsInRequest;

#[derive(Clone, Copy, Debug)]
pub struct ResolveLocksOptions {
    pub async_commit_only: bool,
    pub batch_size: u32,
}

impl Default for ResolveLocksOptions {
    fn default() -> Self {
        Self {
            async_commit_only: false,
            batch_size: 1024,
        }
    }
}

impl ResolveLocksContext {
    // The client closes this shared owner before retiring its transport.
    pub(crate) fn background_cancellation(&self) -> Cancellation {
        self.async_resolve_pool.inner.cancellation.child()
    }

    fn for_async_cleanup(&self, preserve_request_source: bool) -> Self {
        Self {
            request_source: if preserve_request_source {
                self.request_source.clone()
            } else {
                String::new()
            },
            retry_owner: Some(Arc::new(Mutex::new(crate::retry::RetryBackoffer::new(
                self.async_resolve_pool.inner.cancellation.clone(),
                40_000,
            )))),
            rpc_interceptor: None,
            resource_group_name: None,
            resource_control: None,
            ru_details: None,
            ..self.clone()
        }
    }

    /// Configures cleanup concurrency before sharing this context with transactions.
    /// Zero uses inline cleanup without closing the client-owned lifetime.
    pub fn set_async_resolve_pool_size(&mut self, size: usize) {
        self.async_resolve_pool = AsyncResolveTaskPool::new(Arc::new(Semaphore::new(size)));
    }

    /// Cancel and join every detached cleanup owned by this resolver.
    ///
    /// The transaction client calls this before closing its shared transport,
    /// which is the Rust ownership counterpart of `KVStore.Close` calling
    /// `LockResolver.Close` in client-go.
    pub async fn close(&self) {
        self.async_resolve_pool.close().await;
    }

    pub async fn get_resolved(&self, txn_id: u64) -> Option<Arc<TransactionStatus>> {
        self.resolved.lock().await.statuses.get(&txn_id).cloned()
    }

    async fn get_resolved_async_commit_primary(&self, txn_id: u64) -> Option<kvrpcpb::LockInfo> {
        self.get_resolved(txn_id)
            .await
            .and_then(|status| status.primary_lock.clone())
            .filter(|primary| primary.use_async_commit)
    }

    /// Record a source transaction beginning a lock-resolution attempt and
    /// return its stable slot token.
    pub async fn record_resolving_locks(
        &self,
        locks: &[kvrpcpb::LockInfo],
        caller_start_ts: u64,
    ) -> usize {
        self.record_resolving_locks_sync(locks, caller_start_ts)
    }

    pub(crate) fn record_resolving_locks_sync(
        &self,
        locks: &[kvrpcpb::LockInfo],
        caller_start_ts: u64,
    ) -> usize {
        let mut resolving = self.resolving.lock().unwrap();
        let slots = resolving.locks.entry(caller_start_ts).or_default();
        let token = slots.len();
        slots.push(Some(locks.to_vec()));
        *resolving.concurrency.entry(caller_start_ts).or_default() += 1;
        token
    }

    /// Replace the currently reported locks for a previously recorded slot.
    pub async fn update_resolving_locks(
        &self,
        locks: &[kvrpcpb::LockInfo],
        caller_start_ts: u64,
        token: usize,
    ) {
        self.update_resolving_locks_sync(locks, caller_start_ts, token);
    }

    pub(crate) fn update_resolving_locks_sync(
        &self,
        locks: &[kvrpcpb::LockInfo],
        caller_start_ts: u64,
        token: usize,
    ) {
        let mut resolving = self.resolving.lock().unwrap();
        let slot = resolving
            .locks
            .get_mut(&caller_start_ts)
            .and_then(|slots| slots.get_mut(token))
            .expect("updating an active resolving-lock token");
        *slot = Some(locks.to_vec());
    }

    /// Mark a recorded lock-resolution attempt complete and drop its caller
    /// entry only after the source-equivalent last active slot finishes.
    pub async fn resolving_locks_done(&self, caller_start_ts: u64, token: usize) {
        self.resolving_locks_done_sync(caller_start_ts, token);
    }

    pub(crate) fn resolving_locks_done_sync(&self, caller_start_ts: u64, token: usize) {
        let mut resolving = self.resolving.lock().unwrap();
        let slot = resolving
            .locks
            .get_mut(&caller_start_ts)
            .and_then(|slots| slots.get_mut(token))
            .expect("completing an active resolving-lock token");
        *slot = None;
        let concurrent = resolving
            .concurrency
            .get_mut(&caller_start_ts)
            .expect("resolving-lock concurrency for active token");
        *concurrent = concurrent
            .checked_sub(1)
            .expect("resolving-lock counter underflow");
        if *concurrent == 0 {
            resolving.concurrency.remove(&caller_start_ts);
            resolving.locks.remove(&caller_start_ts);
        }
    }

    /// Snapshot every currently active resolving lock in source insertion
    /// order, omitting completed slots.
    pub async fn resolving_locks(&self) -> Vec<ResolvingLock> {
        let resolving = self.resolving.lock().unwrap();
        resolving
            .locks
            .iter()
            .flat_map(|(&txn_id, slots)| {
                slots.iter().flatten().flat_map(move |locks| {
                    locks.iter().map(move |lock| ResolvingLock {
                        txn_id,
                        lock_txn_id: lock.lock_version,
                        key: lock.key.clone(),
                        primary: lock.primary_lock.clone(),
                    })
                })
            })
            .collect()
    }

    pub async fn save_resolved(&mut self, txn_id: u64, txn_status: Arc<TransactionStatus>) {
        self.save_resolved_with_async_commit_primary(txn_id, txn_status, None)
            .await;
    }

    async fn save_resolved_with_async_commit_primary(
        &self,
        txn_id: u64,
        txn_status: Arc<TransactionStatus>,
        async_commit_primary: Option<kvrpcpb::LockInfo>,
    ) {
        assert!(
            txn_status.is_cacheable(),
            "only determined transaction statuses may enter the resolved cache"
        );
        let txn_status = if let Some(primary) = async_commit_primary {
            let mut status = (*txn_status).clone();
            status.primary_lock = Some(primary);
            Arc::new(status)
        } else {
            txn_status
        };
        let mut cache = self.resolved.lock().await;
        if let Some(existing) = cache.statuses.get(&txn_id) {
            assert!(
                same_determined_status(existing, &txn_status),
                "conflicting determined status for transaction {txn_id}"
            );
            return;
        }
        cache.statuses.insert(txn_id, txn_status);
        cache.insertion_order.push_back(txn_id);
        if cache.statuses.len() > RESOLVED_CACHE_SIZE {
            let oldest = cache
                .insertion_order
                .pop_front()
                .expect("nonempty status cache has an insertion order");
            cache.statuses.remove(&oldest);
        }
    }

    pub async fn is_region_cleaned(&self, txn_id: u64, region: &RegionVerId) -> bool {
        self.clean_regions
            .read()
            .await
            .get(&txn_id)
            .map(|regions| regions.contains(region))
            .unwrap_or(false)
    }

    pub async fn save_cleaned_region(&mut self, txn_id: u64, region: RegionVerId) {
        self.clean_regions
            .write()
            .await
            .entry(txn_id)
            .or_insert_with(HashSet::new)
            .insert(region);
    }
}

/// Owns a resolving-lock observer slot for the lifetime of a retry operation.
///
/// Unlike a normal async cleanup call, observer completion must also happen
/// when the owning future is dropped. The registry uses a short synchronous
/// critical section specifically so this guard can uphold client-go's deferred
/// `ResolveLocksDone` lifetime without relying on a Tokio runtime in `Drop`.
pub struct ResolvingLocksGuard {
    context: ResolveLocksContext,
    caller_start_ts: u64,
    token: usize,
}

impl ResolvingLocksGuard {
    pub fn new(
        context: ResolveLocksContext,
        locks: &[kvrpcpb::LockInfo],
        caller_start_ts: u64,
    ) -> Self {
        let token = context.record_resolving_locks_sync(locks, caller_start_ts);
        Self {
            context,
            caller_start_ts,
            token,
        }
    }

    pub fn update(&self, locks: &[kvrpcpb::LockInfo]) {
        self.context
            .update_resolving_locks_sync(locks, self.caller_start_ts, self.token);
    }
}

impl Drop for ResolvingLocksGuard {
    fn drop(&mut self) {
        self.context
            .resolving_locks_done_sync(self.caller_start_ts, self.token);
    }
}

fn same_determined_status(left: &TransactionStatus, right: &TransactionStatus) -> bool {
    match (&left.kind, &right.kind) {
        (TransactionStatusKind::RolledBack, TransactionStatusKind::RolledBack) => true,
        (TransactionStatusKind::Committed(left), TransactionStatusKind::Committed(right)) => {
            left.version() == right.version()
        }
        _ => false,
    }
}

#[derive(Clone, Copy)]
enum LockResultHint {
    Ignore,
    Access,
}

fn commit_lock_hint(commit_ts: u64, caller_start_ts: u64) -> LockResultHint {
    if commit_ts != 0 && commit_ts <= caller_start_ts {
        LockResultHint::Access
    } else {
        LockResultHint::Ignore
    }
}

fn lock_status_hint(
    status: &TransactionStatus,
    caller_start_ts: u64,
    for_read: bool,
) -> Option<LockResultHint> {
    if !for_read && status.ttl() != 0 {
        return None;
    }
    if status.action == kvrpcpb::Action::MinCommitTsPushed || status.is_rolled_back() {
        Some(LockResultHint::Ignore)
    } else if status.is_committed() {
        Some(commit_lock_hint(status.commit_ts(), caller_start_ts))
    } else {
        None
    }
}

pub struct LockResolver {
    ctx: ResolveLocksContext,
    // One operation's last oracle observation, used for the TTL returned after
    // a potentially slow status RPC. It is never shared or cached as txn state.
    last_status_timestamp: Option<Timestamp>,
}

fn txn_not_found_error(error: &Error) -> Option<&kvrpcpb::TxnNotFound> {
    match error {
        Error::TxnNotFound(error) => Some(error),
        Error::ExtractedErrors(errors) | Error::MultipleKeyErrors(errors) => {
            errors.iter().find_map(txn_not_found_error)
        }
        Error::Connection { source, .. }
        | Error::UndeterminedError(source)
        | Error::PessimisticLockError { inner: source, .. } => txn_not_found_error(source),
        _ => None,
    }
}

fn is_txn_not_found_error(error: &Error) -> bool {
    txn_not_found_error(error).is_some()
}

impl LockResolver {
    /// Attach operation metadata without creating another resolver owner.
    pub fn with_request_context(mut self, context: &kvrpcpb::Context) -> Self {
        self.ctx.request_source.clone_from(&context.request_source);
        // client-go's resolver requests carry the ctx's resource group
        // (`ResourceGroupNameFromCtx`), not the triggering request's.
        self.ctx.resource_group_name =
            crate::util::resolver_resource_group_name(&crate::trace::current_trace_context());
        self
    }

    /// Source `ResolveLocksWithOpts` using the caller's cumulative backoffer.
    /// Scheduling remains inside the shared resolver; this boundary converts
    /// logical keys and the source operation/result contract.
    pub async fn resolve_locks_with_opts(
        &self,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
        keyspace_name: Option<&str>,
        retry_owner: Arc<Mutex<crate::retry::RetryBackoffer>>,
        opts: crate::txnkv::txnlock::ResolveLocksOptions,
    ) -> Result<crate::txnkv::txnlock::ResolveLockResult> {
        if opts.locks.is_empty() {
            return Ok(crate::txnkv::txnlock::ResolveLockResult::default());
        }
        if opts.for_read {
            if let Some((lock, kind)) = opts.locks.iter().find_map(|lock| {
                opts.lock_hints_in_request
                    .reported_lock_type(lock.lock_version)
                    .map(|kind| (lock, kind))
            }) {
                retry_owner
                    .lock()
                    .await
                    .backoff(
                        crate::retry::BO_TXN_LOCK_FAST,
                        format!(
                            "lock {} was reported despite being included in the request's {} locks",
                            lock.lock_version, kind
                        ),
                    )
                    .await?;
            }
        }
        let started = opts
            .detail
            .as_ref()
            .filter(|_| !opts.locks.is_empty())
            .map(|_| std::time::Instant::now());
        let mut context = self.ctx.clone();
        context.force_lite = opts.lite;
        context.pessimistic_region_resolve = opts.pessimistic_region_resolve;
        context.retry_owner = Some(retry_owner.clone());
        let read_context = ReadLockContext::default();
        let cancellation = retry_owner.lock().await.cancellation().clone();
        if cancellation.is_cancelled() {
            return Err(Error::ContextCanceled);
        }
        let result = tokio::select! {
            biased;
            result = resolve_locks_with_context_inner(
                opts.locks.encode_keyspace(keyspace, KeyMode::Txn),
                Timestamp::from_version(opts.caller_start_ts), pd_client, keyspace, keyspace_name,
                context, opts.for_read.then_some(&read_context),
            ) => result,
            _ = cancellation.cancelled() => Err(Error::ContextCanceled),
        };
        if let (Some(detail), Some(started)) = (opts.detail, started) {
            let mut detail = detail.lock().unwrap();
            detail.resolve_lock_time_ns = detail
                .resolve_lock_time_ns
                .wrapping_add(started.elapsed().as_nanos() as i64);
        }
        let result = result?;
        Ok(crate::txnkv::txnlock::ResolveLockResult {
            ttl: result.ms_before_expired,
            ignore_locks: result.ignore_locks,
            access_locks: result.access_locks,
        })
    }

    pub fn new(ctx: ResolveLocksContext) -> Self {
        Self {
            ctx,
            last_status_timestamp: None,
        }
    }

    /// Whether an error reports that the primary transaction record was not
    /// found, including through the aggregate wrappers used by request plans.
    /// This is the Rust counterpart of client-go's `IsErrorNotFound` probe.
    pub fn is_error_not_found(&self, error: &Error) -> bool {
        is_txn_not_found_error(error)
    }

    /// Cancel and join this resolver's detached cleanup tasks.
    pub async fn close(&self) {
        self.ctx.close().await;
    }

    /// Source `RecordResolvingLocks` compatibility entry point.
    pub async fn record_resolving_locks(
        &self,
        locks: &[kvrpcpb::LockInfo],
        caller_start_ts: u64,
    ) -> usize {
        self.ctx
            .record_resolving_locks(locks, caller_start_ts)
            .await
    }

    /// Source `UpdateResolvingLocks` compatibility entry point.
    pub async fn update_resolving_locks(
        &self,
        locks: &[kvrpcpb::LockInfo],
        caller_start_ts: u64,
        token: usize,
    ) {
        self.ctx
            .update_resolving_locks(locks, caller_start_ts, token)
            .await;
    }

    /// Source `ResolveLocksDone` compatibility entry point.
    pub async fn resolving_locks_done(&self, caller_start_ts: u64, token: usize) {
        self.ctx.resolving_locks_done(caller_start_ts, token).await;
    }

    /// Source `Resolving` compatibility entry point.
    pub async fn resolving_locks(&self) -> Vec<ResolvingLock> {
        self.ctx.resolving_locks().await
    }

    /// Source `resolvePessimisticLock` uses PessimisticRollback after the
    /// primary status check. It is intentionally not ResolveLock: the latter
    /// could roll back a different lock type with the same start timestamp.
    async fn resolve_pessimistic_lock(
        &mut self,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
        keyspace_name: Option<&str>,
        lock: &kvrpcpb::LockInfo,
        region_resolve: bool,
        cleaned_regions: &mut HashSet<RegionVerId>,
    ) -> Result<()> {
        stats::increment_lock_resolver_action("query_resolve_locks");
        if lock.key == lock.primary_lock {
            return Ok(());
        }
        let cleaned_region = if region_resolve {
            let current_region = pd_client
                .clone()
                .region_for_key(&lock.key.clone().into())
                .await?
                .ver_id();
            if cleaned_regions.contains(&current_region) {
                return Ok(());
            }
            Some(current_region)
        } else {
            None
        };
        let for_update_ts = if lock.lock_for_update_ts == 0 {
            u64::MAX
        } else {
            lock.lock_for_update_ts
        };
        let request = requests::new_pessimistic_rollback_request(
            vec![lock.key.clone()],
            lock.lock_version,
            for_update_ts,
        );
        let builder = crate::request::PlanBuilder::new(pd_client, keyspace, request)
            .keyspace_name_option(keyspace_name)
            .request_source(self.ctx.request_source.clone())
            .rpc_interceptor_option(self.ctx.rpc_interceptor.clone())
            .resource_group_option(self.ctx.resource_group_name.as_deref())
            .resource_control_option(self.ctx.resource_control.clone())
            .ru_details_option(self.ctx.ru_details.clone())
            .max_execution_duration(LOCK_RESOLVER_MAX_WRITE_EXECUTION_DURATION)
            .prepare_request(move |request| {
                if region_resolve {
                    request.keys.clear();
                }
                Ok(())
            });
        if let Some(owner) = &self.ctx.retry_owner {
            builder
                .retry_multi_region_with_source_retry_owner(DEFAULT_REGION_BACKOFF, owner.clone())
                .extract_error()
                .plan()
                .execute()
                .await?;
        } else {
            builder
                .retry_multi_region(DEFAULT_REGION_BACKOFF)
                .extract_error()
                .plan()
                .execute()
                .await?;
        }
        if let Some(cleaned_region) = cleaned_region {
            cleaned_regions.insert(cleaned_region);
        }
        Ok(())
    }

    /// _Cleanup_ the given locks. Returns whether all the given locks are resolved.
    ///
    /// Note: Will rollback RUNNING transactions. ONLY use in GC.
    pub async fn cleanup_locks(
        &mut self,
        store: RegionStore,
        locks: Vec<kvrpcpb::LockInfo>,
        pd_client: Arc<impl PdClient>, // TODO: make pd_client a member of LockResolver
        keyspace: Keyspace,
        keyspace_name: Option<&str>,
    ) -> Result<()> {
        // Defense in depth: CleanupLocks::execute refuses these before its filters,
        // but this entry point is public within the crate.
        reject_shared_locks(&locks)?;
        if locks.is_empty() {
            return Ok(());
        }

        fail_point!("before-cleanup-locks", |_| { Ok(()) });

        let region = store.region_with_leader.ver_id();

        let mut txn_infos = HashMap::new();
        for l in locks {
            let txn_id = l.lock_version;
            if txn_infos.contains_key(&txn_id) || self.ctx.is_region_cleaned(txn_id, &region).await
            {
                continue;
            }
            stats::increment_lock_resolver_action("expired");

            // Use currentTS = math.MaxUint64 means rollback the txn, no matter the lock is expired or not!
            let mut status = self
                .check_txn_status(
                    pd_client.clone(),
                    keyspace,
                    keyspace_name,
                    txn_id,
                    l.primary_lock.clone(),
                    0,
                    u64::MAX,
                    true,
                    false,
                    is_pessimistic_lock(&l),
                    l.is_txn_file,
                )
                .await?;

            // client-go's BatchResolveLocks handles pessimistic locks after
            // their status check with PessimisticRollback. They must not be
            // included in the ordinary batch ResolveLock transaction list.
            if is_pessimistic_lock(&l) {
                self.resolve_pessimistic_lock(
                    pd_client.clone(),
                    keyspace,
                    keyspace_name,
                    &l,
                    false,
                    &mut HashSet::new(),
                )
                .await?;
                continue;
            }

            // If the transaction uses async commit, check_txn_status will reject rolling back the primary lock.
            // Then we need to check the secondary locks to determine the final status of the transaction.
            let async_primary = match &status.kind {
                TransactionStatusKind::Locked(_, lock_info) if lock_info.use_async_commit => {
                    Some((lock_info.secondaries.clone(), lock_info.min_commit_ts))
                }
                _ => None,
            };
            let async_primary = match async_primary {
                Some(primary) => Some(primary),
                None => self
                    .ctx
                    .get_resolved_async_commit_primary(txn_id)
                    .await
                    .filter(|primary| primary.use_async_commit)
                    .map(|primary| (primary.secondaries, primary.min_commit_ts)),
            };
            if let Some((secondary_keys, primary_min_commit_ts)) = async_primary {
                let mut secondary_status = self
                    .check_all_secondaries(
                        pd_client.clone(),
                        keyspace,
                        keyspace_name,
                        secondary_keys,
                        txn_id,
                    )
                    .await?;
                let commit_ts =
                    secondary_status.determine_commit_ts(txn_id, primary_min_commit_ts)?;

                if commit_ts.is_none() {
                    let resolving_pessimistic_lock = is_pessimistic_lock(&l);
                    status = self
                        .check_txn_status(
                            pd_client.clone(),
                            keyspace,
                            keyspace_name,
                            txn_id,
                            l.primary_lock,
                            0,
                            u64::MAX,
                            true,
                            true,
                            resolving_pessimistic_lock,
                            l.is_txn_file,
                        )
                        .await?;
                } else {
                    txn_infos.insert(txn_id, (commit_ts.unwrap(), l.is_txn_file));
                    continue;
                }
            }

            match &status.kind {
                TransactionStatusKind::Locked(_, lock_info) => {
                    log::error!(
                        "BatchResolveLocks fail to clean locks, this result is not expected!"
                    );
                    return Err(Error::ResolveLockError(vec![lock_info.clone()]));
                }
                TransactionStatusKind::Committed(ts) => {
                    txn_infos.insert(txn_id, (ts.version(), l.is_txn_file))
                }
                TransactionStatusKind::RolledBack => txn_infos.insert(txn_id, (0, l.is_txn_file)),
            };
        }

        // Source `BatchResolveLocks` returns immediately when every lock was
        // already handled by its per-region deduplication cache. Do not emit
        // an empty BatchResolveLock RPC.
        if txn_infos.is_empty() {
            return Ok(());
        }

        let mut txn_ids = Vec::with_capacity(txn_infos.len());
        let mut txn_info_vec = Vec::with_capacity(txn_infos.len());
        for (txn_id, (commit_ts, is_txn_file)) in txn_infos.into_iter() {
            txn_ids.push(txn_id);
            let mut txn_info = TxnInfo::default();
            txn_info.txn = txn_id;
            txn_info.status = commit_ts;
            txn_info.is_txn_file = is_txn_file;
            txn_info_vec.push(txn_info);
        }
        let cleaned_region = self
            .batch_resolve_locks(
                pd_client.clone(),
                keyspace,
                keyspace_name,
                store.clone(),
                txn_info_vec,
            )
            .await?;
        for txn_id in txn_ids {
            self.ctx
                .save_cleaned_region(txn_id, cleaned_region.clone())
                .await;
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn check_txn_status(
        &mut self,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
        keyspace_name: Option<&str>,
        txn_id: u64,
        primary: Vec<u8>,
        caller_start_ts: u64,
        current_ts: u64,
        rollback_if_not_exist: bool,
        force_sync_commit: bool,
        resolving_pessimistic_lock: bool,
        is_txn_file: bool,
    ) -> Result<Arc<TransactionStatus>> {
        if let Some(txn_status) = self.ctx.get_resolved(txn_id).await {
            return Ok(txn_status);
        }

        let response_primary = primary.clone();

        // CheckTxnStatus may meet the following cases:
        // 1. LOCK
        // 1.1 Lock expired -- orphan lock, fail to update TTL, crash recovery etc.
        // 1.2 Lock TTL -- active transaction holding the lock.
        // 2. NO LOCK
        // 2.1 Txn Committed
        // 2.2 Txn Rollbacked -- rollback itself, rollback by others, GC tomb etc.
        // 2.3 No lock -- pessimistic lock rollback, concurrence prewrite.
        let req = new_check_txn_status_request(
            primary,
            txn_id,
            caller_start_ts,
            current_ts,
            rollback_if_not_exist,
            force_sync_commit,
            resolving_pessimistic_lock,
            is_txn_file,
        );
        let builder = crate::request::PlanBuilder::new(pd_client.clone(), keyspace, req)
            .keyspace_name_option(keyspace_name)
            .request_source(self.ctx.request_source.clone())
            .rpc_interceptor_option(self.ctx.rpc_interceptor.clone())
            .resource_group_option(self.ctx.resource_group_name.as_deref())
            .resource_control_option(self.ctx.resource_control.clone())
            .ru_details_option(self.ctx.ru_details.clone())
            .max_execution_duration(LOCK_RESOLVER_MAX_WRITE_EXECUTION_DURATION)
            .count_lock_resolver_action("query_txn_status");
        let result = if let Some(owner) = &self.ctx.retry_owner {
            builder
                .retry_multi_region_with_source_retry_owner(
                    DEFAULT_REGION_BACKOFF,
                    Arc::clone(owner),
                )
                .merge(CollectSingle)
                .extract_error()
                .post_process_default()
                .plan()
                .execute()
                .await
        } else {
            builder
                .retry_multi_region(DEFAULT_REGION_BACKOFF)
                .merge(CollectSingle)
                .extract_error()
                .post_process_default()
                .plan()
                .execute()
                .await
        };
        let mut status: TransactionStatus = match result {
            Ok(status) => status,
            Err(Error::ExtractedErrors(mut errors)) => match errors.pop() {
                Some(Error::KeyError(key_err)) => {
                    if let Some(txn_not_found) = key_err.txn_not_found {
                        return Err(Error::TxnNotFound(txn_not_found));
                    }
                    // TODO: handle primary mismatch error.
                    return Err(Error::KeyError(key_err));
                }
                Some(err) => return Err(err),
                None => unreachable!(),
            },
            Err(err) => return Err(err),
        };

        if let TransactionStatusKind::Locked(ttl, lock_info) = &mut status.kind {
            // A valid CheckTxnStatus response may omit LockInfo and carry only
            // LockTtl. Rust's resolver keeps a concrete LockInfo in its typed
            // status, so recover the fields already known from the request.
            if lock_info.lock_version == 0
                && lock_info.key.is_empty()
                && lock_info.primary_lock.is_empty()
            {
                lock_info.key = response_primary.clone();
                lock_info.primary_lock = response_primary;
                lock_info.lock_version = txn_id;
                lock_info.lock_ttl = *ttl;
                if resolving_pessimistic_lock {
                    lock_info.lock_type = kvrpcpb::Op::PessimisticLock as i32;
                }
            }
        }

        if matches!(status.kind, TransactionStatusKind::Locked(..)) {
            let current = self.ctx.store_oracle.get_timestamp(&pd_client).await?;
            self.last_status_timestamp = Some(current.clone());
            status.check_ttl(current);
        }
        match &status.kind {
            TransactionStatusKind::Committed(_) => {
                stats::increment_lock_resolver_action("query_txn_status_committed");
            }
            TransactionStatusKind::RolledBack => {
                stats::increment_lock_resolver_action("query_txn_status_rolled_back");
            }
            TransactionStatusKind::Locked(_, _) => {}
        }
        let res = Arc::new(status);
        if res.is_cacheable() {
            self.ctx.save_resolved(txn_id, res.clone()).await;
        }
        Ok(res)
    }

    async fn check_all_secondaries(
        &mut self,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
        keyspace_name: Option<&str>,
        keys: Vec<Vec<u8>>,
        txn_id: u64,
    ) -> Result<SecondaryLocksStatus> {
        if keys.is_empty() {
            return Ok(SecondaryLocksStatus::empty());
        }

        // CheckTxnStatus responses have already been decoded to logical API
        // V2 keys. The native Rust region cache and request plans retain
        // physical keys, so cross that boundary exactly once here.
        let keys = keys
            .into_iter()
            .map(|key| {
                let key: Vec<u8> = crate::Key::from(key)
                    .encode_keyspace(keyspace, KeyMode::Txn)
                    .into();
                key
            })
            .collect::<Vec<_>>();

        let mut regions: HashMap<RegionVerId, Vec<Vec<u8>>> = HashMap::new();
        for key in keys {
            let store = pd_client.clone().store_for_key(&key.clone().into()).await?;
            regions
                .entry(store.region_with_leader.ver_id())
                .or_default()
                .push(key);
        }

        // Go forks the caller for each region, selects the last completed
        // child's history, and cancels the other children on every return path.
        let mut cancellations = RetryForkCancellations::default();
        let last_completed = Arc::new(StdMutex::new(None::<crate::retry::RetryBackoffer>));
        let expected = regions.len();
        let (result_tx, mut result_rx) = tokio::sync::mpsc::unbounded_channel();
        for keys in regions.into_values() {
            let pd_client = pd_client.clone();
            let keyspace_name = keyspace_name.map(ToOwned::to_owned);
            let mut context = self.ctx.clone();
            if let Some(owner) = &self.ctx.retry_owner {
                let (child, cancellation) = owner.lock().await.fork();
                cancellations.0.push(cancellation);
                context.retry_owner = Some(Arc::new(Mutex::new(child)));
            }
            let child = context.retry_owner.clone();
            let last_completed = last_completed.clone();
            let result_tx = result_tx.clone();
            let check = async move {
                let result = check_secondary_locks_with_retry(
                    keys,
                    txn_id,
                    pd_client,
                    keyspace,
                    keyspace_name,
                    context,
                )
                .await;
                if let Some(child) = child {
                    let completed = child.lock().await.clone();
                    *last_completed.lock().unwrap() = Some(completed);
                }
                let _ = result_tx.send(result);
            };
            if let Err(check) = self
                .ctx
                .async_resolve_pool
                .try_spawn(check, "check_secondaries")
            {
                stats::increment_lock_resolver_action("async_check_secondaries_fallback");
                check.await;
            }
        }
        drop(result_tx);
        let result = async {
            let mut combined = SecondaryLocksStatus::empty();
            let mut received = 0;
            while let Some(result) = result_rx.recv().await {
                received += 1;
                combined.merge_from(result?)?;
            }
            if received != expected {
                return Err(Error::StringError(
                    "check-secondary resolver task was cancelled".to_owned(),
                ));
            }
            Ok(combined)
        }
        .await;
        if let Some(parent) = &self.ctx.retry_owner {
            let completed = last_completed.lock().unwrap().take();
            if let Some(completed) = completed {
                parent.lock().await.update_using_forked(&completed);
            }
        }
        result
    }

    async fn batch_resolve_locks(
        &mut self,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
        keyspace_name: Option<&str>,
        store: RegionStore,
        txn_infos: Vec<TxnInfo>,
    ) -> Result<RegionVerId> {
        let ver_id = store.region_with_leader.ver_id();
        let request = requests::new_batch_resolve_lock_request(txn_infos.clone());
        stats::increment_lock_resolver_action("batch_resolve");
        let plan = crate::request::PlanBuilder::new(pd_client.clone(), keyspace, request)
            .keyspace_name_option(keyspace_name)
            .request_source(self.ctx.request_source.clone())
            .rpc_interceptor_option(self.ctx.rpc_interceptor.clone())
            .resource_group_option(self.ctx.resource_group_name.as_deref())
            .resource_control_option(self.ctx.resource_control.clone())
            .ru_details_option(self.ctx.ru_details.clone())
            .max_execution_duration(LOCK_RESOLVER_MAX_WRITE_EXECUTION_DURATION)
            .single_region_with_store(store.clone())
            .await?
            .extract_error()
            .plan();
        let _ = plan.execute().await?;
        Ok(ver_id)
    }

    #[allow(clippy::too_many_arguments)]
    async fn get_txn_status_from_lock(
        &mut self,
        mut backoff: Backoff,
        lock: &kvrpcpb::LockInfo,
        caller_start_ts: u64,
        current_ts: u64,
        force_sync_commit: bool,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
        keyspace_name: Option<&str>,
    ) -> Result<Arc<TransactionStatus>> {
        let current_ts = if lock.lock_ttl == 0 {
            // NOTE: lock_ttl = 0 is a special protocol!!!
            // When the pessimistic txn prewrite meets locks of a txn, it should resolve the lock **unconditionally**.
            // In this case, TiKV use lock TTL = 0 to notify client, and client should resolve the lock!
            // Set current_ts to max uint64 to make the lock expired.
            u64::MAX
        } else {
            current_ts
        };

        // Go `LockResolver.getTxnStatusFromLock`.
        if crate::util::eval_failpoint_async("getTxnStatusDelay", crate::util::FailpointValue).await.ok().flatten().is_some() {
            sleep(Duration::from_millis(100)).await;
        }
        let mut rollback_if_not_exist = false;
        loop {
            match self
                .check_txn_status(
                    pd_client.clone(),
                    keyspace,
                    keyspace_name,
                    lock.lock_version,
                    lock.primary_lock.clone(),
                    caller_start_ts,
                    current_ts,
                    rollback_if_not_exist,
                    force_sync_commit,
                    is_pessimistic_lock(lock),
                    lock.is_txn_file,
                )
                .await
            {
                Ok(status) => return Ok(status),
                Err(error) if is_txn_not_found_error(&error) => {
                    let txn_not_found = txn_not_found_error(&error)
                        .expect("TxnNotFound guard checked above")
                        .clone();
                    if crate::util::eval_failpoint_async("txnNotFoundRetTTL", crate::util::FailpointValue).await.ok().flatten().is_some() {
                        return Ok(Arc::new(TransactionStatus {
                            kind: TransactionStatusKind::Locked(lock.lock_ttl, lock.clone()),
                            action: kvrpcpb::Action::NoAction,
                            primary_lock: None,
                            is_expired: false,
                        }));
                    }
                    let current = self.ctx.store_oracle.get_timestamp(&pd_client).await?;
                    self.last_status_timestamp = Some(current.clone());
                    if lock_until_expired_ms(lock.lock_version, lock.lock_ttl, current) <= 0 {
                        log::warn!(
                            CallerStartTs = caller_start_ts,
                            "lock str":% = Lock::from(lock),
                            status = "ttl:0 commit_ts:0 action: NoAction";
                            "lock txn not found, lock has expired"
                        );
                        if is_pessimistic_lock(lock) && crate::util::eval_failpoint_async("txnExpireRetTTL", crate::util::FailpointValue).await.ok().flatten().is_some() {
                            return Err(Error::StringError("error txn not found and lock expired".to_owned()));
                        }
                        rollback_if_not_exist = true;
                        continue;
                    } else if is_pessimistic_lock(lock) {
                        let status = TransactionStatus {
                            kind: TransactionStatusKind::Locked(lock.lock_ttl, lock.clone()),
                            action: kvrpcpb::Action::NoAction,
                            primary_lock: None,
                            is_expired: false,
                        };
                        return Ok(Arc::new(status));
                    }

                    if let Some(owner) = &self.ctx.retry_owner {
                        owner
                            .lock()
                            .await
                            .backoff(
                                crate::retry::BO_TXN_NOT_FOUND,
                                format!("transaction not found: {txn_not_found:?}"),
                            )
                            .await
                            .map_err(Error::from)?;
                        continue;
                    }
                    if let Some(duration) = backoff.next_delay_duration() {
                        sleep(duration).await;
                        continue;
                    }
                    return Err(Error::TxnNotFound(txn_not_found));
                }
                Err(Error::KeyError(key_error))
                    if is_pessimistic_lock(lock) && key_error.primary_mismatch.is_some() =>
                {
                    // client-go's primaryMismatch is valid only while resolving a
                    // pessimistic secondary. Treat it as an already-determined
                    // rollback so the caller executes PessimisticRollback on the
                    // actual lock rather than surfacing a protocol error.
                    return Ok(Arc::new(TransactionStatus {
                        kind: TransactionStatusKind::RolledBack,
                        action: kvrpcpb::Action::NoAction,
                        primary_lock: None,
                        is_expired: false,
                    }));
                }
                Err(Error::MultipleKeyErrors(errors))
                    if is_pessimistic_lock(lock)
                        && matches!(
                            errors.first(),
                            Some(Error::KeyError(key_error)) if key_error.primary_mismatch.is_some()
                        ) =>
                {
                    return Ok(Arc::new(TransactionStatus {
                        kind: TransactionStatusKind::RolledBack,
                        action: kvrpcpb::Action::NoAction,
                        primary_lock: None,
                        is_expired: false,
                    }));
                }
                Err(err) => return Err(err),
            }
        }
    }
}

pub trait HasLocks {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        Vec::new()
    }

    /// Extract only a response-level lock, leaving item-level locks attached
    /// to their results for a source owner such as `txnsnapshot.Scanner`.
    fn take_response_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        self.take_locks()
    }

    /// Split clean item results from a successful response before retrying
    /// only locked items. Response-level errors return `None` because their
    /// item list may be incomplete.
    fn take_clean_result_for_lock_retry(&mut self) -> Option<Self>
    where
        Self: Sized,
    {
        None
    }

    /// Merge clean item results retained from earlier lock retries.
    fn merge_clean_lock_retry_result(&mut self, _clean: Self)
    where
        Self: Sized,
    {
    }
}

// Return duration in milliseconds until lock expired.
// If the lock has expired, return a negative value.
pub fn lock_until_expired_ms(lock_version: u64, ttl: u64, current: Timestamp) -> i64 {
    Timestamp::from_version(lock_version).physical + ttl as i64 - current.physical
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::sync::Mutex as StdMutex;
    use std::time::Duration;

    use fail::FailScenario;
    use serial_test::serial;

    use super::*;
    use crate::mock::MockKvClient;
    use crate::mock::MockPdClient;
    use crate::proto::errorpb;
    use crate::{RequestWaitResult, ResourceControlRequestInfo, ResourceGroupController};
    use crate::{ResponseWaitResult, Result};

    struct ResetTraceHandlers;

    impl Drop for ResetTraceHandlers {
        fn drop(&mut self) {
            crate::trace::set_trace_event_handler(None);
            crate::trace::set_category_enabled_handler(None);
        }
    }

    struct ResolverResourceController(Arc<AtomicUsize>);

    #[async_trait::async_trait]
    impl ResourceGroupController for ResolverResourceController {
        async fn on_request_wait(
            &self,
            resource_group_name: &str,
            _: ResourceControlRequestInfo,
        ) -> Result<RequestWaitResult> {
            assert_eq!(resource_group_name, "resolver-rg");
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(RequestWaitResult {
                consumption: crate::proto::resource_manager::Consumption {
                    r_r_u: 2.0,
                    w_r_u: 3.0,
                    ..Default::default()
                },
                wait_duration: Duration::from_millis(2),
                ..Default::default()
            })
        }

        fn on_response_wait(
            &self,
            resource_group_name: &str,
            _: ResourceControlRequestInfo,
            _: crate::ResourceControlResponseInfo,
        ) -> Result<ResponseWaitResult> {
            assert_eq!(resource_group_name, "resolver-rg");
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(ResponseWaitResult {
                consumption: crate::proto::resource_manager::Consumption {
                    r_r_u: 5.0,
                    w_r_u: 7.0,
                    ..Default::default()
                },
                wait_duration: Duration::from_millis(3),
            })
        }
    }

    // client-go's resolver requests carry ResourceGroupNameFromCtx, never
    // the group of the request that met the lock (TiDB sets none in the
    // ctx, so the resolver charges no RU).
    #[test]
    fn a_resolver_does_not_take_the_triggering_requests_resource_group() {
        let context = kvrpcpb::Context {
            request_source: "internal_others".to_owned(),
            resource_control_context: Some(kvrpcpb::ResourceControlContext {
                resource_group_name: "rg1".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let resolver =
            LockResolver::new(ResolveLocksContext::default()).with_request_context(&context);
        assert_eq!(resolver.ctx.request_source, "internal_others");
        assert_eq!(resolver.ctx.resource_group_name, None);
    }

    #[tokio::test]
    async fn zero_ttl_resolution_does_not_consult_the_oracle() {
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |request| {
                let request = request
                    .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
                    .unwrap();
                assert_eq!(request.current_ts, u64::MAX);
                Ok(Box::new(kvrpcpb::CheckTxnStatusResponse::default()))
            },
        )));
        pd.set_timestamp_sequence([]);
        let result = LockResolver::new(ResolveLocksContext::default())
            .resolve_locks_with_opts(
                pd,
                Keyspace::Disable,
                None,
                Arc::new(Mutex::new(crate::retry::RetryBackoffer::new(
                    Cancellation::default(),
                    10,
                ))),
                crate::txnkv::txnlock::ResolveLocksOptions {
                    caller_start_ts: 100,
                    locks: vec![kvrpcpb::LockInfo {
                        key: vec![1],
                        primary_lock: vec![1],
                        lock_version: 42,
                        lock_type: kvrpcpb::Op::Put as i32,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(result.ignore_locks, vec![42]);
    }

    #[tokio::test]
    async fn live_lock_ttl_uses_the_timestamp_observed_after_status_rpc() {
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |request| {
                assert!(request.is::<kvrpcpb::CheckTxnStatusRequest>());
                Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    lock_ttl: 500,
                    ..Default::default()
                }))
            },
        )));
        pd.set_timestamp_sequence([
            Timestamp::from_version(1_100 << 18),
            Timestamp::from_version(1_300 << 18),
        ]);
        let owner = Arc::new(Mutex::new(crate::retry::RetryBackoffer::new(
            Cancellation::default(),
            10,
        )));
        let result = LockResolver::new(ResolveLocksContext::default())
            .resolve_locks_with_opts(
                pd,
                Keyspace::Disable,
                None,
                owner,
                crate::txnkv::txnlock::ResolveLocksOptions {
                    caller_start_ts: 1_300 << 18,
                    locks: vec![kvrpcpb::LockInfo {
                        key: b"b".to_vec(),
                        primary_lock: b"a".to_vec(),
                        lock_version: 1_000 << 18,
                        lock_ttl: 500,
                        lock_type: kvrpcpb::Op::Put as i32,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(result.ttl, 200);
    }

    #[tokio::test]
    async fn resolver_reports_each_input_lock_when_the_same_transaction_commits_during_the_pass() {
        let checks = Arc::new(AtomicUsize::new(0));
        let count = checks.clone();
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request| {
                if request.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(if count.fetch_add(1, Ordering::SeqCst) == 0 {
                        kvrpcpb::CheckTxnStatusResponse {
                            lock_ttl: 500,
                            action: kvrpcpb::Action::MinCommitTsPushed as i32,
                            ..Default::default()
                        }
                    } else {
                        kvrpcpb::CheckTxnStatusResponse {
                            commit_version: 1_200 << 18,
                            ..Default::default()
                        }
                    }));
                }
                assert!(request.is::<kvrpcpb::ResolveLockRequest>());
                Ok(Box::new(kvrpcpb::ResolveLockResponse::default()))
            },
        )));
        pd.set_timestamp(Timestamp::from_version(1_100 << 18));
        let mut context = ResolveLocksContext::default();
        context.set_async_resolve_pool_size(0);
        let owner = Arc::new(Mutex::new(crate::retry::RetryBackoffer::new(
            Cancellation::default(),
            10,
        )));
        let result = LockResolver::new(context)
            .resolve_locks_with_opts(
                pd,
                Keyspace::Disable,
                None,
                owner,
                crate::txnkv::txnlock::ResolveLocksOptions {
                    caller_start_ts: 1_300 << 18,
                    for_read: true,
                    locks: [b"a", b"b"]
                        .into_iter()
                        .map(|key| kvrpcpb::LockInfo {
                            key: key.to_vec(),
                            primary_lock: b"a".to_vec(),
                            lock_version: 1_000 << 18,
                            lock_ttl: 500,
                            lock_type: kvrpcpb::Op::Put as i32,
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(result.ignore_locks, vec![1_000 << 18]);
        assert_eq!(result.access_locks, vec![1_000 << 18]);
    }

    /// client-go `TestResolveLocksWithOptsBacksOffOnlyForRead`
    /// (`backoffOnLockHintsInRequest`): a read whose lock was in the
    /// request's resolved or committed hints backs off once before resolving
    /// it; a write never does.
    #[tokio::test]
    async fn test_resolve_locks_with_opts_backs_off_only_for_read() {
        use crate::txnkv::txnlock::LockHintsInRequest;
        let lock = kvrpcpb::LockInfo {
            key: b"lock-key".to_vec(),
            primary_lock: b"lock-key".to_vec(),
            lock_version: 42,
            lock_ttl: 1,
            txn_size: 1,
            lock_type: kvrpcpb::Op::Put as i32,
            ..Default::default()
        };
        let tests = [
            ("write-resolved-hint", false, LockHintsInRequest::new(&[42], &[]), 0),
            ("write-committed-hint", false, LockHintsInRequest::new(&[], &[42]), 0),
            ("read-no-hints", true, LockHintsInRequest::default(), 0),
            ("read-unrelated-hints", true, LockHintsInRequest::new(&[43], &[44]), 0),
            ("read-resolved-hint", true, LockHintsInRequest::new(&[42], &[]), 1),
            ("read-committed-hint", true, LockHintsInRequest::new(&[], &[42]), 1),
        ];
        for (name, for_read, lock_hints_in_request, backoffs) in tests {
            // client-go's mocktikv answers the lock's owner as rolled back.
            let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
                move |request| {
                    if request.is::<kvrpcpb::CheckTxnStatusRequest>() {
                        return Ok(Box::<kvrpcpb::CheckTxnStatusResponse>::default() as Box<dyn Any>);
                    }
                    assert!(request.is::<kvrpcpb::ResolveLockRequest>(), "{name}");
                    Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>)
                },
            )));
            let mut context = ResolveLocksContext::default();
            context.set_async_resolve_pool_size(0);
            let bo = Arc::new(Mutex::new(crate::retry::RetryBackoffer::new(
                Cancellation::default(),
                1000,
            )));
            LockResolver::new(context.clone())
                .resolve_locks_with_opts(
                    pd,
                    Keyspace::Disable,
                    None,
                    Arc::clone(&bo),
                    crate::txnkv::txnlock::ResolveLocksOptions {
                        caller_start_ts: u64::MAX,
                        locks: vec![lock.clone()],
                        for_read,
                        lock_hints_in_request,
                        ..Default::default()
                    },
                )
                .await
                .unwrap_or_else(|error| panic!("{name}: {error:?}"));
            context.close().await;
            let times = bo.lock().await.times_by_type().get("txnLockFast").copied();
            assert_eq!(times.unwrap_or(0), backoffs, "{name}");
        }
    }

    #[test]
    fn read_lock_request_hints_are_immutable_snapshots() {
        let context = ReadLockContext::default();
        context.add_resolved(42);
        context.add_committed(43);
        let (_, _, request_hints) = context.snapshot_for_request();

        context.add_resolved(44);
        assert_eq!(request_hints.reported_lock_type(42), Some("resolved"));
        assert_eq!(request_hints.reported_lock_type(43), Some("committed"));
        assert_eq!(request_hints.reported_lock_type(44), None);

        context.add_committed(42);
        let (_, _, overlapping_hints) = context.snapshot_for_request();
        assert_eq!(overlapping_hints.reported_lock_type(42), Some("resolved"));
    }

    #[test]
    fn shared_lock_wrappers_are_refused_but_shared_pessimistic_holders_are_not() {
        let plain = kvrpcpb::LockInfo {
            key: b"k1".to_vec(),
            lock_version: 7,
            ..Default::default()
        };
        assert!(reject_shared_locks(std::slice::from_ref(&plain)).is_ok());

        // A wrapper: key/lock_version deliberately unset per the contract — resolving
        // it would check transaction 0. Must be refused, not resolved or filtered.
        let wrapper = kvrpcpb::LockInfo {
            shared_lock_infos: vec![kvrpcpb::LockInfo {
                key: b"k2".to_vec(),
                lock_version: 8,
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(reject_shared_locks(&[plain.clone(), wrapper]).is_err());

        // client-go's Lock.IsShared only rejects this wrapper form.
        let by_op = kvrpcpb::LockInfo {
            lock_type: kvrpcpb::Op::SharedLock as i32,
            ..Default::default()
        };
        assert!(reject_shared_locks(&[by_op]).is_err());

        // A concrete shared-pessimistic holder is handled as pessimistic.
        let by_op = kvrpcpb::LockInfo {
            lock_type: kvrpcpb::Op::SharedPessimisticLock as i32,
            ..Default::default()
        };
        assert!(reject_shared_locks(&[by_op.clone()]).is_ok());
        assert!(is_pessimistic_lock(&by_op));
    }

    #[tokio::test]
    #[serial]
    async fn source_trace_lock_resolution_emits_start_and_error_finish_events() {
        crate::trace::set_category_enabled_handler(Some(Arc::new(|category| {
            category == crate::trace::Category::TransactionLockResolve
        })));
        let events = Arc::new(StdMutex::new(Vec::new()));
        let captured = Arc::clone(&events);
        crate::trace::set_trace_event_handler(Some(Arc::new(
            move |context, category, name, fields| {
                if context.trace_id() != Some(b"lock-trace") {
                    return;
                }
                captured.lock().unwrap().push((
                    category,
                    name.to_owned(),
                    fields.iter().any(|field| field.name == "error"),
                ));
            },
        )));
        let _reset = ResetTraceHandlers;

        let mut context = ResolveLocksContext::default();
        context.trace_context =
            crate::trace::TraceContext::new().with_trace_id(b"lock-trace".to_vec());
        let result = resolve_locks_with_context_result(
            vec![kvrpcpb::LockInfo {
                lock_type: kvrpcpb::Op::SharedLock as i32,
                ..Default::default()
            }],
            Timestamp::from_version(42),
            Arc::new(MockPdClient::default()),
            Keyspace::Disable,
            None,
            context,
        )
        .await;
        assert!(result.is_err());
        assert_eq!(
            events.lock().unwrap().as_slice(),
            &[
                (
                    crate::trace::Category::TransactionLockResolve,
                    "resolve_locks.start".to_owned(),
                    false,
                ),
                (
                    crate::trace::Category::TransactionLockResolve,
                    "resolve_locks.finish".to_owned(),
                    true,
                ),
            ]
        );
    }

    #[test]
    fn source_test_extract_locks_from_key_err_expands_shared_lock_holders() {
        let first = kvrpcpb::LockInfo {
            key: b"shared-key".to_vec(),
            lock_version: 101,
            lock_type: kvrpcpb::Op::PessimisticLock as i32,
            ..Default::default()
        };
        let second = kvrpcpb::LockInfo {
            key: b"shared-key".to_vec(),
            lock_version: 102,
            lock_type: kvrpcpb::Op::Lock as i32,
            ..Default::default()
        };
        let shared_error = kvrpcpb::KeyError {
            locked: Some(kvrpcpb::LockInfo {
                key: b"shared-key".to_vec(),
                lock_type: kvrpcpb::Op::SharedLock as i32,
                shared_lock_infos: vec![first.clone(), second.clone()],
                ..Default::default()
            }),
            ..Default::default()
        };

        let locks = extract_locks_from_key_error(&shared_error).unwrap();
        assert_eq!(locks.len(), 2);
        assert_eq!(locks[0].lock_version, 101);
        assert_eq!(locks[0].lock_type, kvrpcpb::Op::PessimisticLock as i32);
        assert_eq!(locks[1].lock_version, 102);
        assert_eq!(locks[1].lock_type, kvrpcpb::Op::Lock as i32);
    }

    #[test]
    fn source_test_extract_locks_from_key_err_preserves_exclusive_lock() {
        let exclusive = kvrpcpb::KeyError {
            locked: Some(kvrpcpb::LockInfo {
                key: b"key".to_vec(),
                lock_version: 7,
                lock_type: kvrpcpb::Op::Lock as i32,
                ..Default::default()
            }),
            ..Default::default()
        };

        let locks = extract_locks_from_key_error(&exclusive).unwrap();
        assert_eq!(locks.len(), 1);
        assert_eq!(locks[0].lock_version, 7);
    }

    #[test]
    fn source_test_extract_locks_from_key_err_returns_key_error() {
        let key_error = kvrpcpb::KeyError {
            already_exist: Some(kvrpcpb::AlreadyExist {
                key: b"key".to_vec(),
            }),
            ..Default::default()
        };

        assert!(matches!(
            extract_locks_from_key_error(&key_error),
            Err(Error::KeyError(_))
        ));
    }

    #[test]
    fn source_uncovered_extract_lock_preserves_shared_wrapper() {
        let first = kvrpcpb::LockInfo {
            key: b"shared-key".to_vec(),
            lock_version: 101,
            ..Default::default()
        };
        let second = kvrpcpb::LockInfo {
            key: b"shared-key".to_vec(),
            lock_version: 102,
            ..Default::default()
        };
        let shared_error = kvrpcpb::KeyError {
            locked: Some(kvrpcpb::LockInfo {
                lock_type: kvrpcpb::Op::SharedLock as i32,
                shared_lock_infos: vec![first.clone(), second.clone()],
                ..Default::default()
            }),
            ..Default::default()
        };

        assert_eq!(
            extract_lock_from_key_error(&shared_error)
                .unwrap()
                .shared_lock_infos,
            [first, second]
        );
    }

    #[tokio::test]
    async fn source_resolved_status_cache_is_fifo_and_bounded() {
        let mut context = ResolveLocksContext::default();
        for txn_id in 0..=RESOLVED_CACHE_SIZE as u64 {
            context
                .save_resolved(
                    txn_id,
                    Arc::new(TransactionStatus {
                        kind: TransactionStatusKind::Committed(Timestamp::from_version(txn_id + 1)),
                        action: kvrpcpb::Action::NoAction,
                        primary_lock: None,
                        is_expired: false,
                    }),
                )
                .await;
        }

        assert!(context.get_resolved(0).await.is_none());
        assert!(context.get_resolved(1).await.is_some());
        assert!(context
            .get_resolved(RESOLVED_CACHE_SIZE as u64)
            .await
            .is_some());
        assert!(context.clone().get_resolved(1).await.is_some());
    }

    #[tokio::test]
    async fn source_action_metric_is_visible_before_physical_dispatch() {
        const ACTION: &str = "source_pre_send_metric_test";
        let before = crate::stats::lock_resolver_action_count(ACTION);
        let client = MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            assert!(request.is::<kvrpcpb::GetRequest>());
            assert_eq!(crate::stats::lock_resolver_action_count(ACTION), before + 1);
            Ok(Box::<kvrpcpb::GetResponse>::default() as Box<dyn Any>)
        });
        crate::request::PlanBuilder::new(
            Arc::new(MockPdClient::new(client)),
            Keyspace::Disable,
            kvrpcpb::GetRequest::default(),
        )
        .count_lock_resolver_action(ACTION)
        .retry_multi_region(Backoff::no_backoff())
        .merge(CollectSingle)
        .plan()
        .execute()
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn nested_status_retries_charge_the_callers_backoffer() {
        let requests = Arc::new(AtomicUsize::new(0));
        let dispatched = Arc::clone(&requests);
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request| {
                assert!(request.is::<kvrpcpb::CheckTxnStatusRequest>());
                let response = match dispatched.fetch_add(1, Ordering::SeqCst) {
                    0 | 2 => kvrpcpb::CheckTxnStatusResponse {
                        error: Some(Box::new(kvrpcpb::KeyError {
                            txn_not_found: Some(Default::default()),
                            ..Default::default()
                        })),
                        ..Default::default()
                    },
                    1 => kvrpcpb::CheckTxnStatusResponse {
                        region_error: Some(Box::new(crate::proto::errorpb::Error {
                            server_is_busy: Some(crate::proto::errorpb::ServerIsBusy {
                                reason: "injected status retry".into(),
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    },
                    _ => kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 10,
                        ..Default::default()
                    },
                };
                Ok(Box::new(response) as Box<dyn Any>)
            },
        )));
        let owner = Arc::new(Mutex::new(crate::retry::RetryBackoffer::new(
            Cancellation::default(),
            10_000,
        )));
        let context = ResolveLocksContext {
            retry_owner: Some(Arc::clone(&owner)),
            ..Default::default()
        };
        let mut resolver = LockResolver::new(context);
        let lock = kvrpcpb::LockInfo {
            key: vec![1],
            primary_lock: vec![1],
            lock_version: 1,
            lock_ttl: 10_000,
            ..Default::default()
        };
        resolver
            .get_txn_status_from_lock(
                OPTIMISTIC_BACKOFF,
                &lock,
                20,
                0,
                false,
                pd,
                Keyspace::Disable,
                None,
            )
            .await
            .unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 4);
        let owner = owner.lock().await;
        assert_eq!(owner.times_by_type().get("txnNotFound"), Some(&2));
        assert_eq!(owner.times_by_type().get("tikvServerBusy"), Some(&1));
    }

    #[tokio::test]
    async fn source_test_lock_resolver_cache() {
        let check_requests = Arc::new(AtomicUsize::new(0));
        let secondary_requests = Arc::new(AtomicUsize::new(0));
        let resolved_key_sets = Arc::new(StdMutex::new(Vec::new()));
        let checks = check_requests.clone();
        let secondary_checks = secondary_requests.clone();
        let resolved_keys = resolved_key_sets.clone();
        let start_ts = Timestamp {
            physical: 1,
            logical: 0,
            ..Default::default()
        }
        .version();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request: &dyn Any| {
                if request.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    checks.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        lock_ttl: 1,
                        lock_info: Some(kvrpcpb::LockInfo {
                            key: b"primary".to_vec(),
                            primary_lock: b"primary".to_vec(),
                            lock_version: start_ts,
                            use_async_commit: true,
                            min_commit_ts: start_ts + 1,
                            secondaries: vec![b"secondary".to_vec()],
                            ..Default::default()
                        }),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if request.is::<kvrpcpb::CheckSecondaryLocksRequest>() {
                    secondary_checks.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::new(kvrpcpb::CheckSecondaryLocksResponse {
                        locks: vec![kvrpcpb::LockInfo {
                            key: b"secondary".to_vec(),
                            lock_version: start_ts,
                            use_async_commit: true,
                            min_commit_ts: start_ts + 1,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(request) = request.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                    resolved_keys.lock().unwrap().push(request.keys.clone());
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type while populating the resolver cache");
            },
        )));
        client.set_timestamp(Timestamp {
            physical: 100,
            logical: 0,
            ..Default::default()
        });
        let context = ResolveLocksContext::default();
        let encountered = kvrpcpb::LockInfo {
            key: b"secondary".to_vec(),
            primary_lock: b"primary".to_vec(),
            lock_version: start_ts,
            lock_ttl: 1,
            use_async_commit: true,
            min_commit_ts: start_ts + 1,
            ..Default::default()
        };

        for _ in 0..2 {
            assert!(resolve_locks_with_context(
                vec![encountered.clone()],
                Timestamp::from_version(start_ts + 2),
                client.clone(),
                Keyspace::Disable,
                None,
                context.clone(),
            )
            .await
            .unwrap()
            .is_empty());
        }

        assert_eq!(check_requests.load(Ordering::SeqCst), 1);
        assert_eq!(secondary_requests.load(Ordering::SeqCst), 1);
        assert_eq!(
            resolved_key_sets.lock().unwrap().as_slice(),
            &[
                vec![b"secondary".to_vec(), b"primary".to_vec()],
                vec![b"secondary".to_vec(), b"primary".to_vec()],
            ]
        );
    }

    #[tokio::test]
    async fn source_resolving_locks_tracks_slots_updates_and_last_completion() {
        let resolver = LockResolver::new(ResolveLocksContext::default());
        let first = kvrpcpb::LockInfo {
            key: b"first".to_vec(),
            primary_lock: b"primary".to_vec(),
            lock_version: 11,
            ..Default::default()
        };
        let second = kvrpcpb::LockInfo {
            key: b"second".to_vec(),
            primary_lock: b"primary".to_vec(),
            lock_version: 12,
            ..Default::default()
        };
        let replacement = kvrpcpb::LockInfo {
            key: b"replacement".to_vec(),
            primary_lock: b"primary-2".to_vec(),
            lock_version: 13,
            ..Default::default()
        };

        let first_token = resolver.record_resolving_locks(&[first], 100).await;
        let second_token = resolver.record_resolving_locks(&[second], 100).await;
        assert_eq!((first_token, second_token), (0, 1));
        resolver
            .update_resolving_locks(&[replacement], 100, first_token)
            .await;

        assert_eq!(
            resolver.resolving_locks().await,
            vec![
                ResolvingLock {
                    txn_id: 100,
                    lock_txn_id: 13,
                    key: b"replacement".to_vec(),
                    primary: b"primary-2".to_vec(),
                },
                ResolvingLock {
                    txn_id: 100,
                    lock_txn_id: 12,
                    key: b"second".to_vec(),
                    primary: b"primary".to_vec(),
                },
            ]
        );

        resolver.resolving_locks_done(100, first_token).await;
        assert_eq!(
            resolver.resolving_locks().await,
            vec![ResolvingLock {
                txn_id: 100,
                lock_txn_id: 12,
                key: b"second".to_vec(),
                primary: b"primary".to_vec(),
            }]
        );
        resolver.resolving_locks_done(100, second_token).await;
        assert!(resolver.resolving_locks().await.is_empty());
    }

    #[tokio::test]
    async fn source_cleanup_skips_an_empty_batch_resolve() {
        let region = MockPdClient::region1();
        let mut context = ResolveLocksContext::default();
        context.save_cleaned_region(7, region.ver_id()).await;
        let mut resolver = LockResolver::new(context);
        let store = RegionStore::new(
            region,
            Arc::new(MockKvClient::with_dispatch_hook(|_| {
                panic!("an already-clean lock must not send BatchResolveLock")
            })),
        );

        resolver
            .cleanup_locks(
                store,
                vec![kvrpcpb::LockInfo {
                    lock_version: 7,
                    ..Default::default()
                }],
                Arc::new(MockPdClient::default()),
                Keyspace::Disable,
                None,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn source_cleanup_pessimistic_lock_uses_rollback_not_batch_resolve() {
        let rollback_count = Arc::new(AtomicUsize::new(0));
        let rollback_count_captured = rollback_count.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req
                    .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
                    .is_some()
                {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 2,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req
                    .downcast_ref::<kvrpcpb::PessimisticRollbackRequest>()
                    .is_some()
                {
                    rollback_count_captured.fetch_add(1, Ordering::SeqCst);
                    return Ok(
                        Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>
                    );
                }
                assert!(req.downcast_ref::<kvrpcpb::ResolveLockRequest>().is_none());
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));
        let store = RegionStore::new(
            MockPdClient::region1(),
            Arc::new(MockKvClient::with_dispatch_hook(|_| {
                panic!("pessimistic cleanup must not send BatchResolveLock")
            })),
        );
        let mut resolver = LockResolver::new(ResolveLocksContext::default());
        resolver
            .cleanup_locks(
                store,
                vec![kvrpcpb::LockInfo {
                    key: vec![2],
                    primary_lock: vec![1],
                    lock_version: 1,
                    lock_type: kvrpcpb::Op::PessimisticLock as i32,
                    ..Default::default()
                }],
                client,
                Keyspace::Disable,
                None,
            )
            .await
            .unwrap();
        assert_eq!(rollback_count.load(Ordering::SeqCst), 1);
    }

    /// client-go's `resolveLock` reports a key error with the whole lock's
    /// `String()` (`unexpected resolve err: %s, lock: %v`).
    #[tokio::test]
    async fn resolve_lock_key_error_logs_the_full_lock_text() {
        crate::logutil::test_capture::install();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |_: &dyn Any| {
                Ok(Box::new(kvrpcpb::ResolveLockResponse {
                    error: Some(Box::new(kvrpcpb::KeyError {
                        abort: "resolve abort for the log test".to_owned(),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let lock = Lock {
            key: vec![7],
            primary: vec![6],
            txn_id: 515_151,
            ttl: 3000,
            txn_size: 1,
            lock_type: kvrpcpb::Op::Put as i32,
            use_async_commit: false,
            lock_for_update_ts: 0,
            min_commit_ts: 9,
            is_txn_file: false,
        };
        assert!(resolve_lock_with_retry_inner(
            &lock,
            0,
            true,
            client,
            Keyspace::Disable,
            None,
            "",
            None,
            None,
            None,
            None,
            OPTIMISTIC_BACKOFF,
            None,
            false,
        )
        .await
        .is_err());
        let expected = format!(
            "ERROR resolveLock error error=unexpected resolve err: abort:\"resolve abort for the log test\" , lock: {lock} debugInfo="
        );
        assert!(
            crate::logutil::test_capture::any(|line| line == expected),
            "{expected:?} not in {:?}",
            crate::logutil::test_capture::lines()
        );
        assert!(
            expected.contains("primary: 06, txnStartTS: 515151, lockForUpdateTS:0, minCommitTs:9")
        );
    }

    #[rstest::rstest]
    #[case(Keyspace::Disable)]
    #[case(Keyspace::Enable { keyspace_id: 0 })]
    #[tokio::test]
    #[serial]
    async fn test_resolve_lock_with_retry(#[case] keyspace: Keyspace) {
        let _scenario = FailScenario::setup();

        const MAX_REGION_ERROR_RETRIES: u32 = 10;
        let backoff = Backoff::no_jitter_backoff(0, 0, MAX_REGION_ERROR_RETRIES);

        // Test resolve lock within retry limit
        fail::cfg(
            "region-error",
            &format!("{}*return", MAX_REGION_ERROR_RETRIES),
        )
        .unwrap();

        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |_: &dyn Any| {
                fail::fail_point!("region-error", |_| {
                    let resp = kvrpcpb::ResolveLockResponse {
                        // StaleCommand is source-retryable. Do not use an
                        // empty error as a test retry sentinel: client-go
                        // invalidates and returns unknown region errors.
                        region_error: Some(Box::new(errorpb::Error {
                            stale_command: Some(Default::default()),
                            ..Default::default()
                        })),
                        ..Default::default()
                    };
                    Ok(Box::new(resp) as Box<dyn Any>)
                });
                Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>)
            },
        )));

        let key = vec![1];
        let region1 = MockPdClient::region1();
        let resolved_region = resolve_lock_with_retry(
            &key,
            1,
            2,
            false,
            u64::MAX,
            false,
            client.clone(),
            keyspace,
            None,
            None,
            None,
            None,
            None,
            backoff.clone(),
        )
        .await
        .unwrap();
        assert_eq!(region1.ver_id(), resolved_region);

        // Test resolve lock over retry limit
        fail::cfg(
            "region-error",
            &format!("{}*return", MAX_REGION_ERROR_RETRIES + 1),
        )
        .unwrap();
        let key = vec![100];
        resolve_lock_with_retry(
            &key,
            3,
            4,
            false,
            u64::MAX,
            false,
            client,
            keyspace,
            None,
            None,
            None,
            None,
            None,
            backoff,
        )
        .await
        .expect_err("should return error");
    }

    #[tokio::test]
    async fn source_lite_lock_resolution_scopes_resolve_lock_to_the_key() {
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |req: &dyn Any| {
                let req = req
                    .downcast_ref::<kvrpcpb::ResolveLockRequest>()
                    .expect("expected ResolveLock request");
                assert_eq!(req.keys, vec![vec![1]]);
                Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>)
            },
        )));
        let key = vec![1];
        resolve_lock_with_retry(
            &key,
            1,
            2,
            false,
            get_global_config().tikv_client.resolve_lock_lite_threshold - 1,
            false,
            client,
            Keyspace::Disable,
            None,
            None,
            None,
            None,
            None,
            Backoff::no_jitter_backoff(0, 0, 1),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn source_lite_threshold_itself_uses_region_resolution() {
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |req: &dyn Any| {
                let req = req
                    .downcast_ref::<kvrpcpb::ResolveLockRequest>()
                    .expect("expected ResolveLock request");
                assert!(req.keys.is_empty());
                Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>)
            },
        )));
        let key = vec![1];
        resolve_lock_with_retry(
            &key,
            1,
            2,
            false,
            get_global_config().tikv_client.resolve_lock_lite_threshold,
            false,
            client,
            Keyspace::Disable,
            None,
            None,
            None,
            None,
            None,
            Backoff::no_jitter_backoff(0, 0, 1),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn source_uncovered_point_read_forces_lite_cleanup_above_threshold() {
        let cleanup_sent = Arc::new(tokio::sync::Notify::new());
        let cleanup_sent_by_hook = cleanup_sent.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 2,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                let request = req
                    .downcast_ref::<kvrpcpb::ResolveLockRequest>()
                    .expect("point-read cleanup sends ResolveLock");
                assert_eq!(request.keys, [vec![2]]);
                cleanup_sent_by_hook.notify_one();
                Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>)
            },
        )));
        client.set_timestamp(Timestamp {
            physical: 100,
            logical: 0,
            ..Default::default()
        });
        let mut context = ResolveLocksContext::default();
        context.force_lite = true;
        let read_locks = ReadLockContext::default();
        let lock = kvrpcpb::LockInfo {
            key: vec![2],
            primary_lock: vec![1],
            lock_version: 1,
            txn_size: get_global_config().tikv_client.resolve_lock_lite_threshold,
            ..Default::default()
        };

        assert!(resolve_locks_for_read_with_context(
            vec![lock],
            Timestamp::from_version(3),
            client,
            Keyspace::Disable,
            None,
            context,
            &read_locks,
        )
        .await
        .unwrap()
        .is_empty());
        tokio::time::timeout(Duration::from_secs(1), cleanup_sent.notified())
            .await
            .expect("forced-lite point-read cleanup should be dispatched");
    }

    #[tokio::test]
    async fn source_uncovered_explicit_lite_overrides_threshold_for_sync_cleanup() {
        let resolve_count = Arc::new(AtomicUsize::new(0));
        let resolves = resolve_count.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request: &dyn Any| {
                if request.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 2,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                let request = request
                    .downcast_ref::<kvrpcpb::ResolveLockRequest>()
                    .expect("explicit-lite cleanup sends ResolveLock");
                assert_eq!(request.keys, [vec![2]]);
                resolves.fetch_add(1, Ordering::SeqCst);
                Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>)
            },
        )));
        client.set_timestamp(Timestamp {
            physical: 100,
            logical: 0,
            ..Default::default()
        });
        let mut context = ResolveLocksContext::default();
        context.force_lite = true;

        assert!(resolve_locks_with_context(
            vec![kvrpcpb::LockInfo {
                key: vec![2],
                primary_lock: vec![1],
                lock_version: 1,
                txn_size: get_global_config().tikv_client.resolve_lock_lite_threshold,
                ..Default::default()
            }],
            Timestamp::from_version(3),
            client,
            Keyspace::Disable,
            None,
            context,
        )
        .await
        .unwrap()
        .is_empty());
        assert_eq!(resolve_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn source_lite_primary_skips_resolve_lock_after_status_check() {
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |req: &dyn Any| {
                if req
                    .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
                    .is_some()
                {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 2,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                assert!(req.downcast_ref::<kvrpcpb::ResolveLockRequest>().is_none());
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));
        let lock = kvrpcpb::LockInfo {
            key: vec![1],
            primary_lock: vec![1],
            lock_version: 1,
            txn_size: get_global_config().tikv_client.resolve_lock_lite_threshold - 1,
            ..Default::default()
        };
        assert!(resolve_locks_with_context(
            vec![lock],
            Timestamp::default(),
            client,
            Keyspace::Disable,
            None,
            ResolveLocksContext::default(),
        )
        .await
        .unwrap()
        .is_empty());
    }

    #[tokio::test]
    async fn source_read_resolution_reads_through_committed_locks_without_waiting_for_cleanup() {
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |req: &dyn Any| {
                if req
                    .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
                    .is_some()
                {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 2,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.downcast_ref::<kvrpcpb::ResolveLockRequest>().is_some() {
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));
        let read_locks = ReadLockContext::default();
        let lock = kvrpcpb::LockInfo {
            key: vec![1],
            primary_lock: vec![1],
            lock_version: 1,
            ..Default::default()
        };

        assert!(resolve_locks_for_read_with_context(
            vec![lock],
            Timestamp::from_version(3),
            client,
            Keyspace::Disable,
            None,
            ResolveLocksContext::default(),
            &read_locks,
        )
        .await
        .unwrap()
        .is_empty());
        let (resolved, committed) = read_locks.snapshot();
        assert!(resolved.is_empty());
        assert_eq!(committed, [1]);
    }

    #[tokio::test]
    async fn source_read_lite_cleanup_batches_transaction_keys_per_region() {
        let cleanup_sent = Arc::new(tokio::sync::Notify::new());
        let cleanup_sent_by_hook = Arc::clone(&cleanup_sent);
        let cleanup_requests = Arc::new(AtomicUsize::new(0));
        let cleanup_requests_by_hook = Arc::clone(&cleanup_requests);
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req
                    .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
                    .is_some()
                {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 2,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                    assert_eq!(req.keys, [vec![1], vec![2]]);
                    assert!(!req.is_async);
                    cleanup_requests_by_hook.fetch_add(1, Ordering::SeqCst);
                    cleanup_sent_by_hook.notify_one();
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));
        let txn_size = get_global_config().tikv_client.resolve_lock_lite_threshold - 1;
        let read_locks = ReadLockContext::default();
        let locks = vec![
            kvrpcpb::LockInfo {
                key: vec![1],
                primary_lock: vec![0],
                lock_version: 1,
                txn_size,
                ..Default::default()
            },
            kvrpcpb::LockInfo {
                key: vec![2],
                primary_lock: vec![0],
                lock_version: 1,
                txn_size,
                ..Default::default()
            },
        ];

        assert!(resolve_locks_for_read_with_context(
            locks,
            Timestamp::from_version(3),
            client,
            Keyspace::Disable,
            None,
            ResolveLocksContext::default(),
            &read_locks,
        )
        .await
        .unwrap()
        .is_empty());
        assert_eq!(read_locks.snapshot().1, [1]);
        tokio::time::timeout(Duration::from_secs(1), cleanup_sent.notified())
            .await
            .expect("detached lite cleanup should send ResolveLock");
        assert_eq!(cleanup_requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn source_read_cleanup_is_detached_and_nextgen_uses_tikv_async_resolve() {
        let cleanup_sent = Arc::new(tokio::sync::Notify::new());
        let cleanup_sent_by_hook = Arc::clone(&cleanup_sent);
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req
                    .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
                    .is_some()
                {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 2,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                    assert_eq!(req.is_async, NEXT_GEN);
                    assert!(req.keys.is_empty());
                    cleanup_sent_by_hook.notify_one();
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));
        let read_locks = ReadLockContext::default();
        let lock = kvrpcpb::LockInfo {
            key: vec![1],
            primary_lock: vec![1],
            lock_version: 1,
            txn_size: u64::MAX,
            ..Default::default()
        };

        assert!(resolve_locks_for_read_with_context(
            vec![lock],
            Timestamp::from_version(3),
            client,
            Keyspace::Disable,
            None,
            ResolveLocksContext::default(),
            &read_locks,
        )
        .await
        .unwrap()
        .is_empty());
        tokio::time::timeout(Duration::from_secs(1), cleanup_sent.notified())
            .await
            .expect("detached read cleanup should send ResolveLock");
    }

    #[tokio::test]
    #[serial]
    async fn source_read_cleanup_metrics_track_running_tasks_and_fallbacks() {
        // Ordinary read-cleanup regressions intentionally leave their
        // detached task unjoined, so use a test-only label that concurrent
        // library tests never touch.
        const TEST_TASK_KIND: &str = "source_metrics_test";
        const TEST_FALLBACK_ACTION: &str = "source_metrics_test_fallback";
        let semaphore = Arc::new(Semaphore::new(1));
        let pool = AsyncResolveTaskPool::new(semaphore.clone());
        let running_before = crate::stats::lock_resolver_async_running_tasks(TEST_TASK_KIND);
        let started = Arc::new(tokio::sync::Notify::new());
        let started_by_task = Arc::clone(&started);
        let release = Arc::new(tokio::sync::Notify::new());
        let release_by_task = Arc::clone(&release);
        schedule_read_cleanup_task(
            pool.clone(),
            async move {
                started_by_task.notify_one();
                release_by_task.notified().await;
            },
            TEST_TASK_KIND,
            TEST_FALLBACK_ACTION,
        )
        .await;
        tokio::time::timeout(Duration::from_secs(1), started.notified())
            .await
            .expect("detached cleanup task should start");
        assert_eq!(
            crate::stats::lock_resolver_async_running_tasks(TEST_TASK_KIND),
            running_before + 1.0
        );
        release.notify_one();
        for _ in 0..10 {
            if crate::stats::lock_resolver_async_running_tasks(TEST_TASK_KIND) <= running_before {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(crate::stats::lock_resolver_async_running_tasks(TEST_TASK_KIND) <= running_before);

        let permits = Arc::clone(&semaphore)
            .try_acquire_owned()
            .expect("test owns its cleanup permit");
        let before = crate::stats::lock_resolver_action_count(TEST_FALLBACK_ACTION);
        schedule_read_cleanup_task(pool.clone(), async {}, TEST_TASK_KIND, TEST_FALLBACK_ACTION)
            .await;
        assert_eq!(
            crate::stats::lock_resolver_action_count(TEST_FALLBACK_ACTION),
            before + 1
        );
        drop(permits);
        pool.close().await;
    }

    #[tokio::test]
    #[serial]
    async fn source_test_try_async_resolve() {
        assert_eq!(ASYNC_RESOLVE_LOCK_SEMAPHORE_LIMIT, 10_000);
        let default_context = ResolveLocksContext::default();
        assert!(Arc::ptr_eq(
            &default_context.async_resolve_pool.inner.semaphore,
            &ASYNC_READ_RESOLVE_LOCKS,
        ));
        const TEST_TASK_KIND: &str = "source_pool_test";
        const TEST_FALLBACK_ACTION: &str = "source_pool_test_fallback";
        let semaphore = Arc::new(Semaphore::new(5));
        let pool = AsyncResolveTaskPool::new(semaphore);
        let running_before = crate::stats::lock_resolver_async_running_tasks(TEST_TASK_KIND);
        let fallback_before = crate::stats::lock_resolver_action_count(TEST_FALLBACK_ACTION);
        let latches = (0..6)
            .map(|_| Arc::new(tokio::sync::Notify::new()))
            .collect::<Vec<_>>();

        for latch in latches.iter().take(3) {
            let latch = Arc::clone(latch);
            assert!(schedule_read_cleanup_task(
                pool.clone(),
                async move { latch.notified().await },
                TEST_TASK_KIND,
                TEST_FALLBACK_ACTION,
            )
            .await
            .is_some());
        }
        for _ in 0..10 {
            if crate::stats::lock_resolver_async_running_tasks(TEST_TASK_KIND)
                == running_before + 3.0
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            crate::stats::lock_resolver_async_running_tasks(TEST_TASK_KIND),
            running_before + 3.0
        );

        latches[1].notify_one();
        for _ in 0..10 {
            if crate::stats::lock_resolver_async_running_tasks(TEST_TASK_KIND)
                == running_before + 2.0
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            crate::stats::lock_resolver_async_running_tasks(TEST_TASK_KIND),
            running_before + 2.0
        );

        for latch in latches.iter().skip(3).take(3) {
            let latch = Arc::clone(latch);
            assert!(schedule_read_cleanup_task(
                pool.clone(),
                async move { latch.notified().await },
                TEST_TASK_KIND,
                TEST_FALLBACK_ACTION,
            )
            .await
            .is_some());
        }
        for _ in 0..10 {
            if crate::stats::lock_resolver_async_running_tasks(TEST_TASK_KIND)
                == running_before + 5.0
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            crate::stats::lock_resolver_async_running_tasks(TEST_TASK_KIND),
            running_before + 5.0
        );

        for _ in 0..3 {
            assert!(schedule_read_cleanup_task(
                pool.clone(),
                async {},
                TEST_TASK_KIND,
                TEST_FALLBACK_ACTION,
            )
            .await
            .is_none());
        }
        assert_eq!(
            crate::stats::lock_resolver_action_count(TEST_FALLBACK_ACTION),
            fallback_before + 3
        );

        latches[3].notify_one();
        for _ in 0..10 {
            if crate::stats::lock_resolver_async_running_tasks(TEST_TASK_KIND)
                == running_before + 4.0
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(schedule_read_cleanup_task(
            pool.clone(),
            async {},
            TEST_TASK_KIND,
            TEST_FALLBACK_ACTION,
        )
        .await
        .is_some());

        for latch in latches {
            latch.notify_one();
        }
        for _ in 0..10 {
            if crate::stats::lock_resolver_async_running_tasks(TEST_TASK_KIND) <= running_before {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            crate::stats::lock_resolver_async_running_tasks(TEST_TASK_KIND),
            running_before
        );

        let never = Arc::new(tokio::sync::Notify::new());
        assert!(pool
            .try_spawn(
                {
                    let never = never.clone();
                    async move { never.notified().await }
                },
                TEST_TASK_KIND,
            )
            .is_ok());
        assert_eq!(pool.active(), 1);
        tokio::time::timeout(Duration::from_secs(1), pool.close())
            .await
            .expect("closing the resolver cancels and joins active cleanup");
        assert_eq!(pool.active(), 0);
        assert!(pool.try_spawn(async {}, TEST_TASK_KIND).is_err());
    }

    #[test]
    fn source_read_resolution_classifies_ignore_and_read_through_transaction_ids() {
        let read_locks = ReadLockContext::default();
        record_read_lock_status(&read_locks, 1, 7, 8, kvrpcpb::Action::NoAction);
        record_read_lock_status(&read_locks, 2, 9, 8, kvrpcpb::Action::NoAction);
        record_read_lock_status(&read_locks, 3, 1, 8, kvrpcpb::Action::MinCommitTsPushed);
        let (mut resolved, committed) = read_locks.snapshot();
        resolved.sort_unstable();
        assert_eq!(resolved, [2, 3]);
        assert_eq!(committed, [1]);
    }

    #[tokio::test]
    async fn source_live_lock_result_uses_the_minimum_remaining_ttl() {
        let lock = kvrpcpb::LockInfo {
            key: b"locked".to_vec(),
            primary_lock: b"primary".to_vec(),
            lock_version: Timestamp {
                physical: 10,
                logical: 0,
                ..Default::default()
            }
            .version(),
            lock_ttl: 300,
            ..Default::default()
        };
        let status_lock = lock.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                assert!(req.is::<kvrpcpb::CheckTxnStatusRequest>());
                Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    lock_ttl: 300,
                    lock_info: Some(status_lock.clone()),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let current = Timestamp::default();
        let expected = lock_until_expired_ms(lock.lock_version, 300, current.clone());
        let result = resolve_locks_with_context_result(
            vec![lock],
            current,
            client,
            Keyspace::Disable,
            None,
            ResolveLocksContext::default(),
        )
        .await
        .unwrap();

        assert_eq!(result.live_locks.len(), 1);
        assert_eq!(result.ms_before_expired, expected);
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_locks_resolves_committed_even_if_ttl_not_expired() {
        let check_txn_status_count = Arc::new(AtomicUsize::new(0));
        let resolve_lock_count = Arc::new(AtomicUsize::new(0));

        let check_txn_status_count_captured = check_txn_status_count.clone();
        let resolve_lock_count_captured = resolve_lock_count.clone();
        let resource_control_calls = Arc::new(AtomicUsize::new(0));
        let resource_control: ResourceGroupControllerHandle =
            Arc::new(ResolverResourceController(resource_control_calls.clone()));
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    let context = req.context.as_ref().unwrap();
                    assert_eq!(context.api_version, kvrpcpb::ApiVersion::V2 as i32);
                    assert_eq!(crate::request::context_keyspace_id(context), Some(7));
                    assert_eq!(context.keyspace_name, "tenant");
                    assert_eq!(context.max_execution_duration_ms, 20_000);
                    assert_eq!(
                        context
                            .resource_control_context
                            .as_ref()
                            .unwrap()
                            .resource_group_name,
                        "resolver-rg"
                    );
                    check_txn_status_count_captured.fetch_add(1, Ordering::SeqCst);
                    let resp = kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 2,
                        action: kvrpcpb::Action::NoAction as i32,
                        ..Default::default()
                    };
                    return Ok(Box::new(resp) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                    let context = req.context.as_ref().unwrap();
                    assert_eq!(context.api_version, kvrpcpb::ApiVersion::V2 as i32);
                    assert_eq!(crate::request::context_keyspace_id(context), Some(7));
                    assert_eq!(context.keyspace_name, "tenant");
                    assert_eq!(context.max_execution_duration_ms, 20_000);
                    assert_eq!(
                        context
                            .resource_control_context
                            .as_ref()
                            .unwrap()
                            .resource_group_name,
                        "resolver-rg"
                    );
                    resolve_lock_count_captured.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));

        let mut lock = kvrpcpb::LockInfo::default();
        lock.key = vec![1];
        lock.primary_lock = vec![1];
        lock.lock_version = 1;
        lock.lock_ttl = 100; // not expired under MockPdClient's Timestamp::default()
        lock.txn_size = get_global_config().tikv_client.resolve_lock_lite_threshold;

        let ru_details = Arc::new(crate::RuDetails::new());
        let live_locks = resolve_locks_with_ru_details(
            vec![lock],
            Timestamp::default(),
            client,
            Keyspace::try_enable(7).unwrap(),
            Some("tenant"),
            None,
            Some("resolver-rg"),
            Some(resource_control),
            Some(ru_details.clone()),
        )
        .await
        .unwrap();

        assert!(live_locks.is_empty());
        assert_eq!(check_txn_status_count.load(Ordering::SeqCst), 1);
        assert_eq!(resolve_lock_count.load(Ordering::SeqCst), 1);
        assert_eq!(resource_control_calls.load(Ordering::SeqCst), 4);
        assert_eq!(ru_details.read_ru(), 14.0);
        assert_eq!(ru_details.write_ru(), 20.0);
        assert_eq!(ru_details.ru_wait_duration(), Duration::from_millis(10));
    }

    #[tokio::test]
    async fn source_expired_async_commit_lock_checks_secondaries_and_resolves_each_region_once() {
        let check_txn_status_count = Arc::new(AtomicUsize::new(0));
        let check_secondary_count = Arc::new(AtomicUsize::new(0));
        let resolve_lock_count = Arc::new(AtomicUsize::new(0));
        let start_ts = Timestamp {
            physical: 1,
            logical: 0,
            ..Default::default()
        }
        .version();

        let check_txn_status_count_captured = check_txn_status_count.clone();
        let check_secondary_count_captured = check_secondary_count.clone();
        let resolve_lock_count_captured = resolve_lock_count.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req
                    .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
                    .is_some()
                {
                    check_txn_status_count_captured.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        lock_ttl: 1,
                        lock_info: Some(kvrpcpb::LockInfo {
                            lock_version: start_ts,
                            primary_lock: vec![1],
                            secondaries: vec![vec![2]],
                            min_commit_ts: start_ts + 1,
                            use_async_commit: true,
                            ..Default::default()
                        }),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req
                    .downcast_ref::<kvrpcpb::CheckSecondaryLocksRequest>()
                    .is_some()
                {
                    check_secondary_count_captured.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::new(kvrpcpb::CheckSecondaryLocksResponse {
                        locks: vec![kvrpcpb::LockInfo {
                            key: vec![2],
                            lock_version: start_ts,
                            min_commit_ts: start_ts + 1,
                            use_async_commit: true,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.downcast_ref::<kvrpcpb::ResolveLockRequest>().is_some() {
                    resolve_lock_count_captured.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));
        client.set_timestamp(Timestamp {
            physical: 100,
            logical: 0,
            ..Default::default()
        });

        let lock = kvrpcpb::LockInfo {
            key: vec![1],
            primary_lock: vec![1],
            lock_version: start_ts,
            lock_ttl: 1,
            ..Default::default()
        };
        let second_encountered_lock = kvrpcpb::LockInfo {
            key: vec![2],
            primary_lock: vec![1],
            lock_version: start_ts,
            lock_ttl: 1,
            ..Default::default()
        };
        let live_locks = resolve_locks_with_context(
            vec![lock, second_encountered_lock],
            Timestamp::default(),
            client,
            Keyspace::Disable,
            None,
            ResolveLocksContext::default(),
        )
        .await
        .unwrap();

        assert!(live_locks.is_empty());
        assert_eq!(check_txn_status_count.load(Ordering::SeqCst), 1);
        assert_eq!(check_secondary_count.load(Ordering::SeqCst), 1);
        assert_eq!(resolve_lock_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn api_v2_async_commit_recovery_reencodes_decoded_secondary_keys() {
        let codec = crate::request::ApiV2Codec::new(KeyMode::Txn, 7).unwrap();
        let start_ts = Timestamp {
            physical: 1,
            logical: 0,
            ..Default::default()
        }
        .version();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request: &dyn Any| {
                if let Some(request) = request.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    assert_eq!(request.primary_key, codec.encode_key(b"primary"));
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        lock_ttl: 1,
                        lock_info: Some(kvrpcpb::LockInfo {
                            lock_version: start_ts,
                            primary_lock: codec.encode_key(b"primary"),
                            secondaries: vec![codec.encode_key(b"secondary")],
                            min_commit_ts: start_ts + 1,
                            use_async_commit: true,
                            ..Default::default()
                        }),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(request) = request.downcast_ref::<kvrpcpb::CheckSecondaryLocksRequest>()
                {
                    assert_eq!(request.keys, [codec.encode_key(b"secondary")]);
                    return Ok(Box::new(kvrpcpb::CheckSecondaryLocksResponse {
                        locks: vec![kvrpcpb::LockInfo {
                            key: codec.encode_key(b"secondary"),
                            lock_version: start_ts,
                            min_commit_ts: start_ts + 1,
                            use_async_commit: true,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(request) = request.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                    assert_eq!(
                        request.keys,
                        [codec.encode_key(b"secondary"), codec.encode_key(b"primary")]
                    );
                    assert_eq!(request.commit_version, start_ts + 1);
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", request.type_id());
            },
        )));
        client.set_timestamp(Timestamp {
            physical: 100,
            logical: 0,
            ..Default::default()
        });

        let live_locks = resolve_locks_with_context(
            vec![kvrpcpb::LockInfo {
                key: codec.encode_key(b"primary"),
                primary_lock: codec.encode_key(b"primary"),
                lock_version: start_ts,
                lock_ttl: 1,
                ..Default::default()
            }],
            Timestamp::default(),
            client,
            Keyspace::Enable { keyspace_id: 7 },
            Some("tenant"),
            ResolveLocksContext::default(),
        )
        .await
        .unwrap();

        assert!(live_locks.is_empty());
    }

    #[tokio::test]
    async fn source_read_async_commit_cleanup_resolves_recovered_secondaries_and_primary() {
        let cleanup_sent = Arc::new(tokio::sync::Notify::new());
        let cleanup_sent_by_hook = Arc::clone(&cleanup_sent);
        let start_ts = Timestamp {
            physical: 1,
            logical: 0,
            ..Default::default()
        }
        .version();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req
                    .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
                    .is_some()
                {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        lock_ttl: 1,
                        lock_info: Some(kvrpcpb::LockInfo {
                            lock_version: start_ts,
                            primary_lock: vec![1],
                            secondaries: vec![vec![2]],
                            min_commit_ts: start_ts + 1,
                            use_async_commit: true,
                            ..Default::default()
                        }),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req
                    .downcast_ref::<kvrpcpb::CheckSecondaryLocksRequest>()
                    .is_some()
                {
                    return Ok(Box::new(kvrpcpb::CheckSecondaryLocksResponse {
                        locks: vec![kvrpcpb::LockInfo {
                            key: vec![2],
                            lock_version: start_ts,
                            min_commit_ts: start_ts + 1,
                            use_async_commit: true,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                    assert_eq!(req.keys, [vec![2], vec![1]]);
                    assert!(!req.is_async);
                    cleanup_sent_by_hook.notify_one();
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));
        client.set_timestamp(Timestamp {
            physical: 100,
            logical: 0,
            ..Default::default()
        });
        let read_locks = ReadLockContext::default();
        let lock = kvrpcpb::LockInfo {
            key: vec![1],
            primary_lock: vec![1],
            lock_version: start_ts,
            lock_ttl: 1,
            ..Default::default()
        };

        assert!(resolve_locks_for_read_with_context(
            vec![lock],
            Timestamp::from_version(start_ts + 2),
            client,
            Keyspace::Disable,
            None,
            ResolveLocksContext::default(),
            &read_locks,
        )
        .await
        .unwrap()
        .is_empty());
        assert_eq!(read_locks.snapshot().1, [start_ts]);
        tokio::time::timeout(Duration::from_secs(1), cleanup_sent.notified())
            .await
            .expect("detached async-commit cleanup should resolve the whole transaction");
    }

    #[tokio::test]
    async fn source_shared_pessimistic_lock_uses_pessimistic_rollback_not_resolve_lock() {
        let rollback_count = Arc::new(AtomicUsize::new(0));
        let rollback_count_captured = rollback_count.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req
                    .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
                    .is_some()
                {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 2,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::PessimisticRollbackRequest>() {
                    rollback_count_captured.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(req.keys, vec![vec![2]]);
                    assert_eq!(req.start_version, 1);
                    assert_eq!(req.for_update_ts, u64::MAX);
                    return Ok(
                        Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>
                    );
                }
                assert!(req.downcast_ref::<kvrpcpb::ResolveLockRequest>().is_none());
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));
        let lock = kvrpcpb::LockInfo {
            key: vec![2],
            primary_lock: vec![1],
            lock_version: 1,
            lock_type: kvrpcpb::Op::SharedPessimisticLock as i32,
            ..Default::default()
        };

        assert!(resolve_locks_with_context(
            vec![lock],
            Timestamp::default(),
            client,
            Keyspace::Disable,
            None,
            ResolveLocksContext::default(),
        )
        .await
        .unwrap()
        .is_empty());
        assert_eq!(rollback_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn source_uncovered_pessimistic_region_resolve_rolls_back_region_once() {
        let status_count = Arc::new(AtomicUsize::new(0));
        let rollback_keys = Arc::new(StdMutex::new(Vec::new()));
        let statuses = status_count.clone();
        let rollbacks = rollback_keys.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request: &dyn Any| {
                if request.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    statuses.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::CheckTxnStatusResponse>::default() as Box<dyn Any>);
                }
                if let Some(request) = request.downcast_ref::<kvrpcpb::PessimisticRollbackRequest>()
                {
                    rollbacks.lock().unwrap().push(request.keys.clone());
                    return Ok(
                        Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>
                    );
                }
                panic!("unexpected request while region-resolving pessimistic locks");
            },
        )));
        client.set_timestamp(Timestamp {
            physical: 100,
            logical: 0,
            ..Default::default()
        });
        let mut context = ResolveLocksContext::default();
        context.pessimistic_region_resolve = true;
        let lock = |key| kvrpcpb::LockInfo {
            key: vec![key],
            primary_lock: vec![1],
            lock_version: 1,
            lock_type: kvrpcpb::Op::PessimisticLock as i32,
            ..Default::default()
        };

        assert!(resolve_locks_with_context(
            vec![lock(2), lock(3)],
            Timestamp::default(),
            client,
            Keyspace::Disable,
            None,
            context,
        )
        .await
        .unwrap()
        .is_empty());

        assert_eq!(status_count.load(Ordering::SeqCst), 1);
        assert_eq!(
            rollback_keys.lock().unwrap().as_slice(),
            &[Vec::<Vec<u8>>::new()]
        );
    }

    #[tokio::test]
    async fn source_uncovered_live_pessimistic_lock_is_not_rolled_back() {
        let rollback_count = Arc::new(AtomicUsize::new(0));
        let rollbacks = rollback_count.clone();
        let start_ts = Timestamp {
            physical: 99,
            logical: 0,
            ..Default::default()
        }
        .version();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request: &dyn Any| {
                if request.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        lock_ttl: 5_000,
                        lock_info: Some(kvrpcpb::LockInfo {
                            key: vec![1],
                            primary_lock: vec![1],
                            lock_version: start_ts,
                            lock_ttl: 5_000,
                            lock_type: kvrpcpb::Op::PessimisticLock as i32,
                            ..Default::default()
                        }),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if request.is::<kvrpcpb::PessimisticRollbackRequest>() {
                    rollbacks.fetch_add(1, Ordering::SeqCst);
                    return Ok(
                        Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>
                    );
                }
                panic!("unexpected request while checking a live pessimistic lock");
            },
        )));
        client.set_timestamp(Timestamp {
            physical: 100,
            logical: 0,
            ..Default::default()
        });
        let result = resolve_locks_with_context_result(
            vec![kvrpcpb::LockInfo {
                key: vec![2],
                primary_lock: vec![1],
                lock_version: start_ts,
                lock_ttl: 5_000,
                lock_type: kvrpcpb::Op::PessimisticLock as i32,
                ..Default::default()
            }],
            Timestamp::default(),
            client,
            Keyspace::Disable,
            None,
            ResolveLocksContext::default(),
        )
        .await
        .unwrap();

        assert_eq!(rollback_count.load(Ordering::SeqCst), 0);
        assert_eq!(result.live_locks.len(), 1);
        assert!(result.ms_before_expired > 0);
    }

    #[tokio::test]
    async fn source_uncovered_finalized_pessimistic_lock_is_rolled_back_and_removed() {
        let rollback_count = Arc::new(AtomicUsize::new(0));
        let rollbacks = rollback_count.clone();
        let start_ts = Timestamp {
            physical: 1,
            logical: 0,
            ..Default::default()
        }
        .version();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request: &dyn Any| {
                if request.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::<kvrpcpb::CheckTxnStatusResponse>::default() as Box<dyn Any>);
                }
                if request.is::<kvrpcpb::PessimisticRollbackRequest>() {
                    rollbacks.fetch_add(1, Ordering::SeqCst);
                    return Ok(
                        Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>
                    );
                }
                panic!("unexpected request while resolving a finalized pessimistic lock");
            },
        )));
        client.set_timestamp(Timestamp {
            physical: 100,
            logical: 0,
            ..Default::default()
        });
        let result = resolve_locks_with_context_result(
            vec![kvrpcpb::LockInfo {
                key: vec![2],
                primary_lock: vec![1],
                lock_version: start_ts,
                lock_ttl: 1,
                lock_type: kvrpcpb::Op::PessimisticLock as i32,
                ..Default::default()
            }],
            Timestamp::default(),
            client,
            Keyspace::Disable,
            None,
            ResolveLocksContext::default(),
        )
        .await
        .unwrap();

        assert_eq!(rollback_count.load(Ordering::SeqCst), 1);
        assert!(result.live_locks.is_empty());
        assert_eq!(result.ms_before_expired, 0);
    }

    #[tokio::test]
    async fn source_pessimistic_primary_mismatch_rolls_back_the_secondary() {
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req
                    .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
                    .is_some()
                {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        error: Some(Box::new(kvrpcpb::KeyError {
                            primary_mismatch: Some(kvrpcpb::PrimaryMismatch {
                                lock_info: Some(kvrpcpb::LockInfo::default()),
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req
                    .downcast_ref::<kvrpcpb::PessimisticRollbackRequest>()
                    .is_some()
                {
                    return Ok(
                        Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>
                    );
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));
        let lock = kvrpcpb::LockInfo {
            key: vec![2],
            primary_lock: vec![1],
            lock_version: 1,
            lock_type: kvrpcpb::Op::PessimisticLock as i32,
            ..Default::default()
        };

        assert!(resolve_locks_with_context(
            vec![lock],
            Timestamp::default(),
            client,
            Keyspace::Disable,
            None,
            ResolveLocksContext::default(),
        )
        .await
        .unwrap()
        .is_empty());
    }

    #[test]
    fn format_key_for_log_hex_encodes_the_prefix() {
        assert_eq!(format_key_for_log(b"hello"), "len=5, prefix=68656C6C6F");
    }

    #[test]
    fn format_key_for_log_truncates_the_prefix_to_16_bytes() {
        let key: Vec<u8> = (0u8..20).collect();
        assert_eq!(
            format_key_for_log(&key),
            "len=20, prefix=000102030405060708090A0B0C0D0E0F"
        );
    }
}

#[cfg(test)]
mod ownership_regressions {
    use super::*;
    use crate::mock::{MockKvClient, MockPdClient};
    use std::any::Any;

    #[rstest::rstest]
    #[case::region(false, false)]
    #[case::lite(false, true)]
    #[case::pessimistic(true, false)]
    #[tokio::test]
    async fn all_foreground_cleanup_paths_keep_the_exhausted_caller_budget(
        #[case] pessimistic: bool,
        #[case] lite: bool,
    ) {
        let attempts = Arc::new(AtomicUsize::new(0));
        let seen = attempts.clone();
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request| {
                if request.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: if pessimistic { 0 } else { 12 },
                        action: kvrpcpb::Action::LockNotExistDoNothing as i32,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                let region_error = (seen.fetch_add(1, Ordering::SeqCst) == 0).then(|| {
                    crate::proto::errorpb::Error {
                        not_leader: Some(Default::default()),
                        ..Default::default()
                    }
                });
                if pessimistic {
                    assert!(request.is::<kvrpcpb::PessimisticRollbackRequest>());
                    Ok(Box::new(kvrpcpb::PessimisticRollbackResponse {
                        region_error: region_error.map(Box::new),
                        ..Default::default()
                    }) as Box<dyn Any>)
                } else {
                    assert!(request.is::<kvrpcpb::ResolveLockRequest>());
                    Ok(Box::new(kvrpcpb::ResolveLockResponse {
                        region_error: region_error.map(Box::new),
                        ..Default::default()
                    }) as Box<dyn Any>)
                }
            },
        )));
        let mut budget = crate::retry::RetryBackoffer::new(Cancellation::default(), 1);
        budget
            .backoff(crate::retry::BO_REGION_MISS, "earlier status retry")
            .await
            .unwrap();
        let owner = Arc::new(Mutex::new(budget));
        let lock = kvrpcpb::LockInfo {
            key: vec![1],
            primary_lock: vec![2],
            lock_version: 10,
            txn_size: if lite { 1 } else { u64::MAX },
            lock_type: if pessimistic {
                kvrpcpb::Op::PessimisticLock as i32
            } else {
                kvrpcpb::Op::Put as i32
            },
            ..Default::default()
        };
        let result = resolve_locks_with_context_result(
            vec![lock],
            Timestamp::from_version(20),
            pd,
            Keyspace::Disable,
            None,
            ResolveLocksContext {
                retry_owner: Some(owner.clone()),
                ..Default::default()
            },
        )
        .await;
        assert!(
            result.is_err(),
            "caller budget reset: pessimistic={pessimistic}, lite={lite}, attempts={}",
            attempts.load(Ordering::SeqCst)
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert_eq!(owner.lock().await.total_backoff_times(), 1);
    }

    #[rstest::rstest]
    #[case::lite("lite")]
    #[case::region("region")]
    #[case::async_commit("async_commit")]
    #[tokio::test]
    async fn read_cleanup_admission_selects_retry_and_resource_ownership_together(
        #[case] kind: &str,
    ) {
        for admitted in [false, true] {
            let observed = Arc::new(StdMutex::new(Vec::new()));
            let seen = observed.clone();
            let (sent, received) = oneshot::channel();
            let sent = StdMutex::new(Some(sent));
            let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
                move |request| {
                    let request = request
                        .downcast_ref::<kvrpcpb::ResolveLockRequest>()
                        .unwrap();
                    let mut seen = seen.lock().unwrap();
                    seen.push((
                        request
                            .context
                            .as_ref()
                            .unwrap()
                            .resource_control_context
                            .as_ref()
                            .map(|c| c.resource_group_name.clone())
                            .unwrap_or_default(),
                        request.context.as_ref().unwrap().request_source.clone(),
                    ));
                    let first = seen.len() == 1;
                    if let Some(sent) = sent.lock().unwrap().take() {
                        let _ = sent.send(());
                    }
                    Ok(Box::new(kvrpcpb::ResolveLockResponse {
                        region_error: first
                            .then(|| crate::proto::errorpb::Error {
                                not_leader: Some(Default::default()),
                                ..Default::default()
                            })
                            .map(Box::new),
                        ..Default::default()
                    }) as Box<dyn Any>)
                },
            )));
            let mut budget = crate::retry::RetryBackoffer::new(Cancellation::default(), 1);
            budget
                .backoff(crate::retry::BO_REGION_MISS, "earlier read retry")
                .await
                .unwrap();
            let owner = Arc::new(Mutex::new(budget));
            let mut context = ResolveLocksContext {
                retry_owner: Some(owner.clone()),
                resource_group_name: Some("foreground".into()),
                request_source: "external_sql".into(),
                ..Default::default()
            };
            context.set_async_resolve_pool_size(usize::from(admitted));
            let lock = kvrpcpb::LockInfo {
                key: vec![1],
                primary_lock: vec![2],
                lock_version: 10,
                txn_size: u64::MAX,
                ..Default::default()
            };
            match kind {
                "lite" => {
                    schedule_read_lite_cleanup(
                        ReadLiteCleanup {
                            lock,
                            commit_version: 12,
                            keys: vec![vec![1]],
                        },
                        pd,
                        Keyspace::Disable,
                        None,
                        &context,
                    )
                    .await
                }
                "region" => {
                    let _ = schedule_read_lock_cleanup(
                        &lock,
                        12,
                        pd,
                        Keyspace::Disable,
                        None,
                        &context,
                    )
                    .await;
                }
                "async_commit" => {
                    let _ = schedule_read_async_commit_cleanup(
                        &lock,
                        12,
                        vec![vec![1]],
                        pd,
                        Keyspace::Disable,
                        None,
                        &context,
                    )
                    .await;
                }
                _ => unreachable!(),
            }
            received.await.unwrap();
            tokio::time::timeout(Duration::from_secs(1), async {
                while context.async_resolve_pool.active() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            context.close().await;
            let seen = observed.lock().unwrap();
            assert_eq!(
                &*seen,
                &if admitted {
                    vec![
                        (
                            String::new(),
                            if kind == "async_commit" {
                                String::new()
                            } else {
                                "external_sql".into()
                            }
                        );
                        2
                    ]
                } else {
                    vec![("foreground".to_owned(), "external_sql".into())]
                },
                "admitted={admitted}"
            );
            assert_eq!(owner.lock().await.total_backoff_times(), 1);
        }
    }

    #[tokio::test]
    async fn rejected_region_read_cleanup_propagates_its_error() {
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |request| {
                if request.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 12,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                assert!(request.is::<kvrpcpb::ResolveLockRequest>());
                Ok(Box::new(kvrpcpb::ResolveLockResponse {
                    error: Some(Box::new(kvrpcpb::KeyError {
                        abort: "cleanup failed".into(),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let mut context = ResolveLocksContext::default();
        context.set_async_resolve_pool_size(0);
        let result = resolve_locks_for_read_with_context(
            vec![kvrpcpb::LockInfo {
                key: vec![1],
                primary_lock: vec![2],
                lock_version: 10,
                txn_size: u64::MAX,
                ..Default::default()
            }],
            Timestamp::from_version(20),
            pd,
            Keyspace::Disable,
            None,
            context,
            &ReadLockContext::default(),
        )
        .await;
        assert!(
            result.is_err(),
            "rejected ordinary cleanup failure was hidden"
        );
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn grouped_cleanup_forks_the_caller_without_detaching_foreground_workers(
        #[values(false, true)] fail: bool,
        #[values(false, true)] admitted: bool,
    ) {
        let attempts = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
        let detached = Arc::new(AtomicUsize::new(0));
        let seen = attempts.clone();
        let scopes = detached.clone();
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request| {
                let request = request
                    .downcast_ref::<kvrpcpb::ResolveLockRequest>()
                    .unwrap();
                if crate::async_util::background_rpc_cancellation().is_some() {
                    scopes.fetch_add(1, Ordering::SeqCst);
                }
                let region = usize::from(request.keys[0][0] >= 10);
                let first = seen[region].fetch_add(1, Ordering::SeqCst) == 0;
                Ok(Box::new(kvrpcpb::ResolveLockResponse {
                    region_error: first
                        .then(|| crate::proto::errorpb::Error {
                            not_leader: Some(Default::default()),
                            ..Default::default()
                        })
                        .map(Box::new),
                    error: (fail && !first)
                        .then(|| kvrpcpb::KeyError {
                            abort: "cleanup failed".into(),
                            ..Default::default()
                        })
                        .map(Box::new),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let mut budget = crate::retry::RetryBackoffer::new(Cancellation::default(), 1000);
        budget
            .backoff(crate::retry::BO_REGION_MISS, "earlier retry")
            .await
            .unwrap();
        let owner = Arc::new(Mutex::new(budget));
        let pool =
            AsyncResolveTaskPool::new(Arc::new(Semaphore::new(if admitted { 2 } else { 0 })));
        let result = schedule_grouped_read_cleanup(
            vec![vec![1], vec![20]],
            vec![2],
            false,
            10,
            12,
            false,
            pd,
            Keyspace::Disable,
            None,
            String::new(),
            None,
            None,
            None,
            None,
            pool.clone(),
            OPTIMISTIC_BACKOFF,
            Some(owner.clone()),
            true,
            false,
            "resolve_async_commit_region",
            "async_resolve_async_commit_region_fallback",
        )
        .await;
        assert_eq!(result.is_err(), fail);
        pool.close().await;
        assert_eq!(attempts[0].load(Ordering::SeqCst), 2);
        assert_eq!(attempts[1].load(Ordering::SeqCst), 2);
        assert_eq!(detached.load(Ordering::SeqCst), 0);
        assert_eq!(owner.lock().await.total_backoff_times(), 2);
    }

    #[tokio::test]
    async fn secondary_lock_retry_honors_the_callers_exhausted_budget() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let seen = attempts.clone();
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request| {
                assert!(request.is::<kvrpcpb::CheckSecondaryLocksRequest>());
                let response = if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                    kvrpcpb::CheckSecondaryLocksResponse {
                        region_error: Some(Box::new(crate::proto::errorpb::Error {
                            region_not_found: Some(Default::default()),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }
                } else {
                    kvrpcpb::CheckSecondaryLocksResponse::default()
                };
                Ok(Box::new(response) as Box<dyn Any>)
            },
        )));
        let mut budget = crate::retry::RetryBackoffer::new(Cancellation::default(), 1);
        budget
            .backoff(crate::retry::BO_REGION_MISS, "earlier status retry")
            .await
            .unwrap();
        let owner = Arc::new(Mutex::new(budget));
        let context = ResolveLocksContext {
            retry_owner: Some(owner.clone()),
            ..Default::default()
        };
        let result = check_secondary_locks_with_retry(
            vec![vec![1]],
            10,
            pd,
            Keyspace::Disable,
            None,
            context,
        )
        .await;
        assert!(
            result.is_err(),
            "exhausted caller budget was ignored: {} RPCs, caller sleep {}ms",
            attempts.load(Ordering::SeqCst),
            owner.lock().await.total_sleep_ms()
        );
    }

    #[tokio::test]
    async fn secondary_workers_merge_retry_history_on_success_and_error() {
        for fail in [false, true] {
            let attempts = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
            let seen = attempts.clone();
            let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
                move |request| {
                    let request = request
                        .downcast_ref::<kvrpcpb::CheckSecondaryLocksRequest>()
                        .unwrap();
                    let region = usize::from(request.keys[0][0] >= 10);
                    let response = if seen[region].fetch_add(1, Ordering::SeqCst) == 0 {
                        kvrpcpb::CheckSecondaryLocksResponse {
                            region_error: Some(Box::new(crate::proto::errorpb::Error {
                                region_not_found: Some(Default::default()),
                                ..Default::default()
                            })),
                            ..Default::default()
                        }
                    } else if fail {
                        kvrpcpb::CheckSecondaryLocksResponse {
                            error: Some(Box::new(kvrpcpb::KeyError {
                                abort: "injected terminal error".into(),
                                ..Default::default()
                            })),
                            ..Default::default()
                        }
                    } else {
                        kvrpcpb::CheckSecondaryLocksResponse::default()
                    };
                    Ok(Box::new(response) as Box<dyn Any>)
                },
            )));
            let mut budget = crate::retry::RetryBackoffer::new(Cancellation::default(), 100);
            budget
                .backoff(crate::retry::BO_REGION_MISS, "earlier retry")
                .await
                .unwrap();
            let owner = Arc::new(Mutex::new(budget));
            let mut resolver = LockResolver::new(ResolveLocksContext {
                retry_owner: Some(owner.clone()),
                ..Default::default()
            });
            let result = resolver
                .check_all_secondaries(
                    pd,
                    Keyspace::Disable,
                    None,
                    if fail {
                        vec![vec![1]]
                    } else {
                        vec![vec![1], vec![20]]
                    },
                    10,
                )
                .await;
            assert_eq!(result.is_err(), fail);
            assert_eq!(attempts[0].load(Ordering::SeqCst), 2);
            assert_eq!(attempts[1].load(Ordering::SeqCst), if fail { 0 } else { 2 });
            let owner = owner.lock().await;
            assert_eq!(owner.times_by_type().get("regionMiss"), Some(&2));
            assert_eq!(owner.total_sleep_ms(), 4);
        }
    }

    #[tokio::test]
    async fn saturated_read_cleanup_retains_the_callers_scope() {
        let pool = AsyncResolveTaskPool::new(Arc::new(Semaphore::new(0)));
        let task = schedule_read_cleanup_task(
            pool,
            async {
                assert!(crate::async_util::background_rpc_cancellation().is_none());
            },
            "test_inline",
            "test_fallback",
        )
        .await;
        assert!(task.is_none());
    }

    #[tokio::test]
    async fn read_cleanup_and_nested_workers_keep_the_resolver_scope() {
        let pool = AsyncResolveTaskPool::new(Arc::new(Semaphore::new(2)));
        let child_pool = pool.clone();
        let (send, receive) = oneshot::channel();
        let task = schedule_read_cleanup_task(
            pool.clone(),
            async move {
                assert!(crate::async_util::background_rpc_cancellation().is_some());
                let child = child_pool
                    .try_spawn(
                        async move {
                            send.send(crate::async_util::background_rpc_cancellation().unwrap())
                                .ok();
                        },
                        "test_child",
                    )
                    .ok()
                    .unwrap();
                child.await.unwrap();
            },
            "test_parent",
            "test_fallback",
        )
        .await
        .unwrap();
        let cancellation = receive.await.unwrap();
        task.await.unwrap();
        assert!(!cancellation.is_cancelled());
        assert!(crate::async_util::background_rpc_cancellation().is_none());
        pool.close().await;
        assert!(cancellation.is_cancelled());
    }
}
