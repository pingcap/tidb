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
use crate::go::transport::sleep;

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
use crate::request::plan::handle_region_error_in;
use crate::request::plan::{invalidate_connection_for_error, is_grpc_error};
use crate::request::CollectSingle;
use crate::request::EncodeKeyspace;
use crate::request::KeyMode;
use crate::request::Keyspace;
use crate::request::Plan;
use crate::store::RegionStore;
use crate::timestamp::TimestampExt;
use crate::transaction::requests;
use crate::transaction::requests::new_check_secondary_locks_request;
use crate::transaction::requests::new_check_txn_status_request;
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
    ) -> std::result::Result<crate::go::Task<()>, F>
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
    ) -> std::result::Result<crate::go::Task<()>, F>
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
    ) -> std::result::Result<crate::go::Task<()>, B>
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
        Ok(crate::go::spawn(async move {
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
    statuses: HashMap<u64, Arc<TxnStatus>>,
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

#[cfg(test)]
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

#[cfg(test)]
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

/// client-go `txnExpireTime`: the shortest wait any live lock asked for.
#[derive(Default)]
struct TxnExpireTime {
    initialized: bool,
    txn_expire: i64,
}

impl TxnExpireTime {
    fn update(&mut self, lock_expire: i64) {
        let lock_expire = lock_expire.max(0);
        if !self.initialized {
            self.txn_expire = lock_expire;
            self.initialized = true;
            return;
        }
        if lock_expire < self.txn_expire {
            self.txn_expire = lock_expire;
        }
    }

    fn value(&self) -> i64 {
        if self.initialized {
            self.txn_expire
        } else {
            0
        }
    }
}

/// client-go `msBeforeTxnExpired.update(UntilExpired(...))`. A lock asking
/// for a positive wait is live: the caller backs off for it, as client-go's
/// callers back off only while the returned TTL is positive.
fn wait_for(
    ms_before_txn_expired: &mut TxnExpireTime,
    live_locks: &mut Vec<kvrpcpb::LockInfo>,
    ms_before_lock_expired: i64,
    l: kvrpcpb::LockInfo,
) {
    ms_before_txn_expired.update(ms_before_lock_expired);
    if ms_before_lock_expired > 0 {
        live_locks.push(l);
    }
}

/// client-go `batchLiteResolveTxn`: one transaction's lite locks, collected
/// during the status pass so it sends at most one ResolveLock request per
/// region instead of one per key.
struct BatchLiteResolveTxn {
    txn_status: Arc<TxnStatus>,
    first_lock: kvrpcpb::LockInfo,
    keys: Vec<Vec<u8>>,
    seen_keys: HashSet<Vec<u8>>,
}

/// client-go `LockResolver.resolveLocks`' call: its options and the regions
/// its `resolve` closure has cleaned.
struct ResolveLocksCall<'a, PdC> {
    lr: LockResolver,
    pd_client: Arc<PdC>,
    keyspace: Keyspace,
    keyspace_name: Option<&'a str>,
    caller_start_ts: u64,
    for_read: bool,
    lite: bool,
    pessimistic_region_resolve: bool,
    /// TxnID -> resolved regions (`cleanTxns`).
    clean_txns: HashMap<u64, HashSet<RegionVerId>>,
    /// TxnID -> regions whose pessimistic locks were rolled back.
    pessimistic_clean_txns: HashMap<u64, HashSet<RegionVerId>>,
}

/// client-go `LockResolver.resolveLocks`.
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
    let _ = crate::util::eval_failpoint_async("tryResolveLock", crate::util::FailpointValue).await;
    let mut ms_before_txn_expired = TxnExpireTime::default();
    if locks.is_empty() {
        return Ok(ResolveLocksResult::default());
    }
    stats::increment_lock_resolver_action("resolve");

    let mut call = ResolveLocksCall {
        caller_start_ts: timestamp.version(),
        for_read: read_lock_context.is_some(),
        lite: context.force_lite,
        pessimistic_region_resolve: context.pessimistic_region_resolve,
        lr: LockResolver::new(context),
        pd_client,
        keyspace,
        keyspace_name,
        clean_txns: HashMap::new(),
        pessimistic_clean_txns: HashMap::new(),
    };
    let mut can_ignore = Vec::new();
    let mut can_access = Vec::new();
    // The locks still alive: the ones the caller waits for.
    let mut live_locks = Vec::new();
    // TxnID -> locks that should use the lite ResolveLock path, in the order
    // first met.
    let mut batch_lite_resolve_txn_list: Vec<BatchLiteResolveTxn> = Vec::new();
    for l in locks {
        reject_shared_locks(std::slice::from_ref(&l))?;
        let (status, batch_lite_resolve) = call.resolve(&l).await?;
        if batch_lite_resolve {
            match batch_lite_resolve_txn_list
                .iter_mut()
                .find(|txn| txn.first_lock.lock_version == l.lock_version)
            {
                // Repeated lock errors must not produce duplicate keys in one
                // ResolveLock request, which can generate duplicate MVCC writes.
                Some(txn) => {
                    if txn.seen_keys.insert(l.key.clone()) {
                        txn.keys.push(l.key.clone());
                    }
                }
                None => batch_lite_resolve_txn_list.push(BatchLiteResolveTxn {
                    txn_status: Arc::clone(&status),
                    first_lock: l.clone(),
                    keys: vec![l.key.clone()],
                    seen_keys: HashSet::from([l.key.clone()]),
                }),
            }
        }
        if !call.for_read && status.ttl != 0 {
            stats::increment_lock_resolver_action("not_expired");
            wait_for(&mut ms_before_txn_expired, &mut live_locks, call.until_expired(&l, status.ttl), l);
            continue;
        }
        if status.action == kvrpcpb::Action::MinCommitTsPushed
            || status.is_rolled_back()
            || (status.is_committed() && status.commit_ts > call.caller_start_ts)
        {
            can_ignore.push(l.lock_version);
        } else if status.is_committed() && status.commit_ts <= call.caller_start_ts {
            can_access.push(l.lock_version);
        } else {
            stats::increment_lock_resolver_action("not_expired");
            wait_for(&mut ms_before_txn_expired, &mut live_locks, call.until_expired(&l, status.ttl), l);
        }
    }

    // Resolve all collected lite locks after the status pass. For reads this
    // cleanup may be scheduled in the async resolve pool; otherwise it is
    // resolved synchronously.
    for txn in batch_lite_resolve_txn_list {
        batch_lite_resolve_locks(
            &call.lr.ctx,
            call.pd_client.clone(),
            call.keyspace,
            call.keyspace_name,
            txn.first_lock,
            txn.keys,
            txn.txn_status,
            call.for_read,
        )
        .await?;
    }

    if ms_before_txn_expired.value() > 0 {
        stats::increment_lock_resolver_action("wait_expired");
    }
    // client-go `ClientHelper.ResolveLocksWithOpts`: the snapshot's
    // resolved and committed lock sets.
    if let Some(read_lock_context) = read_lock_context {
        for txn_id in &can_ignore {
            read_lock_context.add_resolved(*txn_id);
        }
        for txn_id in &can_access {
            read_lock_context.add_committed(*txn_id);
        }
    }
    Ok(ResolveLocksResult {
        live_locks,
        ms_before_expired: ms_before_txn_expired.value(),
        ignore_locks: can_ignore,
        access_locks: can_access,
    })
}

impl<PdC: PdClient> ResolveLocksCall<'_, PdC> {
    /// client-go `oracle.UntilExpired(l.TxnID, ttl, global)`.
    fn until_expired(&self, l: &kvrpcpb::LockInfo, ttl: u64) -> i64 {
        self.lr.ctx.shared.store_oracle.until_expired(l.lock_version, ttl)
    }

    /// client-go `resolveLocks`' `resolve` closure: the lock's transaction
    /// status, and whether the lock waits for the batched lite resolve.
    async fn resolve(&mut self, l: &kvrpcpb::LockInfo) -> Result<(Arc<TxnStatus>, bool)> {
        let mut force_sync_commit = false;
        loop {
            let status = self
                .lr
                .get_txn_status_from_lock(
                    OPTIMISTIC_BACKOFF,
                    l,
                    self.caller_start_ts,
                    force_sync_commit,
                    self.pd_client.clone(),
                    self.keyspace,
                    self.keyspace_name,
                )
                .await?;
            let ttl_expired = self.lr.ctx.shared.store_oracle.is_expired(l.lock_version, status.ttl);
            let expired_async_commit_locks = status
                .primary_lock
                .as_ref()
                .is_some_and(|primary| primary.use_async_commit)
                && !force_sync_commit
                && ttl_expired;
            if status.ttl != 0 && !expired_async_commit_locks {
                return Ok((status, false));
            }

            // If the lock is non-async-commit type:
            // - It is committed or rolled back, resolve lock accordingly.
            // - It does not expire, return TTL and backoff wait.
            // - It is regarded as an expired pessimistic lock, pessimistic rollback it.
            //
            // Else if the lock is an async-commit lock:
            // - It does not expire, return TTL and backoff wait.
            // - Otherwise, try to trigger the `resolveAsyncCommitLock` process to determine the status of
            //   corresponding async commit transaction.
            stats::increment_lock_resolver_action("expired");
            let exists = self.clean_txns.contains_key(&l.lock_version);
            self.clean_txns.entry(l.lock_version).or_default();
            if expired_async_commit_locks {
                // resolveAsyncCommitLock will resolve all locks of the transaction, so we needn't resolve
                // it again if it has been resolved once.
                if exists {
                    return Ok((status, false));
                }
                // status of async-commit transaction is determined by resolveAsyncCommitLock.
                match self
                    .resolve_async_commit_lock(l, &status, self.for_read)
                    .await?
                {
                    Some(status) => return Ok((status, false)),
                    // client-go `nonAsyncCommitLock`: resolve again, forcing sync commit.
                    None => {
                        force_sync_commit = true;
                        continue;
                    }
                }
            }
            if is_pessimistic_lock(l) {
                // pessimistic locks don't block read so it needn't be async.
                let mut no_regions = HashSet::new();
                let regions = if self.pessimistic_region_resolve {
                    self.pessimistic_clean_txns
                        .entry(l.lock_version)
                        .or_default()
                } else {
                    &mut no_regions
                };
                self.lr
                    .resolve_pessimistic_lock(
                        self.pd_client.clone(),
                        self.keyspace,
                        self.keyspace_name,
                        l,
                        self.pessimistic_region_resolve,
                        regions,
                    )
                    .await?;
            } else {
                if self.lite
                    || l.txn_size < get_global_config().tikv_client.resolve_lock_lite_threshold
                {
                    // Avoid sending one lite ResolveLock request per lock.
                    // Defer it so locks from the same transaction can be batched later.
                    return Ok((status, true));
                }
                let mut async_resolve = false;
                let mut result_required = true;
                if self.for_read {
                    result_required = false;
                    async_resolve = self.try_async_resolve_lock(l, &status);
                    if !async_resolve {
                        stats::increment_lock_resolver_action("read_async_resolve_fallback");
                    }
                }
                if !async_resolve {
                    let clean_regions = self.clean_txns.entry(l.lock_version).or_default();
                    resolve_lock(
                        &self.lr.ctx,
                        self.pd_client.clone(),
                        self.keyspace,
                        self.keyspace_name,
                        l,
                        &status,
                        self.lite,
                        result_required,
                        Some(clean_regions),
                    )
                    .await?;
                }
            }
            return Ok((status, false));
        }
    }

    /// client-go `asyncResolvePool.tryAsyncResolve` of
    /// `resolveLock(asyncBo, l, status, lite, false, {})` with
    /// `newAsyncResolveBackoffer`: whether the pool admitted it.
    fn try_async_resolve_lock(&self, l: &kvrpcpb::LockInfo, status: &Arc<TxnStatus>) -> bool {
        let context = self.lr.ctx.for_async_cleanup(true);
        let pd_client = self.pd_client.clone();
        let keyspace = self.keyspace;
        let keyspace_name = self.keyspace_name.map(ToOwned::to_owned);
        let (lock, status, lite) = (l.clone(), Arc::clone(status), self.lite);
        let pool = self.lr.ctx.shared.async_resolve_pool.clone();
        pool.try_spawn(
            async move {
                if let Err(error) = resolve_lock(
                    &context,
                    pd_client,
                    keyspace,
                    keyspace_name.as_deref(),
                    &lock,
                    &status,
                    lite,
                    false,
                    Some(&mut HashSet::new()),
                )
                .await
                {
                    log::info!(
                        lock:% = Lock::from(&lock),
                        commitTS = status.commit_ts,
                        error:% = error;
                        "failed to resolve lock asynchronously"
                    );
                }
            },
            "read_resolve",
        )
        .is_ok()
    }

    /// client-go `LockResolver.resolveAsyncCommitLock`: `None` is its
    /// `nonAsyncCommitLock` error.
    async fn resolve_async_commit_lock(
        &mut self,
        l: &kvrpcpb::LockInfo,
        status: &Arc<TxnStatus>,
        async_resolve_all: bool,
    ) -> Result<Option<Arc<TxnStatus>>> {
        stats::increment_lock_resolver_action("resolve_async_commit");
        let mut status = TxnStatus::clone(status);
        let primary_lock = status
            .primary_lock
            .clone()
            .expect("an async-commit status carries its primary lock");
        let to_resolve_keys = if status.is_status_determined() {
            // The determined status came from a decoded response: native
            // routing and request plans need the physical secondary keys.
            let mut keys = primary_lock
                .secondaries
                .into_iter()
                .map(|key| crate::Key::from(key).encode_keyspace(self.keyspace, KeyMode::Txn).into())
                .collect::<Vec<Vec<u8>>>();
            keys.push(l.primary_lock.clone());
            keys
        } else {
            // Only do checkAllSecondaries if the transaction status is undetermined.
            // The async commit transaction is regarded as committed if `resolveData.commitTS` is not 0,
            // otherwise it is regarded as rolled back. The transaction status should be determined if the
            // `checkAllSecondaries` finishes with no errors.
            let Ok(mut resolve_data) = check_all_secondaries(
                &self.lr.ctx,
                self.pd_client.clone(),
                self.keyspace,
                self.keyspace_name,
                l.lock_version,
                &primary_lock,
            )
            .await?
            else {
                return Ok(None);
            };
            resolve_data.keys.push(l.primary_lock.clone());
            status.commit_ts = resolve_data.commit_ts;
            let status = Arc::new(status.clone());
            if status.status_cacheable() {
                self.lr.ctx.save_resolved(l.lock_version, Arc::clone(&status)).await;
            }
            resolve_data.keys
        };
        let status = Arc::new(status);

        if crate::util::eval_failpoint_async("resolveAsyncCommitLockReturn", crate::util::FailpointValue)
            .await
            .ok()
            .flatten()
            .is_some()
        {
            return Ok(Some(status));
        }
        log::info!(
            startTS = l.lock_version,
            commitTS = status.commit_ts,
            TxnStatus:% = status;
            "resolve async commit locks"
        );
        let mut do_sync_resolve = false;
        if async_resolve_all {
            do_sync_resolve = try_async_resolve_async_resolve_data(
                &self.lr.ctx,
                self.pd_client.clone(),
                self.keyspace,
                self.keyspace_name,
                l,
                Arc::clone(&status),
                to_resolve_keys.clone(),
            );
            if !do_sync_resolve {
                stats::increment_lock_resolver_action("async_resolve_async_commit_fallback");
            }
        }
        if !do_sync_resolve {
            resolve_async_resolve_data(
                &self.lr.ctx,
                self.pd_client.clone(),
                self.keyspace,
                self.keyspace_name,
                l,
                Arc::clone(&status),
                to_resolve_keys,
            )
            .await?;
        }
        Ok(Some(status))
    }

}

/// client-go `lr.store.SendReq(bo, req, region, client.ReadTimeoutShort)`
/// for one resolver request to `store`'s region. A send failure or a region
/// error is handled and backed off as client-go's region request sender and
/// its caller do, and asks the caller to locate its keys again (`None`); a
/// key error comes back as the error.
async fn send_req<PdC: PdClient, R>(
    ctx: &ResolveLocksContext,
    pd_client: &Arc<PdC>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    request: R,
    store: RegionStore,
    backoff: &mut Backoff,
) -> Result<Option<R::Response>>
where
    R: crate::request::KvRequest,
    R::Response: crate::store::HasKeyErrors + crate::store::HasRegionErrors,
{
    let plan_builder = match crate::request::PlanBuilder::new(pd_client.clone(), keyspace, request)
        .keyspace_name_option(keyspace_name)
        .request_source(&ctx.request_source)
        .rpc_interceptor_option(ctx.rpc_interceptor.clone())
        .resource_group_option(ctx.resource_group_name.as_deref())
        .resource_control_option(ctx.resource_control.clone())
        .ru_details_option(ctx.ru_details.clone())
        .max_execution_duration(LOCK_RESOLVER_MAX_WRITE_EXECUTION_DURATION)
        .single_region_with_store(store.clone())
        .await
    {
        Ok(plan_builder) => plan_builder,
        Err(Error::LeaderNotFound { region }) => {
            pd_client.invalidate_region_cache(region.clone()).await;
            backoff_resolve_lock(
                &ctx.retry_owner,
                backoff,
                crate::retry::BO_REGION_SCHEDULING,
                Error::LeaderNotFound { region },
            )
            .await?;
            return Ok(None);
        }
        Err(err) => return Err(err),
    };
    match plan_builder.extract_error().plan().execute().await {
        Ok(response) => Ok(Some(response)),
        Err(Error::ExtractedErrors(mut errors)) => match errors.pop() {
            Some(Error::RegionError(e)) => {
                use crate::request::plan::RegionErrorRetry;
                let action = match handle_region_error_in(
                    pd_client.clone(),
                    *e.clone(),
                    store,
                    keyspace.response_codec(KeyMode::Txn),
                )
                .await
                {
                    Ok(action) => action,
                    // The sender hands the region error back (a region not
                    // found, a key not in region): client-go's caller backs
                    // off BoRegionMiss and locates its keys again.
                    Err(Error::RegionError(e)) => {
                        backoff_resolve_lock(
                            &ctx.retry_owner,
                            backoff,
                            crate::retry::BO_REGION_MISS,
                            Error::RegionError(e),
                        )
                        .await?;
                        return Ok(None);
                    }
                    Err(error) => return Err(error),
                };
                match action {
                    RegionErrorRetry::Immediate => {
                        if ctx.retry_owner.is_none() && backoff.next_delay_duration().is_none() {
                            return Err(Error::RegionError(e));
                        }
                        tokio::task::yield_now().await;
                    }
                    RegionErrorRetry::Backoff(config)
                    | RegionErrorRetry::BackoffPreservingRegionError(config) => {
                        backoff_resolve_lock(&ctx.retry_owner, backoff, config, Error::RegionError(e))
                            .await?;
                    }
                    RegionErrorRetry::TerminalAfterBackoff(config) => {
                        let terminal = Error::RegionError(e.clone());
                        backoff_resolve_lock(&ctx.retry_owner, backoff, config, Error::RegionError(e))
                            .await?;
                        return Err(terminal);
                    }
                }
                Ok(None)
            }
            Some(error) => Err(error),
            None => unreachable!(),
        },
        Err(e) if is_grpc_error(&e) => {
            pd_client
                .invalidate_region_cache(store.region_with_leader.ver_id())
                .await;
            invalidate_connection_for_error(
                pd_client.as_ref(),
                &e,
                store.region_with_leader.get_store_id().ok(),
            )
            .await;
            backoff_resolve_lock(&ctx.retry_owner, backoff, crate::retry::BO_TIKV_RPC, e).await?;
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

/// client-go `RegionCache.GroupKeysByRegion`: keys by their current region,
/// in the order their regions were first met.
async fn group_keys_by_region<PdC: PdClient>(
    pd_client: &Arc<PdC>,
    keys: &[Vec<u8>],
) -> Result<Vec<(RegionStore, Vec<Vec<u8>>)>> {
    let mut groups: Vec<(RegionStore, Vec<Vec<u8>>)> = Vec::new();
    for key in keys {
        let store = pd_client.clone().store_for_key(&key.clone().into()).await?;
        let region = store.region_with_leader.ver_id();
        match groups
            .iter_mut()
            .find(|(group, _)| group.region_with_leader.ver_id() == region)
        {
            Some((_, group_keys)) => group_keys.push(key.clone()),
            None => groups.push((store, vec![key.clone()])),
        }
    }
    Ok(groups)
}

/// client-go `LockResolver.resolveLock`: one lock, by key when lite, else
/// its whole region once per transaction (`cleanRegions`).
#[allow(clippy::too_many_arguments)]
async fn resolve_lock<PdC: PdClient>(
    ctx: &ResolveLocksContext,
    pd_client: Arc<PdC>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    l: &kvrpcpb::LockInfo,
    status: &TxnStatus,
    lite: bool,
    result_required: bool,
    mut clean_regions: Option<&mut HashSet<RegionVerId>>,
) -> Result<()> {
    let _ = crate::util::eval_failpoint_async("resolveLock", crate::util::FailpointValue).await;
    stats::increment_lock_resolver_action("query_resolve_locks");
    let resolve_lite =
        lite || l.txn_size < get_global_config().tikv_client.resolve_lock_lite_threshold;
    // The lock has been resolved by getTxnStatusFromLock.
    if resolve_lite && l.key == l.primary_lock {
        return Ok(());
    }
    let mut backoff = OPTIMISTIC_BACKOFF;
    loop {
        let store = pd_client.clone().store_for_key(&l.key.clone().into()).await?;
        let region = store.region_with_leader.ver_id();
        if clean_regions
            .as_ref()
            .is_some_and(|clean_regions| clean_regions.contains(&region))
        {
            return Ok(());
        }
        let mut request =
            requests::new_resolve_lock_request(l.lock_version, status.commit_ts, l.is_txn_file);
        if resolve_lite {
            // Only resolve specified keys when it is a small transaction,
            // prevent from scanning the whole region in this case.
            stats::increment_lock_resolver_action("query_resolve_lock_lite");
            request.keys = vec![l.key.clone()];
        } else if !result_required && NEXT_GEN {
            request.is_async = true;
        }
        match send_req(ctx, &pd_client, keyspace, keyspace_name, request, store, &mut backoff).await {
            Ok(None) => continue,
            Ok(Some(_)) => {}
            Err(Error::KeyError(key_err)) => {
                // Keyspace is not truncated here because we need full key info for logging.
                log::error!(
                    error:% = format!(
                        "unexpected resolve err: {}, lock: {}",
                        crate::error::protobuf_text(key_err.as_ref()),
                        Lock::from(l),
                    ),
                    debugInfo:% = crate::error::extract_debug_info_string(&key_err);
                    "resolveLock error"
                );
                return Err(Error::KeyError(key_err));
            }
            Err(e) => return Err(e),
        }
        if !resolve_lite {
            if let Some(clean_regions) = clean_regions.as_mut() {
                clean_regions.insert(region);
            }
        }
        return Ok(());
    }
}

/// client-go `LockResolver.resolveRegionLocks`: resolveLock for `keys`, all
/// in `store`'s region, at once; a region error regroups them.
#[allow(clippy::too_many_arguments)]
fn resolve_region_locks<'a, PdC: PdClient>(
    ctx: &'a ResolveLocksContext,
    pd_client: Arc<PdC>,
    keyspace: Keyspace,
    keyspace_name: Option<&'a str>,
    l: &'a kvrpcpb::LockInfo,
    store: RegionStore,
    keys: Vec<Vec<u8>>,
    status: &'a TxnStatus,
    backoff: &'a mut Backoff,
) -> futures::future::BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        let mut request =
            requests::new_resolve_lock_request(l.lock_version, status.commit_ts, l.is_txn_file);
        request.keys = keys.clone();
        match send_req(ctx, &pd_client, keyspace, keyspace_name, request, store, backoff).await {
            Ok(Some(_)) => Ok(()),
            // Regroup locks. Recursion ends when the resolve request succeeds
            // or the backoffer reaches its limit.
            Ok(None) => {
                for (store, keys) in group_keys_by_region(&pd_client, &keys).await? {
                    resolve_region_locks(
                        ctx,
                        pd_client.clone(),
                        keyspace,
                        keyspace_name,
                        l,
                        store,
                        keys,
                        status,
                        backoff,
                    )
                    .await?;
                }
                Ok(())
            }
            Err(Error::KeyError(key_err)) => {
                log::error!(
                    error:% = format!(
                        "unexpected resolve err: {}, lock: {}",
                        crate::error::protobuf_text(key_err.as_ref()),
                        Lock::from(l),
                    ),
                    debugInfo:% = crate::error::extract_debug_info_string(&key_err);
                    "resolveLock error"
                );
                Err(Error::KeyError(key_err))
            }
            Err(e) => Err(e),
        }
    })
}

/// client-go `batchLiteResolveLocks`' `inplaceOrScheduleAsync`: a read's
/// cleanup goes to the async resolve pool with `newAsyncResolveBackoffer`,
/// else runs in place; a read never returns the cleanup's error.
async fn inplace_or_schedule_async<F, B>(ctx: &ResolveLocksContext, for_read: bool, f: B) -> Result<()>
where
    F: Future<Output = Result<()>> + Send + 'static,
    B: FnOnce(ResolveLocksContext) -> F + Send + 'static,
{
    if !for_read {
        return f(ctx.clone()).await;
    }
    let _ = schedule_read_cleanup_with_policy(
        ctx.clone(),
        true,
        f,
        "read_resolve",
        "read_async_resolve_fallback",
    )
    .await;
    Ok(())
}

/// client-go `LockResolver.batchLiteResolveLocks`: small-transaction locks
/// whose primary status is checked; `keys` all belong to `l`'s transaction.
#[allow(clippy::too_many_arguments)]
async fn batch_lite_resolve_locks<PdC: PdClient>(
    ctx: &ResolveLocksContext,
    pd_client: Arc<PdC>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    l: kvrpcpb::LockInfo,
    keys: Vec<Vec<u8>>,
    status: Arc<TxnStatus>,
    for_read: bool,
) -> Result<()> {
    let keyspace_name = keyspace_name.map(ToOwned::to_owned);
    if keys.len() == 1 {
        debug_assert_eq!(
            l.key, keys[0],
            "the only key in keys should be the same as l.Key"
        );
        return inplace_or_schedule_async(ctx, for_read, move |ctx| async move {
            resolve_lock(
                &ctx,
                pd_client,
                keyspace,
                keyspace_name.as_deref(),
                &l,
                &status,
                true,
                true,
                None,
            )
            .await
            .inspect_err(|error| log_batch_lite_resolve_error(&l, &keys, &status, for_read, error))
        })
        .await;
    }
    inplace_or_schedule_async(ctx, for_read, move |ctx| async move {
        let regions = group_keys_by_region(&pd_client, &keys)
            .await
            .inspect_err(|error| log_batch_lite_resolve_error(&l, &keys, &status, for_read, error))?;
        // Multiple lite keys are resolved with exact key lists per region. This
        // avoids one RPC per key while still avoiding a whole-region resolve scan.
        for (store, region_keys) in regions {
            let (pd_client, keyspace_name, l, status) =
                (pd_client.clone(), keyspace_name.clone(), l.clone(), Arc::clone(&status));
            inplace_or_schedule_async(&ctx, for_read, move |ctx| async move {
                stats::increment_lock_resolver_action("query_resolve_lock_lite");
                let mut backoff = OPTIMISTIC_BACKOFF;
                resolve_region_locks(
                    &ctx,
                    pd_client,
                    keyspace,
                    keyspace_name.as_deref(),
                    &l,
                    store,
                    region_keys.clone(),
                    &status,
                    &mut backoff,
                )
                .await
                .inspect_err(|error| {
                    log_batch_lite_resolve_error(&l, &region_keys, &status, for_read, error)
                })
            })
            .await?;
        }
        Ok(())
    })
    .await
}

fn log_batch_lite_resolve_error(
    l: &kvrpcpb::LockInfo,
    keys: &[Vec<u8>],
    status: &TxnStatus,
    for_read: bool,
    error: &Error,
) {
    let keys = keys
        .iter()
        .map(|key| crate::redact::key(key))
        .collect::<Vec<_>>();
    log::info!(
        lock:% = Lock::from(l),
        keys:? = keys,
        commitTS = status.commit_ts,
        forRead = for_read,
        error:% = error;
        "failed to batch resolve lock lite"
    );
}

/// client-go `asyncResolveData`: what the regions of an async-commit
/// transaction contribute while its secondaries are checked.
#[derive(Debug, Default)]
pub(crate) struct AsyncResolveData {
    /// If any key has been committed (`missing_lock`), the commit ts; then
    /// all locks are committed at it. Otherwise the max min commit ts of every
    /// lock, which is the commit ts to use.
    pub(crate) commit_ts: u64,
    /// The physical keys still locked, to be resolved.
    pub(crate) keys: Vec<Vec<u8>>,
    pub(crate) missing_lock: bool,
}

/// client-go `nonAsyncCommitLock`: CheckSecondaryLocks met a lock that is not
/// an async-commit one.
#[derive(Debug)]
pub(crate) struct NonAsyncCommitLock;

/// An error of `checkSecondaries`: client-go's `nonAsyncCommitLock` or any
/// other.
enum CheckSecondariesError {
    NonAsyncCommitLock,
    Other(Error),
}

impl From<Error> for CheckSecondariesError {
    fn from(error: Error) -> Self {
        CheckSecondariesError::Other(error)
    }
}

impl AsyncResolveData {
    /// client-go `asyncResolveData.addKeys`: one CheckSecondaryLocks answer
    /// for `expected` keys. Fewer locks than keys means a lock is missing:
    /// the transaction was committed (at `commit_ts`) or rolled back.
    fn add_keys(
        &mut self,
        locks: Vec<kvrpcpb::LockInfo>,
        expected: usize,
        start_ts: u64,
        commit_ts: u64,
        keyspace: Keyspace,
    ) -> std::result::Result<(), CheckSecondariesError> {
        // Check locks to see if any have been committed or rolled back.
        if locks.len() < expected {
            // A lock is missing - the transaction must either have been rolled back or committed.
            if !self.missing_lock {
                // commitTS == 0 => lock has been rolled back.
                if commit_ts != 0 && commit_ts < self.commit_ts {
                    return Err(Error::StringError(format!(
                        "commit TS must be greater or equal to min commit TS: commit ts: {}, min commit ts: {}",
                        commit_ts, self.commit_ts
                    ))
                    .into());
                }
                self.commit_ts = commit_ts;
            }
            self.missing_lock = true;
            if self.commit_ts != commit_ts {
                return Err(Error::StringError(format!(
                    "commit TS mismatch in async commit recovery: {} and {}",
                    self.commit_ts, commit_ts
                ))
                .into());
            }
            // We do not need to resolve the remaining locks because TiKV will have resolved them as appropriate.
            return Ok(());
        }
        // Save all locks to be resolved.
        for lock_info in locks {
            if lock_info.lock_version != start_ts {
                let error = format!(
                    "unexpected timestamp, expected: {}, found: {}",
                    start_ts, lock_info.lock_version
                );
                return Err(Error::StringError(error).into());
            }
            if !lock_info.use_async_commit {
                return Err(CheckSecondariesError::NonAsyncCommitLock);
            }
            if !self.missing_lock && lock_info.min_commit_ts > self.commit_ts {
                self.commit_ts = lock_info.min_commit_ts;
            }
            // The response's keys are logical; requests need physical keys.
            self.keys.push(
                crate::Key::from(lock_info.key)
                    .encode_keyspace(keyspace, KeyMode::Txn)
                    .into(),
            );
        }
        Ok(())
    }
}

/// client-go `LockResolver.checkSecondaries`: CheckSecondaryLocks for
/// `cur_keys`, all in `store`'s region; a region error regroups them.
#[allow(clippy::too_many_arguments)]
fn check_secondaries<'a, PdC: PdClient>(
    ctx: &'a ResolveLocksContext,
    pd_client: Arc<PdC>,
    keyspace: Keyspace,
    keyspace_name: Option<&'a str>,
    txn_id: u64,
    cur_keys: Vec<Vec<u8>>,
    store: RegionStore,
    shared: &'a StdMutex<AsyncResolveData>,
    backoff: &'a mut Backoff,
) -> futures::future::BoxFuture<'a, std::result::Result<(), CheckSecondariesError>> {
    Box::pin(async move {
        stats::increment_lock_resolver_action("query_check_secondary_locks");
        let request = new_check_secondary_locks_request(cur_keys.clone(), txn_id);
        match send_req(ctx, &pd_client, keyspace, keyspace_name, request, store, backoff).await? {
            Some(response) => {
                // The logger may park this goroutine, so it runs outside
                // the lock the other regions' workers block their threads on.
                let lock_missing = response.locks.len() < cur_keys.len();
                if lock_missing {
                    log::info!(
                        "commit ts" = response.commit_ts,
                        "start ts" = txn_id;
                        "addKeys: lock has been committed or rolled back"
                    );
                }
                let added = shared.lock().unwrap().add_keys(
                    response.locks,
                    cur_keys.len(),
                    txn_id,
                    response.commit_ts,
                    keyspace,
                );
                if let (false, Err(CheckSecondariesError::Other(error))) = (lock_missing, &added) {
                    log::error!(error:% = error; "addLocks error");
                }
                added
            }
            // If regions have changed, then we might need to regroup the keys. Since this should be rare and for the sake
            // of simplicity, we will resolve regions sequentially.
            None => {
                for (store, keys) in group_keys_by_region(&pd_client, &cur_keys).await? {
                    // Recursion will terminate because the resolve request succeeds or the Backoffer reaches its limit.
                    check_secondaries(
                        ctx,
                        pd_client.clone(),
                        keyspace,
                        keyspace_name,
                        txn_id,
                        keys,
                        store,
                        shared,
                        backoff,
                    )
                    .await?;
                }
                Ok(())
            }
        }
    })
}

/// client-go `LockResolver.checkAllSecondaries`: the secondaries of an
/// async-commit transaction, one forked backoffer per region, on the async
/// resolve pool or in place; the first error returns.
async fn check_all_secondaries<PdC: PdClient>(
    ctx: &ResolveLocksContext,
    pd_client: Arc<PdC>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    txn_id: u64,
    primary_lock: &kvrpcpb::LockInfo,
) -> Result<std::result::Result<AsyncResolveData, NonAsyncCommitLock>> {
    // CheckTxnStatus responses have already been decoded to logical API
    // V2 keys. The native region cache and request plans take physical keys.
    let secondaries = primary_lock
        .secondaries
        .iter()
        .map(|key| {
            crate::Key::from(key.clone())
                .encode_keyspace(keyspace, KeyMode::Txn)
                .into()
        })
        .collect::<Vec<Vec<u8>>>();
    let regions = group_keys_by_region(&pd_client, &secondaries).await?;
    let shared = Arc::new(StdMutex::new(AsyncResolveData {
        commit_ts: primary_lock.min_commit_ts,
        ..Default::default()
    }));
    let mut cancellations = RetryForkCancellations::default();
    let last_forked = Arc::new(StdMutex::new(None::<crate::retry::RetryBackoffer>));
    let (err_tx, mut err_rx) = tokio::sync::mpsc::unbounded_channel();
    let region_count = regions.len();
    let keyspace_name = keyspace_name.map(ToOwned::to_owned);
    for (store, cur_keys) in regions {
        let mut check_ctx = ctx.clone();
        if let Some(owner) = &ctx.retry_owner {
            let (child, cancellation) = owner.lock().await.fork();
            cancellations.0.push(cancellation);
            check_ctx.retry_owner = Some(Arc::new(Mutex::new(child)));
        }
        let (pd_client, keyspace_name, shared, last_forked, err_tx) = (
            pd_client.clone(),
            keyspace_name.clone(),
            Arc::clone(&shared),
            Arc::clone(&last_forked),
            err_tx.clone(),
        );
        let resolve_fn = async move {
            let mut backoff = OPTIMISTIC_BACKOFF;
            let e = check_secondaries(
                &check_ctx,
                pd_client,
                keyspace,
                keyspace_name.as_deref(),
                txn_id,
                cur_keys,
                store,
                &shared,
                &mut backoff,
            )
            .await;
            if let Some(child) = &check_ctx.retry_owner {
                *last_forked.lock().unwrap() = Some(child.lock().await.clone());
            }
            let _ = err_tx.send(e);
        };
        if let Err(resolve_fn) = ctx
            .shared
            .async_resolve_pool
            .try_spawn(resolve_fn, "check_secondaries")
        {
            stats::increment_lock_resolver_action("async_check_secondaries_fallback");
            resolve_fn.await;
        }
    }
    drop(err_tx);

    let update_using_forked = || async {
        if let Some(parent) = &ctx.retry_owner {
            let last_forked = last_forked.lock().unwrap().take();
            if let Some(last_forked) = last_forked {
                parent.lock().await.update_using_forked(&last_forked);
            }
        }
    };
    for _ in 0..region_count {
        match err_rx.recv().await {
            Some(Ok(())) => {}
            Some(Err(e)) => {
                update_using_forked().await;
                return match e {
                    CheckSecondariesError::NonAsyncCommitLock => Ok(Err(NonAsyncCommitLock)),
                    CheckSecondariesError::Other(error) => Err(error),
                };
            }
            None => {
                update_using_forked().await;
                return Err(Error::StringError(
                    "check-secondary resolver task was cancelled".to_owned(),
                ));
            }
        }
    }
    update_using_forked().await;
    let data = std::mem::take(&mut *shared.lock().unwrap());
    Ok(Ok(data))
}

/// client-go `resolveAsyncCommitLock`'s `asyncResolvePool.tryAsyncResolve`
/// of `resolveAsyncResolveData` on `retry.NewBackoffer(lr.asyncResolveCtx,
/// asyncResolveLockMaxBackoff)` (no request source): whether the pool admitted
/// it.
fn try_async_resolve_async_resolve_data<PdC: PdClient>(
    ctx: &ResolveLocksContext,
    pd_client: Arc<PdC>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    l: &kvrpcpb::LockInfo,
    status: Arc<TxnStatus>,
    keys: Vec<Vec<u8>>,
) -> bool {
    let async_ctx = ctx.for_async_cleanup(false);
    let (keyspace_name, lock) = (keyspace_name.map(ToOwned::to_owned), l.clone());
    ctx.shared.async_resolve_pool
        .try_spawn(
            async move {
                if let Err(error) = resolve_async_resolve_data(
                    &async_ctx,
                    pd_client,
                    keyspace,
                    keyspace_name.as_deref(),
                    &lock,
                    Arc::clone(&status),
                    keys,
                )
                .await
                {
                    log::info!(
                        startTS = lock.lock_version,
                        commitTS = status.commit_ts,
                        error:% = error;
                        "failed to resolve async-commit locks asynchronously"
                    );
                }
            },
            "resolve_async_commit",
        )
        .is_ok()
}

/// client-go `LockResolver.resolveAsyncResolveData`: every key of an
/// async-commit transaction, one forked backoffer per region, on the async
/// resolve pool or in place.
#[allow(clippy::too_many_arguments)]
async fn resolve_async_resolve_data<PdC: PdClient>(
    ctx: &ResolveLocksContext,
    pd_client: Arc<PdC>,
    keyspace: Keyspace,
    keyspace_name: Option<&str>,
    l: &kvrpcpb::LockInfo,
    status: Arc<TxnStatus>,
    keys: Vec<Vec<u8>>,
) -> Result<()> {
    let _ = crate::util::eval_failpoint_async("resolveAsyncResolveData", crate::util::FailpointValue).await;
    let keys_by_region = group_keys_by_region(&pd_client, &keys).await?;
    let mut results = Vec::with_capacity(keys_by_region.len());
    let mut cancellations = RetryForkCancellations::default();
    let last_forked = Arc::new(StdMutex::new(None::<crate::retry::RetryBackoffer>));
    let keyspace_name = keyspace_name.map(ToOwned::to_owned);
    // Resolve every lock in the transaction.
    for (store, region_keys) in keys_by_region {
        let mut resolve_ctx = ctx.clone();
        if let Some(owner) = &ctx.retry_owner {
            let (child, cancellation) = owner.lock().await.fork();
            cancellations.0.push(cancellation);
            resolve_ctx.retry_owner = Some(Arc::new(Mutex::new(child)));
        }
        let (pd_client, keyspace_name, l, status) =
            (pd_client.clone(), keyspace_name.clone(), l.clone(), Arc::clone(&status));
        let last_forked = Arc::clone(&last_forked);
        let (result_tx, result_rx) = oneshot::channel();
        let resolve_fn = async move {
            let mut backoff = OPTIMISTIC_BACKOFF;
            let result = resolve_region_locks(
                &resolve_ctx,
                pd_client,
                keyspace,
                keyspace_name.as_deref(),
                &l,
                store,
                region_keys,
                &status,
                &mut backoff,
            )
            .await;
            if let Some(child) = &resolve_ctx.retry_owner {
                *last_forked.lock().unwrap() = Some(child.lock().await.clone());
            }
            let _ = result_tx.send(result);
        };
        if let Err(resolve_fn) = ctx
            .shared
            .async_resolve_pool
            .try_spawn(resolve_fn, "resolve_async_commit_region")
        {
            stats::increment_lock_resolver_action("async_resolve_async_commit_region_fallback");
            resolve_fn.await;
        }
        results.push(result_rx);
    }

    let mut errs = Vec::new();
    for result in results {
        match result.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => errs.push(error.to_string()),
            Err(_) => errs.push("async resolver task was cancelled".to_owned()),
        }
    }
    if let Some(parent) = &ctx.retry_owner {
        let last_forked = last_forked.lock().unwrap().take();
        if let Some(last_forked) = last_forked {
            parent.lock().await.update_using_forked(&last_forked);
        }
    }
    if errs.is_empty() {
        Ok(())
    } else {
        Err(Error::StringError(format!(
            "async commit recovery (sending ResolveLock) finished with errors: {errs:?}"
        )))
    }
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
    let pool = context.shared.async_resolve_pool.clone();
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
) -> Option<crate::go::Task<()>>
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
#[allow(clippy::too_many_arguments)]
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
    _backoff: Backoff,
) -> Result<RegionVerId> {
    let ctx = ResolveLocksContext {
        rpc_interceptor,
        resource_group_name: resource_group_name.map(ToOwned::to_owned),
        resource_control,
        ru_details,
        ..Default::default()
    };
    let lock = kvrpcpb::LockInfo {
        key: key.clone(),
        lock_version: start_version,
        txn_size,
        is_txn_file,
        ..Default::default()
    };
    let status = TxnStatus {
        commit_ts: commit_version,
        ..Default::default()
    };
    let mut clean_regions = HashSet::new();
    resolve_lock(
        &ctx,
        pd_client.clone(),
        keyspace,
        keyspace_name,
        &lock,
        &status,
        force_lite,
        true,
        Some(&mut clean_regions),
    )
    .await?;
    match clean_regions.into_iter().next() {
        Some(region) => Ok(region),
        None => Ok(pd_client.store_for_key(&key.clone().into()).await?.region_with_leader.ver_id()),
    }
}

/// client-go `LockResolver`'s store-wide state: one pointer every context a
/// store hands out shares, so copying a context for a snapshot or a request
/// touches one reference count, not one per member.
#[derive(Clone)]
struct LockResolverShared {
    // Record the status of each transaction.
    resolved: Arc<Mutex<ResolvedStatusCache>>,
    resolving: Arc<StdMutex<ResolvingLocks>>,
    clean_regions: Arc<RwLock<HashMap<u64, HashSet<RegionVerId>>>>,
    async_resolve_pool: AsyncResolveTaskPool,
    /// client-go `lr.store.GetOracle()`: the store's oracle.
    store_oracle: crate::oracle::StoreOracle,
}

#[derive(Clone)]
pub struct ResolveLocksContext {
    shared: Arc<LockResolverShared>,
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
}

impl Default for ResolveLocksContext {
    fn default() -> Self {
        Self {
            shared: Arc::new(LockResolverShared {
                resolved: Arc::new(Mutex::new(ResolvedStatusCache::default())),
                resolving: Arc::new(StdMutex::new(ResolvingLocks::default())),
                clean_regions: Arc::new(RwLock::new(HashMap::new())),
                async_resolve_pool: AsyncResolveTaskPool::new(ASYNC_READ_RESOLVE_LOCKS.clone()),
                store_oracle: crate::oracle::StoreOracle::default(),
            }),
            rpc_interceptor: None,
            resource_group_name: None,
            resource_control: None,
            ru_details: None,
            request_source: String::new(),
            trace_context: crate::trace::current_trace_context(),
            pessimistic_region_resolve: false,
            force_lite: false,
            retry_owner: None,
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
    /// client-go `lr.store.GetOracle()`: the store's oracle.
    pub(crate) fn store_oracle(&self) -> &crate::oracle::StoreOracle {
        &self.shared.store_oracle
    }

    /// Installs the store's oracle in this context (and the copies made from
    /// it afterwards).
    pub(crate) fn set_store_oracle(&mut self, store_oracle: crate::oracle::StoreOracle) {
        Arc::make_mut(&mut self.shared).store_oracle = store_oracle;
    }

    // The client closes this shared owner before retiring its transport.
    pub(crate) fn background_cancellation(&self) -> Cancellation {
        self.shared.async_resolve_pool.inner.cancellation.child()
    }

    fn for_async_cleanup(&self, preserve_request_source: bool) -> Self {
        Self {
            request_source: if preserve_request_source {
                self.request_source.clone()
            } else {
                String::new()
            },
            retry_owner: Some(Arc::new(Mutex::new(crate::retry::RetryBackoffer::new(
                self.shared.async_resolve_pool.inner.cancellation.clone(),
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
        Arc::make_mut(&mut self.shared).async_resolve_pool =
            AsyncResolveTaskPool::new(Arc::new(Semaphore::new(size)));
    }

    /// Cancel and join every detached cleanup owned by this resolver.
    ///
    /// The transaction client calls this before closing its shared transport,
    /// which is the Rust ownership counterpart of `KVStore.Close` calling
    /// `LockResolver.Close` in client-go.
    pub async fn close(&self) {
        self.shared.async_resolve_pool.close().await;
    }

    pub async fn get_resolved(&self, txn_id: u64) -> Option<Arc<TxnStatus>> {
        self.shared.resolved.lock().await.statuses.get(&txn_id).cloned()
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
        let mut resolving = self.shared.resolving.lock().unwrap();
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
        let mut resolving = self.shared.resolving.lock().unwrap();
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
        let mut resolving = self.shared.resolving.lock().unwrap();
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
        let resolving = self.shared.resolving.lock().unwrap();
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

    /// client-go `LockResolver.saveResolved`.
    pub async fn save_resolved(&self, txn_id: u64, txn_status: Arc<TxnStatus>) {
        assert!(
            txn_status.status_cacheable(),
            "only determined transaction statuses may enter the resolved cache"
        );
        let mut cache = self.shared.resolved.lock().await;
        if let Some(existing) = cache.statuses.get(&txn_id) {
            assert!(
                existing.has_same_determined_status(&txn_status),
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
        self.shared.clean_regions
            .read()
            .await
            .get(&txn_id)
            .map(|regions| regions.contains(region))
            .unwrap_or(false)
    }

    pub async fn save_cleaned_region(&mut self, txn_id: u64, region: RegionVerId) {
        self.shared.clean_regions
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

/// client-go `txnlock.TxnStatus`: a transaction's status as `CheckTxnStatus`
/// answered it. It should be Lock or Commit or Rollback.
#[derive(Debug, Clone, Default)]
pub struct TxnStatus {
    /// Set from the `CheckTxnStatus` response; read only.
    pub(crate) ttl: u64,
    pub(crate) commit_ts: u64,
    pub(crate) action: kvrpcpb::Action,
    pub(crate) primary_lock: Option<kvrpcpb::LockInfo>,
}

/// client-go `getTxnStatus`'s reading of the response: the action and the
/// primary lock, then the TTL of a live transaction or else its commit ts.
impl From<kvrpcpb::CheckTxnStatusResponse> for TxnStatus {
    fn from(resp: kvrpcpb::CheckTxnStatusResponse) -> TxnStatus {
        let mut status = TxnStatus {
            action: kvrpcpb::Action::try_from(resp.action).unwrap(),
            primary_lock: resp.lock_info,
            ..Default::default()
        };
        if resp.lock_ttl != 0 {
            status.ttl = resp.lock_ttl;
        } else {
            status.commit_ts = resp.commit_version;
        }
        status
    }
}

impl TxnStatus {
    /// client-go `IsCommitted`: the final status is Commit.
    pub fn is_committed(&self) -> bool {
        self.commit_ts > 0
    }

    /// client-go `IsRolledBack`: the final status is rolled back.
    pub fn is_rolled_back(&self) -> bool {
        self.ttl == 0
            && self.commit_ts == 0
            && matches!(
                self.action,
                kvrpcpb::Action::NoAction
                    | kvrpcpb::Action::LockNotExistRollback
                    | kvrpcpb::Action::TtlExpireRollback
            )
    }

    /// client-go `IsStatusDetermined`.
    pub fn is_status_determined(&self) -> bool {
        self.is_rolled_back() || self.is_committed()
    }

    /// client-go `CommitTS`: valid iff [`Self::is_committed`].
    pub fn commit_ts(&self) -> u64 {
        self.commit_ts
    }

    /// client-go `TTL`: the transaction's TTL while it is alive.
    pub fn ttl(&self) -> u64 {
        self.ttl
    }

    /// client-go `Action`: what `CheckTxnStatus` did to the transaction.
    pub fn action(&self) -> kvrpcpb::Action {
        self.action
    }

    /// client-go `primaryLock`: the primary lock `CheckTxnStatus` reported.
    pub fn primary_lock(&self) -> Option<&kvrpcpb::LockInfo> {
        self.primary_lock.as_ref()
    }

    /// client-go `StatusCacheable`.
    pub fn status_cacheable(&self) -> bool {
        self.is_status_determined()
    }

    /// client-go `HasSameDeterminedStatus`.
    pub fn has_same_determined_status(&self, other: &Self) -> bool {
        (self.is_committed() && other.is_committed() && self.commit_ts() == other.commit_ts())
            || (self.is_rolled_back() && other.is_rolled_back())
    }
}

impl std::fmt::Display for TxnStatus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "ttl:{} commit_ts:{} action: {}",
            self.ttl(),
            self.commit_ts(),
            self.action.as_str_name(),
        )
    }
}

pub struct LockResolver {
    ctx: ResolveLocksContext,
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
    /// client-go `LockResolver.resolvePessimisticLock`, after the lock's
    /// transaction status was checked: a PessimisticRollback of the lock, or
    /// of every pessimistic lock of its transaction in the region once
    /// (`pessimisticRegionResolve`, `pessimisticCleanRegions`).
    async fn resolve_pessimistic_lock(
        &mut self,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
        keyspace_name: Option<&str>,
        l: &kvrpcpb::LockInfo,
        pessimistic_region_resolve: bool,
        pessimistic_clean_regions: &mut HashSet<RegionVerId>,
    ) -> Result<()> {
        stats::increment_lock_resolver_action("query_resolve_locks");
        // The lock has been resolved by getTxnStatusFromLock.
        if l.key == l.primary_lock {
            return Ok(());
        }
        let mut backoff = OPTIMISTIC_BACKOFF;
        loop {
            let store = pd_client.clone().store_for_key(&l.key.clone().into()).await?;
            let region = store.region_with_leader.ver_id();
            if pessimistic_region_resolve && pessimistic_clean_regions.contains(&region) {
                return Ok(());
            }
            let for_update_ts = if l.lock_for_update_ts == 0 {
                u64::MAX
            } else {
                l.lock_for_update_ts
            };
            let mut request = requests::new_pessimistic_rollback_request(
                vec![l.key.clone()],
                l.lock_version,
                for_update_ts,
            );
            if pessimistic_region_resolve {
                request.keys.clear();
            }
            match send_req(&self.ctx, &pd_client, keyspace, keyspace_name, request, store, &mut backoff)
                .await
            {
                Ok(None) => continue,
                Ok(Some(_)) => {}
                Err(error) => {
                    log::error!(
                        error:% = format!("unexpected resolve pessimistic lock err: {error}, lock: {}", Lock::from(l));
                        "resolveLock error"
                    );
                    return Err(error);
                }
            }
            if pessimistic_region_resolve {
                pessimistic_clean_regions.insert(region);
            }
            return Ok(());
        }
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

            // If the transaction uses async commit, CheckTxnStatus will reject rolling back the primary lock.
            // Then we need to check the secondary locks to determine the final status of the transaction.
            if let Some(primary) = status
                .primary_lock
                .as_ref()
                .filter(|primary| primary.use_async_commit)
            {
                match check_all_secondaries(
                    &self.ctx,
                    pd_client.clone(),
                    keyspace,
                    keyspace_name,
                    txn_id,
                    primary,
                )
                .await?
                {
                    Ok(resolve_data) => {
                        txn_infos.insert(txn_id, (resolve_data.commit_ts, l.is_txn_file));
                        continue;
                    }
                    // client-go `nonAsyncCommitLock`: check again, forcing sync commit.
                    Err(NonAsyncCommitLock) => {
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
                    }
                }
            }

            if status.ttl > 0 {
                log::error!("BatchResolveLocks fail to clean locks, this result is not expected!");
                return Err(Error::StringError(
                    "TiDB ask TiKV to rollback locks but it doesn't, the protocol maybe wrong"
                        .to_owned(),
                ));
            }
            txn_infos.insert(txn_id, (status.commit_ts, l.is_txn_file));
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
    ) -> Result<Arc<TxnStatus>> {
        if let Some(txn_status) = self.ctx.get_resolved(txn_id).await {
            return Ok(txn_status);
        }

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
        let status: TxnStatus = match result {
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

        if status.ttl == 0 {
            if status.commit_ts == 0 {
                stats::increment_lock_resolver_action("query_txn_status_rolled_back");
            } else {
                stats::increment_lock_resolver_action("query_txn_status_committed");
            }
        }
        let res = Arc::new(status);
        if res.status_cacheable() {
            self.ctx.save_resolved(txn_id, res.clone()).await;
        }
        Ok(res)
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
    /// client-go `LockResolver.getTxnStatusFromLock`.
    async fn get_txn_status_from_lock(
        &mut self,
        mut backoff: Backoff,
        lock: &kvrpcpb::LockInfo,
        caller_start_ts: u64,
        force_sync_commit: bool,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
        keyspace_name: Option<&str>,
    ) -> Result<Arc<TxnStatus>> {
        let current_ts = if lock.lock_ttl == 0 {
            // NOTE: lock_ttl = 0 is a special protocol!!!
            // When the pessimistic txn prewrite meets locks of a txn, it should resolve the lock **unconditionally**.
            // In this case, TiKV use lock TTL = 0 to notify client, and client should resolve the lock!
            // Set current_ts to max uint64 to make the lock expired.
            u64::MAX
        } else {
            self.ctx
                .shared
                .store_oracle
                .get_low_resolution_timestamp(&pd_client)
                .await?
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
                        return Ok(Arc::new(TxnStatus {
                            ttl: lock.lock_ttl,
                            action: kvrpcpb::Action::NoAction,
                            ..Default::default()
                        }));
                    }
                    if self
                        .ctx
                        .shared
                        .store_oracle
                        .until_expired(lock.lock_version, lock.lock_ttl)
                        <= 0
                    {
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
                        return Ok(Arc::new(TxnStatus {
                            ttl: lock.lock_ttl,
                            ..Default::default()
                        }));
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
                    return Ok(Arc::new(TxnStatus::default()));
                }
                Err(Error::MultipleKeyErrors(errors))
                    if is_pessimistic_lock(lock)
                        && matches!(
                            errors.first(),
                            Some(Error::KeyError(key_error)) if key_error.primary_mismatch.is_some()
                        ) =>
                {
                    return Ok(Arc::new(TxnStatus::default()));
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
#[cfg(test)]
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

    /// client-go hands every reader the store's one `LockResolver`: a copy
    /// of a context sees what the store's resolver recorded through another
    /// copy (resolved statuses, cleaned regions), while resizing the cleanup
    /// pool of one copy leaves the copies made before it alone.
    #[tokio::test]
    async fn a_context_copy_shares_the_store_wide_resolver_state() {
        let store = ResolveLocksContext::default();
        let mut copy = store.clone();
        copy.save_resolved(7, Arc::new(TxnStatus { commit_ts: 9, ..Default::default() })).await;
        assert_eq!(store.get_resolved(7).await.map(|status| status.commit_ts), Some(9));
        let region = RegionVerId { id: 1, conf_ver: 1, ver: 1 };
        copy.save_cleaned_region(7, region.clone()).await;
        assert!(store.is_region_cleaned(7, &region).await);
        copy.set_async_resolve_pool_size(0);
        assert!(!Arc::ptr_eq(
            &store.shared.async_resolve_pool.inner,
            &copy.shared.async_resolve_pool.inner
        ));
        assert!(Arc::ptr_eq(&store.shared.resolved, &copy.shared.resolved));
        let later = copy.clone();
        assert!(Arc::ptr_eq(
            &later.shared.async_resolve_pool.inner,
            &copy.shared.async_resolve_pool.inner
        ));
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

    fn secondary_lock(txn_id: u64, min_commit_ts: u64) -> kvrpcpb::LockInfo {
        kvrpcpb::LockInfo {
            lock_version: txn_id,
            min_commit_ts,
            use_async_commit: true,
            ..Default::default()
        }
    }

    #[test]
    fn source_nonfinal_rollback_actions_are_not_cached_as_rolled_back() {
        for action in [
            kvrpcpb::Action::MinCommitTsPushed,
            kvrpcpb::Action::TtlExpirePessimisticRollback,
            kvrpcpb::Action::LockNotExistDoNothing,
        ] {
            let status = TxnStatus::from(kvrpcpb::CheckTxnStatusResponse {
                action: action as i32,
                ..Default::default()
            });
            assert!(!status.is_rolled_back(), "{action:?}");
            assert!(!status.status_cacheable(), "{action:?}");
        }
    }

    #[test]
    fn source_status_response_prioritizes_live_ttl_over_commit_version() {
        let status = TxnStatus::from(kvrpcpb::CheckTxnStatusResponse {
            lock_ttl: 1,
            commit_version: 42,
            ..Default::default()
        });
        assert_eq!(status.ttl(), 1);
        assert_eq!(status.commit_ts(), 0);
        assert!(!status.status_cacheable());
    }

    #[test]
    fn source_lock_resolver_caches_only_determined_statuses() {
        let locked = TxnStatus {
            ttl: 1,
            action: kvrpcpb::Action::TtlExpireRollback,
            ..Default::default()
        };
        assert!(!locked.status_cacheable());

        for status in [
            TxnStatus::default(),
            TxnStatus {
                commit_ts: 42,
                ..Default::default()
            },
        ] {
            assert!(status.status_cacheable());
        }
    }

    /// client-go `asyncResolveData.addKeys`: a missing lock fixes the commit
    /// ts at the response's; a present lock's commit ts is ignored.
    #[test]
    fn add_keys_uses_the_missing_lock_commit_ts() {
        let mut data = AsyncResolveData {
            commit_ts: 80,
            ..Default::default()
        };
        assert!(data
            .add_keys(vec![secondary_lock(7, 100)], 1, 7, 5, Keyspace::Disable)
            .is_ok());
        assert!(data.add_keys(Vec::new(), 1, 7, 120, Keyspace::Disable).is_ok());
        assert!(data.missing_lock);
        assert_eq!(data.commit_ts, 120);
    }

    /// client-go `addKeys`: with every lock present the commit ts is the max
    /// min commit ts, and each lock's key is kept for resolution.
    #[test]
    fn add_keys_uses_the_max_min_commit_ts_when_all_present() {
        let mut data = AsyncResolveData {
            commit_ts: 80,
            ..Default::default()
        };
        let lock = |key: u8, min_commit_ts| kvrpcpb::LockInfo {
            key: vec![key],
            ..secondary_lock(7, min_commit_ts)
        };
        assert!(data.add_keys(vec![lock(1, 100)], 1, 7, 5, Keyspace::Disable).is_ok());
        assert!(data.add_keys(vec![lock(2, 110)], 1, 7, 6, Keyspace::Disable).is_ok());
        assert_eq!(data.commit_ts, 110);
        assert_eq!(data.keys, [vec![1], vec![2]]);
    }

    /// client-go `addKeys`: two missing locks must agree on the commit ts.
    #[test]
    fn add_keys_rejects_inconsistent_missing_commit_ts() {
        let mut data = AsyncResolveData::default();
        assert!(data.add_keys(Vec::new(), 1, 7, 120, Keyspace::Disable).is_ok());
        assert!(matches!(
            data.add_keys(Vec::new(), 1, 7, 121, Keyspace::Disable),
            Err(CheckSecondariesError::Other(_))
        ));
    }

    /// client-go `addKeys`: a lock that is not async-commit is
    /// `nonAsyncCommitLock`.
    #[test]
    fn add_keys_reports_a_non_async_commit_lock() {
        let mut data = AsyncResolveData::default();
        let lock = kvrpcpb::LockInfo {
            lock_version: 7,
            use_async_commit: false,
            ..Default::default()
        };
        assert!(matches!(
            data.add_keys(vec![lock], 1, 7, 0, Keyspace::Disable),
            Err(CheckSecondariesError::NonAsyncCommitLock)
        ));
    }

    /// client-go `resolveAsyncCommitLock`: a secondary missing in one region
    /// fixes the commit ts, and the locks still present in other regions are
    /// resolved with the primary (`resolveData.keys`), not left behind.
    #[tokio::test]
    async fn async_commit_recovery_resolves_present_secondaries_when_one_is_missing() {
        let resolved = Arc::new(StdMutex::new(Vec::new()));
        let captured = Arc::clone(&resolved);
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request| {
                if let Some(request) = request.downcast_ref::<kvrpcpb::CheckSecondaryLocksRequest>() {
                    let locks = if request.keys[0][0] < 10 {
                        vec![kvrpcpb::LockInfo {
                            key: request.keys[0].clone(),
                            lock_version: 7,
                            use_async_commit: true,
                            min_commit_ts: 5,
                            ..Default::default()
                        }]
                    } else {
                        Vec::new()
                    };
                    return Ok(Box::new(kvrpcpb::CheckSecondaryLocksResponse {
                        locks,
                        commit_ts: 30,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                let request = request
                    .downcast_ref::<kvrpcpb::ResolveLockRequest>()
                    .expect("only secondary checks and resolves");
                captured
                    .lock()
                    .unwrap()
                    .push((request.commit_version, request.keys.clone()));
                Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>)
            },
        )));
        let mut context = ResolveLocksContext::default();
        context.set_async_resolve_pool_size(0);
        let mut call = ResolveLocksCall {
            lr: LockResolver::new(context),
            pd_client: pd,
            keyspace: Keyspace::Disable,
            keyspace_name: None,
            caller_start_ts: 40,
            for_read: false,
            lite: false,
            pessimistic_region_resolve: false,
            clean_txns: HashMap::new(),
            pessimistic_clean_txns: HashMap::new(),
        };
        let lock = kvrpcpb::LockInfo {
            key: vec![20],
            primary_lock: vec![9],
            lock_version: 7,
            use_async_commit: true,
            ..Default::default()
        };
        let status = Arc::new(TxnStatus {
            ttl: 1_000,
            primary_lock: Some(kvrpcpb::LockInfo {
                use_async_commit: true,
                min_commit_ts: 5,
                secondaries: vec![vec![1], vec![20]],
                ..Default::default()
            }),
            ..Default::default()
        });
        let status = call
            .resolve_async_commit_lock(&lock, &status, false)
            .await
            .unwrap()
            .expect("an async-commit transaction");
        assert_eq!(status.commit_ts, 30);
        let mut keys = resolved
            .lock()
            .unwrap()
            .iter()
            .flat_map(|(commit_version, keys)| {
                assert_eq!(*commit_version, 30);
                keys.clone()
            })
            .collect::<Vec<_>>();
        keys.sort();
        assert_eq!(keys, [vec![1], vec![9]]);
    }

    /// client-go `resolveLock`'s `cleanRegions`: a transaction's region is
    /// resolved whole once per `resolveLocks` call, so its other non-lite
    /// locks in that region send no second ResolveLock.
    #[tokio::test]
    async fn resolve_lock_cleans_each_region_once_per_transaction() {
        let resolves = Arc::new(StdMutex::new(Vec::new()));
        let captured = Arc::clone(&resolves);
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |request| {
                if request.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 20,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                let request = request
                    .downcast_ref::<kvrpcpb::ResolveLockRequest>()
                    .expect("only status and resolve requests");
                captured.lock().unwrap().push(request.keys.clone());
                Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>)
            },
        )));
        let threshold = get_global_config().tikv_client.resolve_lock_lite_threshold;
        let lock = |key: u8| kvrpcpb::LockInfo {
            key: vec![key],
            primary_lock: vec![9],
            lock_version: 7,
            lock_ttl: 3_000,
            txn_size: threshold + 1,
            lock_type: kvrpcpb::Op::Put as i32,
            ..Default::default()
        };
        let result = resolve_locks_with_context_result(
            vec![lock(1), lock(2)],
            Timestamp::from_version(30),
            pd,
            Keyspace::Disable,
            None,
            ResolveLocksContext::default(),
        )
        .await
        .unwrap();
        assert!(result.live_locks.is_empty());
        assert_eq!(*resolves.lock().unwrap(), [Vec::<Vec<u8>>::new()]);
    }

    /// client-go `getTxnStatusFromLock` reads the oracle's cached
    /// low-resolution timestamp for a lock with a TTL, and `resolveLocks`
    /// decides expiry with `oracle.IsExpired` / `UntilExpired`: meeting a live
    /// lock costs the store no TSO request.
    #[tokio::test]
    async fn resolving_a_live_lock_reads_only_the_low_resolution_timestamp() {
        use crate::oracle::{Oracle, OracleOption, OracleResult, ReadTimestampValidator, TimestampFuture};
        #[derive(Default)]
        struct CountingOracle {
            local: crate::oracle::oracles::LocalOracle,
            tso: AtomicUsize,
            low_resolution: AtomicUsize,
        }
        #[async_trait::async_trait]
        impl ReadTimestampValidator for CountingOracle {
            async fn validate_read_timestamp(&self, ts: u64, stale: bool, option: &OracleOption) -> OracleResult<()> {
                self.local.validate_read_timestamp(ts, stale, option).await
            }
        }
        #[async_trait::async_trait]
        impl Oracle for CountingOracle {
            async fn get_timestamp(&self, option: &OracleOption) -> OracleResult<u64> {
                self.tso.fetch_add(1, Ordering::SeqCst);
                self.local.get_timestamp(option).await
            }
            fn get_timestamp_async(&self, option: &OracleOption) -> Box<dyn TimestampFuture> {
                self.tso.fetch_add(1, Ordering::SeqCst);
                self.local.get_timestamp_async(option)
            }
            async fn get_low_resolution_timestamp(&self, option: &OracleOption) -> OracleResult<u64> {
                self.low_resolution.fetch_add(1, Ordering::SeqCst);
                self.local.get_low_resolution_timestamp(option).await
            }
            fn get_low_resolution_timestamp_async(&self, option: &OracleOption) -> Box<dyn TimestampFuture> {
                self.low_resolution.fetch_add(1, Ordering::SeqCst);
                self.local.get_low_resolution_timestamp_async(option)
            }
            fn set_low_resolution_timestamp_update_interval(&self, interval: Duration) -> OracleResult<()> {
                self.local.set_low_resolution_timestamp_update_interval(interval)
            }
            async fn get_stale_timestamp(&self, scope: &str, previous_seconds: u64) -> OracleResult<u64> {
                self.local.get_stale_timestamp(scope, previous_seconds).await
            }
            fn is_expired(&self, lock_timestamp: u64, ttl: u64, option: &OracleOption) -> bool {
                self.local.is_expired(lock_timestamp, ttl, option)
            }
            fn until_expired(&self, lock_timestamp: u64, ttl: u64, option: &OracleOption) -> i64 {
                self.local.until_expired(lock_timestamp, ttl, option)
            }
            fn close(&self) {}
            async fn get_external_timestamp(&self) -> OracleResult<u64> {
                self.local.get_external_timestamp().await
            }
            async fn set_external_timestamp(&self, timestamp: u64) -> OracleResult<()> {
                self.local.set_external_timestamp(timestamp).await
            }
            async fn get_all_tso_keyspace_group_min_timestamp(&self) -> OracleResult<u64> {
                self.local.get_all_tso_keyspace_group_min_timestamp().await
            }
        }

        let oracle = Arc::new(CountingOracle::default());
        let now = oracle
            .local
            .get_timestamp(&OracleOption::default())
            .await
            .unwrap();
        // Any PD TSO request fails the test: the timestamp sequence is empty.
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |request| {
                assert!(request.is::<kvrpcpb::CheckTxnStatusRequest>());
                Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    lock_ttl: 60_000,
                    ..Default::default()
                }))
            },
        )));
        pd.set_timestamp_sequence([]);
        let context = ResolveLocksContext::default();
        context.store_oracle().set(oracle.clone());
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
                    caller_start_ts: now,
                    locks: vec![kvrpcpb::LockInfo {
                        key: b"b".to_vec(),
                        primary_lock: b"a".to_vec(),
                        lock_version: now,
                        lock_ttl: 60_000,
                        lock_type: kvrpcpb::Op::Put as i32,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(result.ttl > 0);
        assert_eq!(oracle.tso.load(Ordering::SeqCst), 0);
        assert_eq!(oracle.low_resolution.load(Ordering::SeqCst), 1);
    }

    /// client-go `resolveLocks`: a live lock's wait is
    /// `oracle.UntilExpired(lockTS, ttl)`, measured against the oracle's last
    /// timestamp (the one `getTxnStatusFromLock` read), with no further TSO.
    #[tokio::test]
    async fn live_lock_ttl_is_measured_against_the_oracle_last_timestamp() {
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |request| {
                assert!(request.is::<kvrpcpb::CheckTxnStatusRequest>());
                Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    lock_ttl: 500,
                    ..Default::default()
                }))
            },
        )));
        pd.set_timestamp_sequence([Timestamp::from_version(1_100 << 18)]);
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
        assert_eq!(result.ttl, 400);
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

    #[tokio::test]
    async fn source_resolved_status_cache_is_fifo_and_bounded() {
        let context = ResolveLocksContext::default();
        for txn_id in 0..=RESOLVED_CACHE_SIZE as u64 {
            context
                .save_resolved(
                    txn_id,
                    Arc::new(TxnStatus {
                        commit_ts: txn_id + 1,
                        ..Default::default()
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
        let lock_info = kvrpcpb::LockInfo {
            key: vec![7],
            primary_lock: vec![6],
            lock_version: 515_151,
            lock_ttl: 3000,
            txn_size: 1,
            lock_type: kvrpcpb::Op::Put as i32,
            min_commit_ts: 9,
            ..Default::default()
        };
        let lock = Lock::from(&lock_info);
        assert!(resolve_lock(
            &ResolveLocksContext::default(),
            client,
            Keyspace::Disable,
            None,
            &lock_info,
            &TxnStatus::default(),
            true,
            true,
            None,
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
            &default_context.shared.async_resolve_pool.inner.semaphore,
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
                    let keys = vec![lock.key.clone()];
                    let status = Arc::new(TxnStatus {
                        commit_ts: 12,
                        ..Default::default()
                    });
                    batch_lite_resolve_locks(
                        &context,
                        pd,
                        Keyspace::Disable,
                        None,
                        lock,
                        keys,
                        status,
                        true,
                    )
                    .await
                    .unwrap();
                }
                "region" => {
                    // client-go `resolve`'s for-read branch: the pool, else
                    // `resolveLock` in place on the caller's backoffer.
                    let call = ResolveLocksCall {
                        lr: LockResolver::new(context.clone()),
                        pd_client: pd,
                        keyspace: Keyspace::Disable,
                        keyspace_name: None,
                        caller_start_ts: 0,
                        for_read: true,
                        lite: false,
                        pessimistic_region_resolve: false,
                        clean_txns: HashMap::new(),
                        pessimistic_clean_txns: HashMap::new(),
                    };
                    let status = Arc::new(TxnStatus {
                        commit_ts: 12,
                        ..Default::default()
                    });
                    if !call.try_async_resolve_lock(&lock, &status) {
                        let _ = resolve_lock(
                            &context,
                            call.pd_client.clone(),
                            Keyspace::Disable,
                            None,
                            &lock,
                            &status,
                            false,
                            false,
                            Some(&mut HashSet::new()),
                        )
                        .await;
                    }
                }
                "async_commit" => {
                    let status = Arc::new(TxnStatus {
                        commit_ts: 12,
                        ..Default::default()
                    });
                    if !try_async_resolve_async_resolve_data(
                        &context,
                        pd.clone(),
                        Keyspace::Disable,
                        None,
                        &lock,
                        Arc::clone(&status),
                        vec![vec![1]],
                    ) {
                        let _ = resolve_async_resolve_data(
                            &context,
                            pd,
                            Keyspace::Disable,
                            None,
                            &lock,
                            status,
                            vec![vec![1]],
                        )
                        .await;
                    }
                }
                _ => unreachable!(),
            }
            received.await.unwrap();
            tokio::time::timeout(Duration::from_secs(1), async {
                while context.shared.async_resolve_pool.active() != 0 {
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
        let mut context = ResolveLocksContext {
            retry_owner: Some(owner.clone()),
            ..Default::default()
        };
        Arc::make_mut(&mut context.shared).async_resolve_pool = pool.clone();
        let lock = kvrpcpb::LockInfo {
            key: vec![1],
            primary_lock: vec![2],
            lock_version: 10,
            ..Default::default()
        };
        let result = resolve_async_resolve_data(
            &context,
            pd,
            Keyspace::Disable,
            None,
            &lock,
            Arc::new(TxnStatus {
                commit_ts: 12,
                ..Default::default()
            }),
            vec![vec![1], vec![20]],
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
        let store = pd.clone().store_for_key(&vec![1].into()).await.unwrap();
        let shared = StdMutex::new(AsyncResolveData::default());
        let mut backoff = OPTIMISTIC_BACKOFF;
        let result = check_secondaries(
            &context,
            pd,
            Keyspace::Disable,
            None,
            10,
            vec![vec![1]],
            store,
            &shared,
            &mut backoff,
        )
        .await;
        assert!(
            result.is_err(),
            "exhausted caller budget was ignored: {} RPCs, caller sleep {}ms",
            attempts.load(Ordering::SeqCst),
            owner.lock().await.total_sleep_ms()
        );
    }

    /// A log call may park the goroutine that makes it, and the other
    /// regions' workers wait for this lock on their threads.
    #[tokio::test]
    #[serial_test::serial]
    async fn a_missing_secondary_lock_is_logged_outside_the_shared_lock() {
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(|_| {
            Ok(Box::<kvrpcpb::CheckSecondaryLocksResponse>::default() as Box<dyn Any>)
        })));
        let store = pd.clone().store_for_key(&vec![1].into()).await.unwrap();
        let shared = Arc::new(StdMutex::new(AsyncResolveData::default()));
        let unlocked = Arc::new(StdMutex::new(Vec::new()));
        let (lock, seen) = (shared.clone(), unlocked.clone());
        crate::logutil::test_capture::observe(move |line| {
            if line.contains("addKeys: lock has been committed or rolled back") {
                seen.lock().unwrap().push(lock.try_lock().is_ok());
            }
        });
        let result = check_secondaries(
            &ResolveLocksContext::default(),
            pd,
            Keyspace::Disable,
            None,
            10,
            vec![vec![1]],
            store,
            &shared,
            &mut OPTIMISTIC_BACKOFF.clone(),
        )
        .await;
        crate::logutil::test_capture::observe(|_| {});
        assert!(result.is_ok());
        assert!(shared.lock().unwrap().missing_lock);
        assert_eq!(*unlocked.lock().unwrap(), [true]);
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
            let context = ResolveLocksContext {
                retry_owner: Some(owner.clone()),
                ..Default::default()
            };
            let primary_lock = kvrpcpb::LockInfo {
                secondaries: if fail {
                    vec![vec![1]]
                } else {
                    vec![vec![1], vec![20]]
                },
                ..Default::default()
            };
            let result =
                check_all_secondaries(&context, pd, Keyspace::Disable, None, 10, &primary_lock)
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
