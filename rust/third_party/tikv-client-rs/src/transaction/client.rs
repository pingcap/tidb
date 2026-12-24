// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;
use std::sync::RwLock;

use async_trait::async_trait;
use futures::StreamExt;

use crate::async_util::Cancellation;
use crate::backoff::{DEFAULT_REGION_BACKOFF, DEFAULT_STORE_BACKOFF};
use crate::config::Config;
use crate::oracle::oracles::{PdOracle, PdOracleOptions};
use crate::oracle::{OracleError, OracleOption, ReadTimestampValidator};
use crate::pd::PdClient;
use crate::pd::PdRpcClient;
use crate::proto::pdpb::Timestamp;
use crate::request::plan::CleanupLocksResult;
use crate::request::Dispatch;
use crate::request::EncodeKeyspace;
use crate::request::KeyMode;
use crate::request::KvRequest;
use crate::request::NoTarget;
use crate::request::Plan;
use crate::request::PlanBuilder;
use crate::request::{build_keyspace_name, keyspace_from_pd_meta, Keyspace};
use crate::retry::RetryBackoffer;
use crate::store::region_stream_for_range;
use crate::timestamp::TimestampExt;
use crate::transaction::latch::LatchesScheduler;
use crate::transaction::lock::ResolveLocksOptions;
use crate::transaction::lowering::new_delete_range_request;
use crate::transaction::lowering::new_scan_lock_request;
use crate::transaction::lowering::new_unsafe_destroy_range_request;
use crate::transaction::range_task::{RangeTaskHandler, Runner, TaskStat};
use crate::transaction::resolve_locks_with_context;
use crate::transaction::resolve_locks_with_context_result;
use crate::transaction::KvSnapshot;
use crate::transaction::ResolveLocksContext;
use crate::transaction::ResolveLocksResult;
use crate::transaction::Snapshot;
use crate::transaction::Transaction;
use crate::transaction::TransactionOptions;
use crate::Backoff;
use crate::BoundRange;
use crate::Result;

/// Protobuf-generated lock information returned by TiKV.
///
/// This type is generated from TiKV's protobuf definitions and may change in a
/// future release even if the wire format is compatible.
#[doc(inline)]
pub use crate::proto::kvrpcpb::LockInfo as ProtoLockInfo;

// FIXME: cargo-culted value
const SCAN_LOCK_BATCH_SIZE: u32 = 1024;
const DELETE_RANGE_ONE_REGION_MAX_BACKOFF_MS: u64 = 100_000;
const DEFAULT_DELETE_RANGE_CONCURRENCY: usize = 1;

fn delete_range_retry_backoffer(cancellation: Cancellation) -> RetryBackoffer {
    RetryBackoffer::new(cancellation, DELETE_RANGE_ONE_REGION_MAX_BACKOFF_MS)
}

fn delete_range_request(
    range: BoundRange,
    notify_only: bool,
) -> crate::proto::kvrpcpb::DeleteRangeRequest {
    let mut request = new_delete_range_request(range);
    request.notify_only = notify_only;
    request
}

/// The TiKV transactional `Client` is used to interact with TiKV using transactional requests.
///
/// Transactions support optimistic and pessimistic modes. For more details see the SIG-transaction
/// [docs](https://github.com/tikv/sig-transaction/tree/master/doc/tikv#optimistic-and-pessimistic-transactions).
///
/// Begin a [`Transaction`] by calling [`begin_optimistic`](Client::begin_optimistic) or
/// [`begin_pessimistic`](Client::begin_pessimistic). A transaction must be rolled back or committed.
///
/// Besides transactions, the client provides some further functionality:
/// - `gc`: trigger a GC process which clears stale data in the cluster.
/// - `current_timestamp`: get the current `Timestamp` from PD.
/// - `snapshot`: get a [`Snapshot`] of the database at a specified timestamp.
///   A `Snapshot` is a read-only transaction.
///
/// The returned results of transactional requests are [`Future`](std::future::Future)s that must be
/// awaited to execute.
pub struct Client<PdC: PdClient = PdRpcClient> {
    pd: Arc<PdC>,
    read_timestamp_validator: Arc<PdReadTimestampValidator>,
    keyspace: Keyspace,
    /// Canonical API V2 keyspace metadata loaded from PD and sent in each
    /// request context, as client-go's codec does.
    keyspace_name: Option<String>,
    latches: Option<Arc<LatchesScheduler>>,
    lock_resolver_context: ResolveLocksContext,
    enable_async_batch_get: bool,
    enable_async_commit: bool,
    enable_one_pc: bool,
    /// The runtime the client was built on, the process's I/O runtime: a
    /// pipelined transaction's flushes, heartbeat and buffered reads run
    /// there.
    io: Option<tokio::runtime::Handle>,
    /// The store this client's snapshots share (client-go `KVSnapshot.store`).
    snapshot_stores: Arc<SnapshotStores<PdC>>,
}

/// client-go `KVSnapshot.store` for a client's snapshots, one handle per
/// thread: every statement of every session opens a snapshot, and with one
/// handle each would write its count, its validator's and its visibility
/// check's, lines every thread of the process shares.
struct SnapshotStores<PdC: PdClient> {
    threads: Box<[crate::async_util::CachePadded<ThreadSnapshotStore<PdC>>]>,
}

struct ThreadSnapshotStore<PdC: PdClient> {
    store: Arc<crate::transaction::kv_snapshot::SnapshotStore<PdC>>,
    /// The owning `KvStore`'s txn safe point, which its transactions check
    /// after each snapshot read (client-go `KVStore.CheckVisibility`), as
    /// the check its snapshots share.
    visibility: RwLock<Option<Arc<dyn crate::SnapshotVisibilityValidator>>>,
}

const SNAPSHOT_STORE_THREADS: usize = 32;

impl<PdC: PdClient> SnapshotStores<PdC> {
    /// The calling thread's handle.
    fn mine(&self) -> &ThreadSnapshotStore<PdC> {
        &self.threads[crate::async_util::thread_token() % SNAPSHOT_STORE_THREADS].0
    }
}

/// The store a client's snapshots share, built once with the client.
fn snapshot_stores<PdC: PdClient>(
    pd: &Arc<PdC>,
    keyspace: Keyspace,
    keyspace_name: &Option<String>,
    read_timestamp_validator: &Arc<PdReadTimestampValidator>,
    lock_resolver_context: &ResolveLocksContext,
) -> Arc<SnapshotStores<PdC>> {
    let store = || ThreadSnapshotStore {
        store: Arc::new(crate::transaction::kv_snapshot::SnapshotStore {
            rpc: Arc::clone(pd),
            keyspace,
            keyspace_name: keyspace_name.clone(),
            lock_resolver_context: lock_resolver_context.clone(),
            read_timestamp_validator: Some(Arc::new(ThreadReadTimestampValidator(Arc::clone(read_timestamp_validator)))),
        }),
        visibility: RwLock::new(None),
    };
    Arc::new(SnapshotStores {
        threads: (0..SNAPSHOT_STORE_THREADS).map(|_| crate::async_util::CachePadded(store())).collect(),
    })
}

impl<PdC: PdClient> Clone for Client<PdC> {
    fn clone(&self) -> Self {
        Self {
            pd: self.pd.clone(),
            read_timestamp_validator: self.read_timestamp_validator.clone(),
            keyspace: self.keyspace,
            keyspace_name: self.keyspace_name.clone(),
            latches: self.latches.clone(),
            lock_resolver_context: self.lock_resolver_context.clone(),
            enable_async_batch_get: self.enable_async_batch_get,
            enable_async_commit: self.enable_async_commit,
            enable_one_pc: self.enable_one_pc,
            io: self.io.clone(),
            snapshot_stores: Arc::clone(&self.snapshot_stores),
        }
    }
}

/// Owns the client-go-shaped PD read-timestamp validator for all snapshots
/// derived from a transaction client. Dropping the last client or transaction
/// reference closes the oracle's refresh worker.
struct PdReadTimestampValidator {
    oracle: Arc<PdOracle>,
    /// client-go validates read timestamps with `store.oracle`, which
    /// `SetOracle` replaces.
    store_oracle: crate::oracle::StoreOracle,
}

/// One thread's handle of the client's [`PdReadTimestampValidator`].
struct ThreadReadTimestampValidator(Arc<PdReadTimestampValidator>);

#[async_trait]
impl ReadTimestampValidator for ThreadReadTimestampValidator {
    async fn validate_read_timestamp(
        &self,
        read_timestamp: u64,
        is_stale_read: bool,
        option: &OracleOption,
    ) -> std::result::Result<(), OracleError> {
        self.0.validate_read_timestamp(read_timestamp, is_stale_read, option).await
    }

    fn validate_read_timestamp_cached(
        &self,
        read_timestamp: u64,
        is_stale_read: bool,
        option: &OracleOption,
    ) -> Option<std::result::Result<(), OracleError>> {
        self.0.validate_read_timestamp_cached(read_timestamp, is_stale_read, option)
    }
}

/// client-go `KVStore.CheckVisibility` as a snapshot's post-read check.
struct StoreVisibility(Arc<crate::tikv::TxnSafePointCache>);

impl crate::SnapshotVisibilityValidator for StoreVisibility {
    fn check_visibility(&self, start_timestamp: u64) -> Result<()> {
        self.0.check_visibility(start_timestamp)
    }
}

impl Drop for PdReadTimestampValidator {
    fn drop(&mut self) {
        use crate::oracle::Oracle;

        self.oracle.close();
    }
}

#[async_trait]
impl ReadTimestampValidator for PdReadTimestampValidator {
    async fn validate_read_timestamp(
        &self,
        read_timestamp: u64,
        is_stale_read: bool,
        option: &OracleOption,
    ) -> std::result::Result<(), OracleError> {
        match self.store_oracle.installed() {
            Some(oracle) => {
                oracle
                    .validate_read_timestamp(read_timestamp, is_stale_read, option)
                    .await?
            }
            None => {
                self.oracle
                    .validate_read_timestamp(read_timestamp, is_stale_read, option)
                    .await?
            }
        }
        Ok(())
    }

    fn validate_read_timestamp_cached(
        &self,
        read_timestamp: u64,
        is_stale_read: bool,
        option: &OracleOption,
    ) -> Option<std::result::Result<(), OracleError>> {
        match self.store_oracle.installed() {
            Some(oracle) => oracle.validate_read_timestamp_cached(read_timestamp, is_stale_read, option),
            None => self.oracle.validate_read_timestamp_cached(read_timestamp, is_stale_read, option),
        }
    }
}

/// A new client's read validator and lock-resolution context, sharing one
/// store oracle (client-go `KVStore.oracle`) over the client's PD oracle.
async fn store_oracle_parts<PdC: PdClient>(
    pd: &Arc<PdC>,
) -> Result<(Arc<PdReadTimestampValidator>, ResolveLocksContext)> {
    let pd_oracle = Arc::new(
        PdOracle::from_pd_client(pd.clone(), PdOracleOptions::default())
            .await
            .map_err(|error| crate::Error::StringError(error.to_string()))?,
    );
    let store_oracle = crate::oracle::StoreOracle::over_pd_oracle(pd_oracle.clone());
    let read_timestamp_validator = Arc::new(PdReadTimestampValidator {
        oracle: pd_oracle,
        store_oracle: store_oracle.clone(),
    });
    let mut lock_resolver_context = ResolveLocksContext::default();
    lock_resolver_context.set_store_oracle(store_oracle);
    Ok((read_timestamp_validator, lock_resolver_context))
}

impl Client {
    /// Create a transactional [`Client`] and connect to the TiKV cluster.
    ///
    /// Because TiKV is managed by a [PD](https://github.com/pingcap/pd/) cluster, the endpoints for
    /// PD must be provided, not the TiKV nodes. It's important to include more than one PD endpoint
    /// (include all endpoints, if possible), this helps avoid having a single point of failure.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// # });
    /// ```
    pub async fn new<S: Into<String>>(pd_endpoints: Vec<S>) -> Result<Client> {
        Self::new_with_config(pd_endpoints, Config::default()).await
    }

    /// Create a transactional [`Client`] with a custom configuration, and connect to the TiKV cluster.
    ///
    /// Because TiKV is managed by a [PD](https://github.com/pingcap/pd/) cluster, the endpoints for
    /// PD must be provided, not the TiKV nodes. It's important to include more than one PD endpoint
    /// (include all endpoints, if possible), this helps avoid having a single point of failure.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # use std::time::Duration;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new_with_config(
    ///     vec!["192.168.0.100"],
    ///     Config::default().with_timeout(Duration::from_secs(60)),
    /// )
    /// .await
    /// .unwrap();
    /// # });
    /// ```
    pub async fn new_with_config<S: Into<String>>(
        pd_endpoints: Vec<S>,
        config: Config,
    ) -> Result<Client> {
        let latches = transaction_latches(&config)?;
        let pd_endpoints: Vec<String> = pd_endpoints.into_iter().map(Into::into).collect();
        let configured_keyspace = config.keyspace.as_deref().map(build_keyspace_name);
        let pd = match &configured_keyspace {
            Some(name) => {
                PdRpcClient::connect_with_keyspace(
                    &pd_endpoints,
                    config.clone(),
                    KeyMode::Txn,
                    name.clone(),
                )
                .await?
            }
            None => PdRpcClient::connect(&pd_endpoints, config.clone(), true).await?,
        };
        let pd = Arc::new(pd);
        let (read_timestamp_validator, lock_resolver_context) = store_oracle_parts(&pd).await?;
        let (keyspace, keyspace_name) = match configured_keyspace {
            Some(_) => {
                let meta = pd
                    .keyspace_meta()
                    .expect("V2 PD client retains the metadata used to build its codec");
                (keyspace_from_pd_meta(meta)?, Some(meta.name.clone()))
            }
            None => (Keyspace::Disable, None),
        };
        Ok(Client {
            snapshot_stores: snapshot_stores(&pd, keyspace, &keyspace_name, &read_timestamp_validator, &lock_resolver_context),
            pd,
            read_timestamp_validator,
            keyspace,
            keyspace_name,
            latches,
            lock_resolver_context,
            enable_async_batch_get: config.enable_async_batch_get,
            enable_async_commit: config.enable_async_commit,
            enable_one_pc: config.enable_1pc,
            io: tokio::runtime::Handle::try_current().ok(),
        })
    }

    /// Create a transactional [`Client`] that uses API V2 without adding or removing any API V2
    /// keyspace/key-mode prefix, with a custom configuration.
    ///
    /// This is intended for **server-side embedding** use cases. `config.keyspace` must be unset.
    pub async fn new_with_config_api_v2_no_prefix<S: Into<String>>(
        pd_endpoints: Vec<S>,
        config: Config,
    ) -> Result<Client> {
        if config.keyspace.is_some() {
            return Err(crate::Error::StringError(
                "config.keyspace must be unset when using api-v2-no-prefix mode".to_owned(),
            ));
        }
        let latches = transaction_latches(&config)?;

        let pd_endpoints: Vec<String> = pd_endpoints.into_iter().map(Into::into).collect();
        let pd = Arc::new(PdRpcClient::connect(&pd_endpoints, config.clone(), true).await?);
        let (read_timestamp_validator, lock_resolver_context) = store_oracle_parts(&pd).await?;
        Ok(Client {
            snapshot_stores: snapshot_stores(&pd, Keyspace::ApiV2NoPrefix, &None, &read_timestamp_validator, &lock_resolver_context),
            pd,
            read_timestamp_validator,
            keyspace: Keyspace::ApiV2NoPrefix,
            keyspace_name: None,
            latches,
            lock_resolver_context,
            enable_async_batch_get: config.enable_async_batch_get,
            enable_async_commit: config.enable_async_commit,
            enable_one_pc: config.enable_1pc,
            io: tokio::runtime::Handle::try_current().ok(),
        })
    }
}

impl<PdC: PdClient> Client<PdC> {
    /// The transaction half of client-go `tikv.NewKVStore(uuid, pdClient,
    /// spkv, tikvclient)`: a client over any PD client and the TiKV clients
    /// it routes to, such as an in-process store's. `config.keyspace` names
    /// the keyspace whose metadata `pd` loads; the PD client applies that
    /// keyspace's codec itself, as client-go's codec PD client does.
    pub async fn new_with_pd_client(pd: Arc<PdC>, config: Config) -> Result<Self> {
        let latches = transaction_latches(&config)?;
        let (read_timestamp_validator, lock_resolver_context) = store_oracle_parts(&pd).await?;
        let (keyspace, keyspace_name) = match config.keyspace.as_deref().map(build_keyspace_name) {
            Some(name) => {
                let meta = pd.load_keyspace(&name).await?;
                (keyspace_from_pd_meta(&meta)?, Some(meta.name.clone()))
            }
            None => (Keyspace::Disable, None),
        };
        Ok(Client {
            snapshot_stores: snapshot_stores(&pd, keyspace, &keyspace_name, &read_timestamp_validator, &lock_resolver_context),
            pd,
            read_timestamp_validator,
            keyspace,
            keyspace_name,
            latches,
            lock_resolver_context,
            enable_async_batch_get: config.enable_async_batch_get,
            enable_async_commit: config.enable_async_commit,
            enable_one_pc: config.enable_1pc,
            io: tokio::runtime::Handle::try_current().ok(),
        })
    }

    #[cfg(test)]
    pub(crate) fn with_keyspace_for_test(mut self, keyspace: Keyspace) -> Self {
        self.keyspace = keyspace;
        self
    }

    /// Returns whether client-side transaction latches were enabled when this
    /// client was constructed.
    pub fn is_latch_enabled(&self) -> bool {
        self.latches.is_some()
    }

    /// Close the client-owned lock resolver and transport workers.
    ///
    /// The resolver is shared by cloned clients and transactions. Closing any
    /// owner therefore cancels and joins its detached lock-cleanup tasks before
    /// retiring the shared TiKV/PD transport, matching client-go `KVStore.Close`.
    pub async fn close(self) -> Result<()> {
        close_transaction_latches(&self.latches);
        self.lock_resolver_context.close().await;
        self.pd.close().await;
        Ok(())
    }

    /// Creates a new optimistic [`Transaction`].
    ///
    /// Use the transaction to issue requests like [`get`](Transaction::get) or
    /// [`put`](Transaction::put).
    ///
    /// Write operations do not lock data in TiKV, thus the commit request may fail due to a write
    /// conflict.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let mut transaction = client.begin_optimistic().await.unwrap();
    /// // ... Issue some commands.
    /// transaction.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn begin_optimistic(&self) -> Result<Transaction<PdC>> {
        let timestamp = self.current_timestamp().await?;
        Ok(self.new_transaction(timestamp, TransactionOptions::new_optimistic()))
    }

    /// Creates a new pessimistic [`Transaction`].
    ///
    /// Write operations will lock the data until committed, thus commit requests should not suffer
    /// from write conflicts.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let mut transaction = client.begin_pessimistic().await.unwrap();
    /// // ... Issue some commands.
    /// transaction.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn begin_pessimistic(&self) -> Result<Transaction<PdC>> {
        let timestamp = self.current_timestamp().await?;
        Ok(self.new_transaction(timestamp, TransactionOptions::new_pessimistic()))
    }

    /// Create a new customized [`Transaction`].
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient, TransactionOptions};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let mut transaction = client
    ///     .begin_with_options(TransactionOptions::default().use_async_commit())
    ///     .await
    ///     .unwrap();
    /// // ... Issue some commands.
    /// transaction.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn begin_with_options(
        &self,
        options: TransactionOptions,
    ) -> Result<Transaction<PdC>> {
        options.validate()?;
        let timestamp = match options.configured_start_timestamp() {
            Some(timestamp) => timestamp,
            None => self.current_timestamp().await?,
        };
        Ok(self.new_transaction(timestamp, options))
    }

    /// [`Self::begin_with_options`] for options that carry their start
    /// timestamp ([`TransactionOptions::start_timestamp`]): nothing is
    /// awaited, so a synchronous caller needs no runtime to begin one.
    /// Options without a start timestamp are refused, since taking one from
    /// the oracle has to wait.
    pub fn begin_at_configured_timestamp(
        &self,
        options: TransactionOptions,
    ) -> Result<Transaction<PdC>> {
        options.validate()?;
        let timestamp = options.configured_start_timestamp().ok_or_else(|| {
            crate::Error::StringError(
                "begin_at_configured_timestamp needs options with a start timestamp".to_owned(),
            )
        })?;
        Ok(self.new_transaction(timestamp, options))
    }

    /// Synchronous transaction constructor when the caller already holds `timestamp`
    /// (matching client-go `KVStore.BeginWithOption(tikv.WithStartTS(ts))`).
    pub fn begin_with_start_ts(
        &self,
        timestamp: Timestamp,
        options: TransactionOptions,
    ) -> Result<Transaction<PdC>> {
        options.validate()?;
        Ok(self.new_transaction(timestamp, options))
    }

    /// Create a new [`Snapshot`] at the given [`Timestamp`].
    pub fn snapshot(&self, timestamp: Timestamp, options: TransactionOptions) -> Snapshot<PdC> {
        Snapshot::new(self.new_transaction(timestamp, options.read_only()))
    }

    /// Retrieve the current [`Timestamp`].
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let timestamp = client.current_timestamp().await.unwrap();
    /// # });
    /// ```
    pub async fn current_timestamp(&self) -> Result<Timestamp> {
        // client-go `KVStore.CurrentTimestamp` (and `Begin`): `getTimestampWithRetry`
        // on `retry.NewBackofferWithVars(context.Background(), TsoMaxBackoff, nil)`.
        let mut bo = crate::retry::RetryBackoffer::new(
            crate::async_util::Cancellation::background(),
            super::transaction::TSO_MAX_BACKOFF,
        );
        self.lock_resolver_context
            .store_oracle()
            .get_timestamp_with_retry(&self.pd, &mut bo)
            .await
    }

    /// client-go `KVStore.SetOracle`: the store's transactions, lock
    /// resolution and read validation take timestamps from `oracle` from now
    /// on, those already begun included.
    pub fn set_oracle(&self, oracle: Arc<dyn crate::oracle::Oracle>) {
        self.lock_resolver_context.store_oracle().set(oracle);
    }

    /// client-go `KVStore.GetOracle`: the installed oracle, or the store's PD
    /// oracle.
    pub fn get_oracle(&self) -> Arc<dyn crate::oracle::Oracle> {
        self.lock_resolver_context
            .store_oracle()
            .installed()
            .unwrap_or_else(|| self.read_timestamp_validator.oracle.clone())
    }

    /// Request garbage collection (GC) of the TiKV cluster.
    ///
    /// GC deletes MVCC records whose timestamp is lower than the given `safepoint`. We must guarantee
    ///  that all transactions started before this timestamp had committed. We can keep an active
    /// transaction list in application to decide which is the minimal start timestamp of them.
    ///
    /// For each key, the last mutation record (unless it's a deletion) before `safepoint` is retained.
    ///
    /// GC is performed by:
    /// 1. resolving all locks with timestamp <= `safepoint`
    /// 2. updating PD's known safepoint
    ///
    /// This is a simplified version of [GC in TiDB](https://docs.pingcap.com/tidb/stable/garbage-collection-overview).
    /// We skip the second step "delete ranges" which is an optimization for TiDB.
    pub async fn gc(&self, safepoint: Timestamp) -> Result<bool> {
        let options = ResolveLocksOptions {
            batch_size: SCAN_LOCK_BATCH_SIZE,
            ..Default::default()
        };
        self.cleanup_locks(.., &safepoint, options).await?;

        // update safepoint to PD
        // client-go's GC logs nothing when PD keeps a newer safepoint.
        let res: bool = self
            .pd
            .clone()
            .update_safepoint(safepoint.version())
            .await?;
        Ok(res)
    }

    pub async fn cleanup_locks(
        &self,
        range: impl Into<BoundRange>,
        safepoint: &Timestamp,
        options: ResolveLocksOptions,
    ) -> Result<CleanupLocksResult> {
        // scan all locks with ts <= safepoint
        let ctx = self.lock_resolver_context.clone();
        let backoff = Backoff::equal_jitter_backoff(100, 10000, 50);
        let range = range.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        let req = new_scan_lock_request(range, safepoint, options.batch_size);
        let plan = self
            .plan(req)
            .cleanup_locks(ctx.clone(), options, backoff, self.keyspace)
            .retry_multi_region(DEFAULT_REGION_BACKOFF)
            .extract_error()
            .merge(crate::request::Collect)
            .plan();
        plan.execute().await
    }

    /// Runs lock cleanup as client-go's GC range-task runner: ordered region
    /// discovery with at most `concurrency` independent range handlers.
    pub(crate) async fn cleanup_locks_with_concurrency(
        &self,
        safepoint: Timestamp,
        concurrency: usize,
        batch_size: u32,
    ) -> Result<()> {
        if concurrency == 0 {
            return Err(crate::Error::StringError(
                "GC concurrency must be greater than zero".to_owned(),
            ));
        }
        Runner::new_with_id(
            "resolve-locks-runner",
            format!("resolve-locks-runner-{}", safepoint.version()),
            self.pd.clone(),
            concurrency,
            GcResolveLocksHandler {
                client: self.clone(),
                safepoint,
                batch_size,
            },
        )
        .run_on_range(Vec::new(), Vec::new())
        .await
    }

    /// client-go `KVStore.resolveLocks`'s handler: `tikv.ResolveLocksForRange`
    /// over the store's own `NewRegionLockResolver("gc-client-go-api", s)`,
    /// resolving, region by region, every lock in `range` whose start ts is
    /// at most `max_version`, scanning `scan_limit` locks per request. The
    /// stat counts the regions completed before any error.
    pub async fn resolve_locks_for_range(
        &self,
        cancellation: Cancellation,
        max_version: &Timestamp,
        range: (Vec<u8>, Vec<u8>),
        scan_limit: u32,
    ) -> (TaskStat, Result<()>) {
        let resolver = super::gc::BaseRegionLockResolver::new("gc-client-go-api", self.clone());
        super::gc::resolve_locks_for_range(
            cancellation,
            &resolver,
            max_version.version(),
            range.0,
            range.1,
            &super::gc::new_gc_resolve_lock_max_backoff,
            scan_limit,
        )
        .await
    }

    // Note: `batch_size` must be >= expected number of locks.
    pub async fn scan_locks(
        &self,
        safepoint: &Timestamp,
        range: impl Into<BoundRange>,
        batch_size: u32,
    ) -> Result<Vec<ProtoLockInfo>> {
        let range = range.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        let req = new_scan_lock_request(range, safepoint, batch_size);
        let plan = self
            .plan(req)
            .retry_multi_region(DEFAULT_REGION_BACKOFF)
            .merge(crate::request::Collect)
            .plan();
        // API V2 transport decoding has already restored every LockInfo field
        // to client-go's logical representation.
        let locks = plan.execute().await?;
        Ok(locks
            .into_iter()
            .flat_map(|lock| {
                if lock.shared_lock_infos.is_empty() {
                    vec![lock]
                } else {
                    lock.shared_lock_infos
                }
            })
            .collect())
    }

    /// Resolves the given locks and returns any that remain live.
    ///
    /// This method retries until either all locks are resolved or the provided
    /// `backoff` is exhausted. The `timestamp` is used as the caller start
    /// timestamp when checking transaction status.
    pub async fn resolve_locks(
        &self,
        locks: Vec<ProtoLockInfo>,
        timestamp: Timestamp,
        backoff: Backoff,
    ) -> Result<Vec<ProtoLockInfo>> {
        self.resolve_locks_inner(locks, timestamp, backoff, false)
            .await
    }


    /// Runs one source `ResolveLocksWithOpts` pass for root split-region
    /// callers. The caller owns the cumulative retry budget and uses the
    /// returned minimum TTL to cap its next lock backoff.
    pub(crate) async fn resolve_locks_once_with_pessimistic_region(
        &self,
        locks: Vec<ProtoLockInfo>,
        timestamp: Timestamp,
    ) -> Result<ResolveLocksResult> {
        use crate::request::TruncateKeyspace;

        let mut lock_resolver_context = self.lock_resolver_context.clone();
        lock_resolver_context.pessimistic_region_resolve = true;
        let mut result = resolve_locks_with_context_result(
            locks.encode_keyspace(self.keyspace, KeyMode::Txn),
            timestamp,
            self.pd.clone(),
            self.keyspace,
            self.keyspace_name.as_deref(),
            lock_resolver_context,
        )
        .await?;
        result.live_locks = result.live_locks.truncate_keyspace(self.keyspace);
        Ok(result)
    }

    async fn resolve_locks_inner(
        &self,
        locks: Vec<ProtoLockInfo>,
        timestamp: Timestamp,
        mut backoff: Backoff,
        pessimistic_region_resolve: bool,
    ) -> Result<Vec<ProtoLockInfo>> {
        use crate::request::TruncateKeyspace;

        let mut live_locks = locks;
        loop {
            let mut lock_resolver_context = self.lock_resolver_context.clone();
            lock_resolver_context.pessimistic_region_resolve = pessimistic_region_resolve;
            let resolved_locks = resolve_locks_with_context(
                live_locks.encode_keyspace(self.keyspace, KeyMode::Txn),
                timestamp.clone(),
                self.pd.clone(),
                self.keyspace,
                self.keyspace_name.as_deref(),
                lock_resolver_context,
            )
            .await?;
            live_locks = resolved_locks.truncate_keyspace(self.keyspace);
            if live_locks.is_empty() {
                return Ok(live_locks);
            }

            match backoff.next_delay_duration() {
                None => return Ok(live_locks),
                Some(delay_duration) => {
                    crate::go::transport::sleep(delay_duration).await;
                }
            }
        }
    }

    /// Cleans up all keys in a range and quickly reclaim disk space.
    ///
    /// The range can span over multiple regions.
    ///
    /// Note that the request will directly delete data from RocksDB, and all MVCC will be erased.
    ///
    /// This interface is intended for special scenarios that resemble operations like "drop table" or "drop database" in TiDB.
    pub async fn unsafe_destroy_range(&self, range: impl Into<BoundRange>) -> Result<()> {
        let range = range.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        let req = new_unsafe_destroy_range_request(range);
        let plan = self
            .plan(req)
            .request_timeout(std::time::Duration::from_secs(5 * 60))
            .all_tikv_stores(DEFAULT_STORE_BACKOFF)
            .merge(crate::request::Collect)
            .plan();
        plan.execute().await
    }

    /// Delete every MVCC version in `range` immediately.
    ///
    /// This is the transactional equivalent of client-go's `KVStore.DeleteRange`.
    /// It is destructive, spans regions as needed, and can put substantial load on
    /// TiKV when invoked frequently. The returned count is the number of regions
    /// that completed successfully.
    pub async fn delete_range(&self, range: impl Into<BoundRange>) -> Result<usize> {
        self.delete_range_with_concurrency(range, DEFAULT_DELETE_RANGE_CONCURRENCY)
            .await
    }

    /// Delete every MVCC version in `range` immediately, using at most
    /// `concurrency` source-compatible range tasks at once.
    ///
    /// This corresponds to client-go's explicit `KVStore.DeleteRange`
    /// concurrency argument. Each task processes its assigned regions in
    /// order, and a failure cancels the remaining tasks.
    pub async fn delete_range_with_concurrency(
        &self,
        range: impl Into<BoundRange>,
        concurrency: usize,
    ) -> Result<usize> {
        self.run_delete_range_task(range, concurrency, false).await
    }

    /// Notify every region in `range` about a pending destructive operation
    /// without deleting its data.
    ///
    /// TiKV replicates this request through Raft with `notify_only` set. This
    /// is client-go's `NewNotifyDeleteRangeTask` behavior and is useful before
    /// a subsequent unsafe range-destruction operation.
    pub async fn notify_delete_range_with_concurrency(
        &self,
        range: impl Into<BoundRange>,
        concurrency: usize,
    ) -> Result<usize> {
        self.run_delete_range_task(range, concurrency, true).await
    }

    async fn run_delete_range_task(
        &self,
        range: impl Into<BoundRange>,
        concurrency: usize,
        notify_only: bool,
    ) -> Result<usize> {
        let (completed_regions, result) = self
            .run_delete_range_task_with_progress(range.into(), concurrency, notify_only)
            .await;
        result.map(|()| completed_regions)
    }

    pub(crate) async fn run_delete_range_task_with_progress(
        &self,
        range: BoundRange,
        concurrency: usize,
        notify_only: bool,
    ) -> (usize, Result<()>) {
        let range = range.encode_keyspace(self.keyspace, KeyMode::Txn);
        let (start_key, end_key) = range.into_keys();
        let runner = Runner::new(
            if notify_only {
                "delete-range-notify"
            } else {
                "delete-range"
            },
            self.pd.clone(),
            concurrency,
            DeleteRangeHandler {
                client: self.clone(),
                notify_only,
            },
        );
        let result = runner
            .run_on_range(start_key.into(), end_key.unwrap_or_default().into())
            .await;
        (runner.completed_regions(), result)
    }

    fn new_transaction(
        &self,
        timestamp: Timestamp,
        options: TransactionOptions,
    ) -> Transaction<PdC> {
        let options =
            options.with_config_commit_defaults(self.enable_async_commit, self.enable_one_pc);
        let mut transaction = Transaction::new_with_store_state(
            timestamp,
            Arc::clone(&self.snapshot_stores.mine().store),
            options,
            self.latches.clone(),
            self.store_visibility(),
            self.enable_async_batch_get,
        );
        if let Some(io) = &self.io {
            transaction.set_io_runtime(io.clone());
        }
        transaction
    }

    /// client-go `KVStore.GetSnapshot(ts)`: a [`KvSnapshot`] at `timestamp`
    /// with the store's lock resolver, read-timestamp validation and txn
    /// safe point, as [`Self::begin_with_options`] gives a transaction.
    pub fn kv_snapshot(&self, timestamp: Timestamp) -> KvSnapshot<PdC> {
        KvSnapshot::over_store(timestamp, Arc::clone(&self.snapshot_stores.mine().store), self.store_visibility())
    }

    /// The [`KvSnapshot`] an optimistic read-only transaction begun at
    /// `timestamp` reads through (`begin_with_options(
    /// TransactionOptions::new_optimistic().read_only())`'s `get_snapshot()`),
    /// without the transaction: that transaction's backoffs and priority,
    /// the store's lock resolver, read-timestamp validation, txn safe point
    /// and async BatchGet setting. client-go's `KVStore.GetSnapshot(ts)` for
    /// a reader that never writes, such as an autocommit point get at
    /// `u64::MAX`.
    ///
    /// It takes no transaction options: a pipelined transaction's snapshot
    /// also reads through the locks its own transaction flushed, which a
    /// snapshot without the transaction has no lock hint for.
    pub fn read_only_kv_snapshot(&self, timestamp: Timestamp) -> KvSnapshot<PdC> {
        let snapshot = self.kv_snapshot(timestamp);
        snapshot.set_enable_async_batch_get(self.enable_async_batch_get);
        snapshot
    }

    /// client-go `KVStore.CheckVisibility` as a snapshot's post-read check:
    /// client-go checks the store's txn safe point after a read returns
    /// (`KVSnapshot.Get` / `BatchGet`, `Scanner.Next`), not before it is sent,
    /// so a GC that overtakes a slow read still aborts it.
    fn store_visibility(&self) -> Option<Arc<dyn crate::SnapshotVisibilityValidator>> {
        self.snapshot_stores.mine().visibility.read().expect("visibility lock poisoned").clone()
    }

    /// Returns the injected or production PD/routing client shared by this
    /// transaction client. This remains available in ordinary builds so an
    /// embedded TiDB/UniStore owner can reuse the authoritative region cache.
    pub fn pd_client(&self) -> Arc<PdC> {
        self.pd.clone()
    }

    /// The store-owned lock-resolution context (client-go `store.GetLockResolver()`).
    pub(crate) fn lock_resolver_context(&self) -> ResolveLocksContext {
        self.lock_resolver_context.clone()
    }

    /// Go `KVStore.GetCodec`: the immutable keyspace codec selection.
    pub fn keyspace(&self) -> Keyspace {
        self.keyspace
    }

    /// Go `KVStore.GetCodec().GetKeyspaceMeta().GetName`.
    pub fn keyspace_name(&self) -> Option<&str> {
        self.keyspace_name.as_deref()
    }

    pub(crate) fn attach_safe_point_cache(&self, cache: Arc<crate::tikv::TxnSafePointCache>) {
        for thread in &self.snapshot_stores.threads {
            *thread.0.visibility.write().expect("visibility lock poisoned") =
                Some(Arc::new(StoreVisibility(Arc::clone(&cache))));
        }
    }

    fn plan<Req: KvRequest>(&self, request: Req) -> PlanBuilder<PdC, Dispatch<Req>, NoTarget> {
        PlanBuilder::new(self.pd.clone(), self.keyspace, request)
            .keyspace_name_option(self.keyspace_name.as_deref())
    }
}

struct DeleteRangeHandler<PdC: PdClient = PdRpcClient> {
    client: Client<PdC>,
    notify_only: bool,
}

impl<PdC: PdClient> Clone for DeleteRangeHandler<PdC> {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            notify_only: self.notify_only,
        }
    }
}

struct GcResolveLocksHandler<PdC: PdClient = PdRpcClient> {
    client: Client<PdC>,
    safepoint: Timestamp,
    batch_size: u32,
}

impl<PdC: PdClient> Clone for GcResolveLocksHandler<PdC> {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            safepoint: self.safepoint.clone(),
            batch_size: self.batch_size,
        }
    }
}

#[async_trait]
impl<PdC: PdClient> RangeTaskHandler for GcResolveLocksHandler<PdC> {
    async fn handle(
        &self,
        cancellation: Cancellation,
        range: (Vec<u8>, Vec<u8>),
    ) -> (TaskStat, Result<()>) {
        self.client
            .resolve_locks_for_range(cancellation, &self.safepoint, range, self.batch_size)
            .await
    }
}

#[async_trait]
impl<PdC: PdClient> RangeTaskHandler for DeleteRangeHandler<PdC> {
    async fn handle(
        &self,
        cancellation: Cancellation,
        range: (Vec<u8>, Vec<u8>),
    ) -> (TaskStat, Result<()>) {
        let mut stat = TaskStat::default();
        let regions = region_stream_for_range(range, self.client.pd.as_ref());
        futures::pin_mut!(regions);

        while let Some(region) = regions.next().await {
            if cancellation.is_cancelled() {
                return (
                    stat,
                    Err(crate::Error::StringError("range task cancelled".to_owned())),
                );
            }
            let ((start_key, end_key), _) = match region {
                Ok(region) => region,
                Err(error) => return (stat, Err(error)),
            };
            let range = BoundRange::from((start_key, end_key));
            let request = delete_range_request(range, self.notify_only);
            match self
                .client
                .plan(request)
                .retry_multi_region_with_retry_backoffer(delete_range_retry_backoffer(
                    cancellation.clone(),
                ))
                .merge(crate::request::Collect)
                .plan()
                .execute()
                .await
            {
                Ok(completed_regions) => stat.completed_regions += completed_regions,
                Err(error) => return (stat, Err(error)),
            }
        }
        (stat, Ok(()))
    }
}

fn transaction_latches(config: &Config) -> Result<Option<Arc<LatchesScheduler>>> {
    let latches = config.txn_local_latches;
    if !latches.enabled {
        return Ok(None);
    }
    if latches.capacity == 0 {
        return Err(crate::Error::StringError(
            "txn-local-latches.capacity can not be 0".to_owned(),
        ));
    }
    Ok(Some(LatchesScheduler::new(latches.capacity)))
}

fn close_transaction_latches(latches: &Option<Arc<LatchesScheduler>>) {
    if let Some(latches) = latches {
        latches.close();
    }
}

#[cfg(test)]
mod latch_config_tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn a_client_over_any_pd_client_runs_transactions() {
        // client-go builds a KVStore over any pd.Client and tikv.Client; the
        // transaction client here runs over client-go's mock PD and store.
        let (_client, cluster, pd) =
            crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        crate::mock::mocktikv::bootstrap_with_single_store(&cluster);
        let client = Client::new_with_pd_client(Arc::new(pd), Config::default())
            .await
            .unwrap();

        let mut writer = client.begin_optimistic().await.unwrap();
        writer.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
        writer.commit().await.unwrap();

        let mut reader = client.begin_optimistic().await.unwrap();
        assert_eq!(
            reader.get(b"k".to_vec()).await.unwrap(),
            Some(b"v".to_vec())
        );
        reader.rollback().await.unwrap();
        let snapshot = client.snapshot(
            client.current_timestamp().await.unwrap(),
            TransactionOptions::new_optimistic(),
        );
        drop(snapshot);
    }

    /// A begin whose options carry the start timestamp is synchronous and
    /// opens the transaction `begin_with_options` opens; without one it is
    /// refused rather than waiting on the oracle.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_begin_at_a_configured_timestamp_matches_begin_with_options() {
        let (_client, cluster, pd) =
            crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        crate::mock::mocktikv::bootstrap_with_single_store(&cluster);
        let client = Client::new_with_pd_client(Arc::new(pd), Config::default())
            .await
            .unwrap();
        let mut writer = client.begin_optimistic().await.unwrap();
        writer.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
        writer.commit().await.unwrap();

        let start = client.current_timestamp().await.unwrap();
        let options = || {
            TransactionOptions::new_optimistic()
                .read_only()
                .start_timestamp(start)
        };
        let sync_begun = client.begin_at_configured_timestamp(options()).unwrap();
        let async_begun = client.begin_with_options(options()).await.unwrap();
        assert_eq!(sync_begun.start_timestamp(), async_begun.start_timestamp());
        assert_eq!(
            sync_begun.get(b"k".to_vec()).await.unwrap(),
            async_begun.get(b"k".to_vec()).await.unwrap()
        );
        assert_eq!(sync_begun.get(b"k".to_vec()).await.unwrap(), Some(b"v".to_vec()));
        drop(sync_begun);
        drop(async_begun);

        assert!(client
            .begin_at_configured_timestamp(TransactionOptions::new_optimistic())
            .is_err());
    }

    /// client-go `KVStore.GetSnapshot`: the snapshot reads through the store's
    /// lock resolver (an abandoned transaction's expired lock is rolled back
    /// and the committed value read) and checks the store's txn safe point
    /// after the read (`KVSnapshot.Get` -> `KVStore.CheckVisibility`).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_kv_snapshot_reads_through_the_stores_lock_resolver_and_safe_point() {
        let (_client, cluster, pd) =
            crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        crate::mock::mocktikv::bootstrap_with_single_store(&cluster);
        let client = Client::new_with_pd_client(Arc::new(pd), Config::default())
            .await
            .unwrap();
        let mut writer = client.begin_optimistic().await.unwrap();
        writer.put(b"k".to_vec(), b"v1".to_vec()).await.unwrap();
        writer.commit().await.unwrap();
        let abandoned = client.current_timestamp().await.unwrap().version();
        assert!(crate::mock::mocktikv::must_prewrite(
            &cluster.engine(),
            &crate::mock::mocktikv::put_mutations(&[(b"k", b"v2")]),
            "k",
            abandoned,
            0,
        ));

        let snapshot: crate::KvSnapshot<_> = client.kv_snapshot(Timestamp::from_version(u64::MAX));
        assert_eq!(
            snapshot.get(b"k".to_vec()).await.unwrap(),
            Some(b"v1".to_vec())
        );

        let read_timestamp = client.current_timestamp().await.unwrap();
        client.attach_safe_point_cache(Arc::new(crate::tikv::TxnSafePointCache::new(
            read_timestamp.version() + 1,
            std::time::Instant::now(),
        )));
        let snapshot = client.kv_snapshot(read_timestamp);
        assert!(matches!(
            snapshot.get(b"k".to_vec()).await.unwrap_err(),
            crate::Error::TransactionAbortedByGc(_)
        ));
    }

    /// A snapshot read without a transaction is configured as the snapshot an
    /// optimistic read-only transaction reads through (TiDB's with its drop
    /// check, or the client default), and reads as it does, at `u64::MAX` as
    /// at a timestamp, then checking the store's txn safe point. Lock
    /// resolution: `a_read_only_snapshot_resolves_a_secondary_lock_as_a_begun_transaction_does`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_read_only_snapshot_is_the_snapshot_a_begun_read_only_transaction_reads() {
        let (_client, cluster, pd) =
            crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        crate::mock::mocktikv::bootstrap_with_single_store(&cluster);
        let client = Client::new_with_pd_client(Arc::new(pd), Config::default())
            .await
            .unwrap();
        let mut writer = client.begin_optimistic().await.unwrap();
        writer.put(b"k".to_vec(), b"v1".to_vec()).await.unwrap();
        writer.commit().await.unwrap();

        for options in [
            TransactionOptions::new_optimistic()
                .drop_check(crate::CheckLevel::Warn)
                .read_only(),
            TransactionOptions::new_optimistic().read_only(),
        ] {
            for version in [
                u64::MAX,
                client.current_timestamp().await.unwrap().version(),
            ] {
                let timestamp = Timestamp::from_version(version);
                let begun = client
                    .begin_at_configured_timestamp(options.clone().start_timestamp(timestamp))
                    .unwrap();
                let snapshot = client.read_only_kv_snapshot(timestamp);
                assert_eq!(
                    snapshot.settings_fingerprint(),
                    begun.get_snapshot().settings_fingerprint()
                );
            }
        }

        let snapshot = client.read_only_kv_snapshot(Timestamp::from_version(u64::MAX));
        assert_eq!(
            snapshot.get(b"k".to_vec()).await.unwrap(),
            Some(b"v1".to_vec())
        );
        assert_eq!(snapshot.get(b"missing".to_vec()).await.unwrap(), None);

        let read_timestamp = client.current_timestamp().await.unwrap();
        client.attach_safe_point_cache(Arc::new(crate::tikv::TxnSafePointCache::new(
            read_timestamp.version() + 1,
            std::time::Instant::now(),
        )));
        let snapshot = client.read_only_kv_snapshot(read_timestamp);
        assert!(matches!(
            snapshot.get(b"k".to_vec()).await.unwrap_err(),
            crate::Error::TransactionAbortedByGc(_)
        ));
    }

    /// A store holding `k` = `v1`, on which an abandoned transaction (TTL 0)
    /// has prewritten `mutations` with primary `primary`.
    async fn store_with_an_abandoned_prewrite(
        mutations: &[(&[u8], &[u8])],
        primary: &str,
    ) -> Client<crate::mock::mocktikv::MockPdClient> {
        let (_client, cluster, pd) =
            crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        crate::mock::mocktikv::bootstrap_with_single_store(&cluster);
        let client = Client::new_with_pd_client(Arc::new(pd), Config::default())
            .await
            .unwrap();
        let mut writer = client.begin_optimistic().await.unwrap();
        writer.put(b"k".to_vec(), b"v1".to_vec()).await.unwrap();
        writer.commit().await.unwrap();
        let abandoned = client.current_timestamp().await.unwrap().version();
        assert!(crate::mock::mocktikv::must_prewrite(
            &cluster.engine(),
            &crate::mock::mocktikv::put_mutations(mutations),
            primary,
            abandoned,
            0,
        ));
        client
    }

    /// An interceptor recording every request it sees, lock resolution's
    /// included: its label, and for a Get the number of locks it tells TiKV
    /// are resolved (`Context.resolved_locks`).
    fn request_recorder(
        requests: &Arc<std::sync::Mutex<Vec<String>>>,
    ) -> crate::RpcInterceptorHandle {
        let requests = requests.clone();
        crate::new_rpc_interceptor("record-requests", move |_, request, next| {
            let resolved = request
                .as_any()
                .downcast_ref::<crate::proto::kvrpcpb::GetRequest>()
                .map(|get| get.context.clone().unwrap_or_default().resolved_locks.len());
            requests.lock().unwrap().push(match resolved {
                Some(resolved) => format!("{} resolved={resolved}", request.label()),
                None => request.label().to_owned(),
            });
            Box::pin(next()) as futures::future::BoxFuture<'_, crate::RpcDispatchResult>
        })
    }

    /// Reads `k` at `u64::MAX` through a fresh store's snapshot (or a begun
    /// read-only transaction's), and the requests it sent. The read runs on
    /// its own thread: one that cannot get past a lock (a broken resolver)
    /// retries until its backoff runs out, so it fails the test after ten
    /// seconds instead.
    fn max_ts_read_of_k(
        mutations: &'static [(&'static [u8], &'static [u8])],
        primary: &'static str,
        through_a_transaction: bool,
    ) -> (Option<Vec<u8>>, Vec<String>) {
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let read =
                runtime.block_on(read_k_at_max_ts(mutations, primary, through_a_transaction));
            let _ = sender.send(read);
        });
        receiver
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the read did not get past the lock within ten seconds")
    }

    async fn read_k_at_max_ts(
        mutations: &[(&[u8], &[u8])],
        primary: &str,
        through_a_transaction: bool,
    ) -> (Option<Vec<u8>>, Vec<String>) {
        let client = store_with_an_abandoned_prewrite(mutations, primary).await;
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let max = Timestamp::from_version(u64::MAX);
        let value = if through_a_transaction {
            let mut begun = client
                .begin_at_configured_timestamp(
                    TransactionOptions::new_optimistic()
                        .read_only()
                        .start_timestamp(max),
                )
                .unwrap();
            begun.add_rpc_interceptor(request_recorder(&requests));
            begun.get(b"k".to_vec()).await.unwrap()
        } else {
            let snapshot = client.read_only_kv_snapshot(max);
            snapshot.add_rpc_interceptor(request_recorder(&requests));
            snapshot.get(b"k".to_vec()).await.unwrap()
        };
        let requests = requests.lock().unwrap().clone();
        (value, requests)
    }

    /// A max-TS snapshot read of `k` that meets a secondary lock of an
    /// abandoned transaction (primary `p`, TTL 0) checks the primary's
    /// status, which rolls the transaction back, and retries the Get with
    /// that lock marked resolved (client-go `ResolveLocksForRead`), reading
    /// the committed value -- the requests and answer of a begun read-only
    /// transaction's read, each on its own store.
    #[test]
    fn a_read_only_snapshot_resolves_a_secondary_lock_as_a_begun_transaction_does() {
        let mutations: &'static [(&[u8], &[u8])] = &[(b"p", b"vp"), (b"k", b"v2")];
        let (value, requests) = max_ts_read_of_k(mutations, "p", false);
        assert_eq!(value, Some(b"v1".to_vec()));
        assert_eq!(
            requests,
            [
                "kv_get resolved=0",
                "kv_check_txn_status",
                "kv_get resolved=1"
            ]
        );
        assert_eq!(max_ts_read_of_k(mutations, "p", true), (value, requests));
    }

    /// UniStore at max TS: a key locked as its own primary answers its
    /// preceding committed value without reporting the lock, so the read
    /// resolves nothing. (The secondary-lock test covers lock resolution.)
    #[test]
    fn unistore_reads_past_a_keys_own_primary_lock_at_max_ts() {
        let mutations: &'static [(&[u8], &[u8])] = &[(b"k", b"v2")];
        let (value, requests) = max_ts_read_of_k(mutations, "k", false);
        assert_eq!(value, Some(b"v1".to_vec()));
        assert_eq!(requests, ["kv_get resolved=0"]);
        assert_eq!(max_ts_read_of_k(mutations, "k", true), (value, requests));
    }

    /// client-go `KVStore.SetOracle`: the store's timestamps come from the
    /// installed oracle -- the client's, a transaction's start and commit
    /// timestamps -- and `GetOracle` answers it.
    /// client-go binds a transaction's RPC interceptor to the caller's context
    /// (`KVTxn.Commit`), and commits the secondaries on `store.Ctx()`: the
    /// interceptor sees the primary's commit, not the detached secondaries'.
    #[tokio::test(flavor = "multi_thread")]
    async fn detached_secondary_commits_run_without_the_transactions_interceptor() {
        let (_client, cluster, pd) =
            crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        crate::mock::mocktikv::bootstrap_with_single_store(&cluster);
        let client = Client::new_with_pd_client(Arc::new(pd), Config::default())
            .await
            .unwrap();
        let commits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = commits.clone();
        let interceptor = crate::new_rpc_interceptor("count-commits", move |_, request, next| {
            if request.label() == "kv_commit" {
                observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            Box::pin(next()) as futures::future::BoxFuture<'_, crate::RpcDispatchResult>
        });

        let mut transaction = client.begin_optimistic().await.unwrap();
        transaction.set_rpc_interceptor(interceptor);
        for key in [b"a".to_vec(), b"b".to_vec(), b"c".to_vec()] {
            transaction.put(key, b"v".to_vec()).await.unwrap();
        }
        transaction.commit().await.unwrap();
        // The secondaries commit in the background; give them time to land.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let mut reader = client.begin_optimistic().await.unwrap();
        assert_eq!(
            reader.get(b"c".to_vec()).await.unwrap(),
            Some(b"v".to_vec())
        );
        reader.rollback().await.unwrap();

        assert_eq!(commits.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    /// client-go's `KVStore.oracle` is a PD oracle: every timestamp the store
    /// hands out passes through it and becomes its last timestamp, which read
    /// validation (`ValidateReadTS`) and low-resolution reads use. A store
    /// timestamp that bypassed it made the next read at that timestamp fetch
    /// another TSO to validate.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_stores_timestamps_pass_through_its_pd_oracle() {
        let (_client, cluster, pd) =
            crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        crate::mock::mocktikv::bootstrap_with_single_store(&cluster);
        let client = Client::new_with_pd_client(Arc::new(pd), Config::default())
            .await
            .unwrap();
        let global = crate::oracle::OracleOption {
            txn_scope: crate::oracle::GLOBAL_TXN_SCOPE.into(),
        };
        for _ in 0..3 {
            let timestamp = client.current_timestamp().await.unwrap().version();
            assert_eq!(
                client
                    .get_oracle()
                    .get_low_resolution_timestamp(&global)
                    .await
                    .unwrap(),
                timestamp
            );
        }
        let mut txn = client.begin_optimistic().await.unwrap();
        assert_eq!(
            client
                .get_oracle()
                .get_low_resolution_timestamp(&global)
                .await
                .unwrap(),
            txn.start_timestamp().version()
        );
        txn.rollback().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn set_oracle_supplies_the_stores_timestamps() {
        let (_client, cluster, pd) =
            crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        crate::mock::mocktikv::bootstrap_with_single_store(&cluster);
        let client = Client::new_with_pd_client(Arc::new(pd), Config::default())
            .await
            .unwrap();
        let ahead_ms = 10 * 60 * 1000;
        let oracle = crate::oracle::oracles::MockOracle::new();
        oracle.add_offset_milliseconds(ahead_ms as i64);
        client.set_oracle(Arc::new(oracle));
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let ahead =
            |ts: u64| crate::oracle::extract_physical(ts) as u64 >= now_ms + ahead_ms - 1000;

        assert!(ahead(client.current_timestamp().await.unwrap().version()));
        let installed = client
            .get_oracle()
            .get_timestamp(&crate::oracle::OracleOption::default())
            .await
            .unwrap();
        assert!(ahead(installed));
        let mut txn = client.begin_optimistic().await.unwrap();
        assert!(ahead(txn.start_timestamp().version()));
        txn.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
        let commit_ts = txn.commit().await.unwrap().unwrap();
        assert!(ahead(commit_ts.version()));
    }

    /// client-go's lock resolver judges a lock's TTL by `store.GetOracle()`:
    /// a lock alive by PD's clock has expired by an oracle ten minutes ahead,
    /// so a reader rolls it back at once instead of waiting it out.
    #[tokio::test(flavor = "multi_thread")]
    async fn lock_resolution_judges_ttl_by_the_stores_oracle() {
        use crate::store::KvClient as _;
        let (rpc, cluster, pd) = crate::mock::mocktikv::new_tikv_and_pd_client("", None).unwrap();
        crate::mock::mocktikv::bootstrap_with_single_store(&cluster);
        let pd = Arc::new(pd);
        let client = Client::new_with_pd_client(pd.clone(), Config::default())
            .await
            .unwrap();
        let start_ts = pd.clone().get_timestamp().await.unwrap().version();
        let region = pd.region_for_key(&b"k".to_vec().into()).await.unwrap();
        let prewrite = crate::proto::kvrpcpb::PrewriteRequest {
            context: Some(crate::proto::kvrpcpb::Context {
                region_id: region.region.id,
                region_epoch: region.region.region_epoch.clone(),
                peer: region.leader.clone(),
                ..Default::default()
            }),
            mutations: vec![crate::proto::kvrpcpb::Mutation {
                op: crate::proto::kvrpcpb::Op::Put as i32,
                key: b"k".to_vec(),
                value: b"v".to_vec(),
                ..Default::default()
            }],
            primary_lock: b"k".to_vec(),
            start_version: start_ts,
            lock_ttl: 60_000,
            ..Default::default()
        };
        rpc.dispatch(&prewrite).await.unwrap();

        let oracle = crate::oracle::oracles::MockOracle::new();
        oracle.add_offset_milliseconds(10 * 60 * 1000);
        client.set_oracle(Arc::new(oracle));
        let mut reader = client.begin_optimistic().await.unwrap();
        let value =
            tokio::time::timeout(std::time::Duration::from_secs(5), reader.get(b"k".to_vec()))
                .await
                .expect("the expired lock is resolved, not waited out")
                .unwrap();
        assert_eq!(value, None, "the abandoned prewrite was rolled back");
        reader.rollback().await.unwrap();
    }

    #[test]
    fn transaction_latches_are_disabled_by_default_and_validate_capacity() {
        assert!(transaction_latches(&Config::default()).unwrap().is_none());

        let invalid = Config::default().with_txn_local_latches(0);
        let error = match transaction_latches(&invalid) {
            Ok(_) => panic!("zero latch capacity must be rejected"),
            Err(error) => error,
        };
        assert_eq!(error.to_string(), "txn-local-latches.capacity can not be 0");

        let valid = Config::default().with_txn_local_latches(7);
        assert!(transaction_latches(&valid).unwrap().is_some());
    }

    #[test]
    fn source_store_close_closes_shared_transaction_latches() {
        let latches = transaction_latches(&Config::default().with_txn_local_latches(7)).unwrap();
        let retained = latches.as_ref().unwrap().clone();
        close_transaction_latches(&latches);
        assert!(retained.is_closed());
    }

    #[test]
    fn delete_range_uses_client_go_per_region_retry_budget() {
        let backoffer = delete_range_retry_backoffer(Cancellation::default());
        assert_eq!(
            backoffer.max_sleep_ms(),
            DELETE_RANGE_ONE_REGION_MAX_BACKOFF_MS
                * (backoffer.variables().backoff_weight.max(1) as u64)
        );
    }

    #[test]
    fn delete_range_request_preserves_bounds_and_notify_mode() {
        let destructive =
            delete_range_request(BoundRange::from("a".to_owned().."z".to_owned()), false);
        assert_eq!(destructive.start_key, b"a");
        assert_eq!(destructive.end_key, b"z");
        assert!(!destructive.notify_only);

        let notify = delete_range_request(BoundRange::from("a".to_owned().."z".to_owned()), true);
        assert_eq!(notify.start_key, b"a");
        assert_eq!(notify.end_key, b"z");
        assert!(notify.notify_only);
    }
}
