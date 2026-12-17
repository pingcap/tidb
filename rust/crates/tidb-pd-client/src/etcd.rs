// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The etcd v3 KV/Watch surface PD serves on its own client port.
//!
//! TiDB reaches etcd through exactly these addresses: `pkg/store/etcd.go`
//! `NewEtcdCli` builds its `clientv3` from `store.EtcdAddrs()`, which are the
//! PD endpoints the node's store dials for `pdpb.PD`. PD embeds a real etcd
//! server, so `etcdserverpb.KV` and `etcdserverpb.Watch` answer on the same
//! port — no second discovery. A node holds one [`EtcdClient`], as Go's
//! domain holds one `etcdClient`.
//!
//! Like Go's `clientv3.Client`, which starts goroutines on the one scheduler
//! and multiplexes its calls, watches and keep-alives over one connection per
//! endpoint, everything here runs on the process's I/O runtime
//! ([`IoRuntime`]), given when the client is built:
//!
//! * [`EtcdClient`]'s synchronous calls wait through [`IoRuntime::block_on`]:
//!   the caller polls the call, parks, and the reply wakes it; no call waits
//!   behind another. Each call tries the configured endpoints in order, each
//!   attempt within the call's own deadline (Go's `context.WithTimeout` at the
//!   call site), and drops a connection that failed, so a restarted PD is
//!   picked up on the next call rather than poisoning the client.
//! * [`EtcdWatcher`] and [`EtcdLeaseSession`] are tasks on that runtime over
//!   the client's connections. A watch hands its responses to its consumer
//!   through a bounded queue drained on the runtime's blocking pool, so a slow
//!   consumer never holds a worker; one that falls behind makes its watch
//!   stop reading and resume from its revision once it has caught up.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::{Condvar, Mutex};
use std::time::Duration;

use etcd_client::{
    Client as RawEtcdClient, Compare, CompareOp, ConnectOptions, DeleteOptions,
    Error as RawEtcdError, EventType, GetOptions, PutOptions, SortOrder, SortTarget, Txn, TxnOp,
    TxnOpResponse,
};
use tidb_log::{Field, Value};
pub use tikv_client::IoRuntime;
use tikv_client::io_runtime::enter_tenant;
use tokio::sync::{watch, Notify};

use crate::ClusterSecurity;

/// Exact generated method path for the schema-version PUT.
pub const ETCD_PUT_PATH: &str = "/etcdserverpb.KV/Put";
/// Exact generated method path for reading one key back.
pub const ETCD_RANGE_PATH: &str = "/etcdserverpb.KV/Range";
/// Exact generated method path for the watch stream.
pub const ETCD_WATCH_PATH: &str = "/etcdserverpb.Watch/Watch";

/// Go `pkg/util/etcd.KeyOpDefaultTimeout`.
pub const KEY_OP_DEFAULT_TIMEOUT: Duration = Duration::from_secs(2);
/// Go `pkg/util/etcd.KeyOpDefaultRetryCnt`.
pub const KEY_OP_DEFAULT_RETRY_CNT: usize = 5;
/// Go `pkg/util/etcd.KeyOpRetryInterval`.
pub const KEY_OP_RETRY_INTERVAL: Duration = Duration::from_millis(30);

/// The etcd key TiDB publishes the cluster's schema version under.
///
/// Source of truth: `pkg/ddl/util/util.go` `DDLGlobalSchemaVersion`.
pub const DDL_GLOBAL_SCHEMA_VERSION_KEY: &str = tidb_ddl_util::DDL_GLOBAL_SCHEMA_VERSION;

/// The etcd key TiDB notifies privilege changes on.
///
/// Source of truth: `pkg/domain/domain.go` `privilegeKey`, watched by
/// `Domain.LoadPrivilegeLoop` and written by `Domain.notifyUpdatePrivilege`.
/// Unlike the schema-version key this one carries no state -- the value is a
/// `PrivilegeEvent` message and every reader reloads from `mysql.*` itself --
/// so a node that misses an event loses nothing but time.
pub const PRIVILEGE_UPDATE_KEY: &str = "/tidb/privilege";

/// The etcd key TiDB notifies `SET GLOBAL` changes on.
///
/// Source of truth: `pkg/domain/domain.go` `sysVarCacheKey` ("/tidb/sysvars"),
/// watched by `Domain.LoadSysVarCacheLoop` and written by
/// `Domain.NotifyUpdateSysVarCache` -- which Go's own `SetGlobalSysVar`
/// (`pkg/session/session.go`) calls right after it `REPLACE INTO
/// mysql.global_variables`s the row, in the same call path rather than
/// leaving it to the loop's own ticker. Like the privilege key, the value
/// carries no state; every reader reloads the whole table from `mysql.*`
/// on any write to this key, and `LoadSysVarCacheLoop`'s 30-second ticker is
/// the fallback for a watch event a reader missed.
pub const SYSVAR_UPDATE_KEY: &str = "/tidb/sysvars";

/// Why an etcd call or watch could not be completed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EtcdError {
    /// The server confirmed that a lease no longer exists (TTL is zero).
    LeaseExpired,
    /// A configured endpoint is not a plaintext URI this client can dial.
    InvalidEndpoint {
        /// The endpoint as configured.
        endpoint: String,
        /// Why it was refused.
        message: String,
    },
    /// No endpoint was configured at all.
    NoEndpoint,
    /// The client was closed.
    Closed,
    /// Every configured endpoint failed, with the last failure retained.
    Unreachable {
        /// The endpoint whose failure is reported.
        endpoint: String,
        /// The gRPC status code identity, or `timeout`.
        code: String,
        /// The failure detail.
        message: String,
    },
    /// etcd answered, but not with the shape this key's contract requires.
    UnexpectedResponse(String),
}

impl std::fmt::Display for EtcdError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::LeaseExpired => formatter.write_str("etcd lease expired"),
            Self::InvalidEndpoint { endpoint, message } => {
                write!(formatter, "invalid etcd endpoint {endpoint}: {message}")
            }
            Self::NoEndpoint => formatter.write_str("no etcd endpoint was configured"),
            Self::Closed => formatter.write_str("the etcd client is closed"),
            Self::Unreachable {
                endpoint,
                code,
                message,
            } => write!(formatter, "etcd {endpoint} unreachable ({code}): {message}"),
            Self::UnexpectedResponse(message) => {
                write!(formatter, "unexpected etcd response: {message}")
            }
        }
    }
}

impl std::error::Error for EtcdError {}

/// Go `clientv3.Config.Endpoints`: a configured PD client URL, with
/// `http://` added to a bare `host:port`.
fn normalize_endpoint(endpoint: &str) -> Result<String, EtcdError> {
    let invalid = |message: String| EtcdError::InvalidEndpoint {
        endpoint: endpoint.to_owned(),
        message,
    };
    if endpoint.is_empty() {
        return Err(invalid("endpoint is empty".to_owned()));
    }
    if endpoint.contains("://")
        && !endpoint.starts_with("http://")
        && !endpoint.starts_with("https://")
    {
        return Err(invalid(
            "only http and https endpoints are supported".to_owned(),
        ));
    }
    let normalized = if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
        endpoint.to_owned()
    } else {
        format!("http://{endpoint}")
    };
    tonic::transport::Endpoint::from_shared(normalized.clone())
        .map_err(|error| invalid(error.to_string()))?;
    Ok(normalized)
}

/// The configured endpoints, normalized, first occurrence kept, optionally
/// sorted.
fn normalize_endpoints<I, S>(endpoints: I, sort: bool) -> Result<Vec<String>, EtcdError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut normalized = Vec::new();
    let mut seen = HashSet::new();
    for endpoint in endpoints {
        let endpoint = normalize_endpoint(endpoint.as_ref())?;
        if seen.insert(endpoint.clone()) {
            normalized.push(endpoint);
        }
    }
    if sort {
        normalized.sort();
    }
    Ok(normalized)
}

/// One etcd key/value together with the MVCC fields election algorithms use.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EtcdKeyValue {
    /// Key bytes.
    pub key: Vec<u8>,
    /// Value bytes.
    pub value: Vec<u8>,
    /// Revision that first created this key.
    pub create_revision: i64,
    /// Revision of the most recent mutation.
    pub mod_revision: i64,
    /// Attached lease ID, or zero when unleased.
    pub lease: i64,
}

/// Result of an atomic create-if-absent transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EtcdCreateOrGet {
    /// Whether the transaction created the requested key.
    pub created: bool,
    /// The existing key observed by the transaction when `created` is false.
    pub existing: Option<EtcdKeyValue>,
}

/// What every handle of one [`EtcdClient::connect`] shares, as a Go
/// `clientv3.Client` shares its `grpc.ClientConn`: the I/O runtime its calls,
/// watches and lease sessions run on, and one connection per endpoint.
struct EtcdConnections {
    io: IoRuntime,
    endpoints: Vec<String>,
    /// Bounds a dial (Go `clientv3.Config.DialTimeout`); a call's own deadline
    /// bounds the call.
    connect_timeout: Duration,
    security: Arc<ClusterSecurity>,
    clients: Mutex<HashMap<String, EtcdConnection>>,
    /// Numbers every connection opened, so a failure seen on one evicts
    /// that connection and never its replacement.
    opened: AtomicU64,
}

/// One cached connection to an endpoint, with the number it was opened as.
#[derive(Clone)]
struct EtcdConnection {
    generation: u64,
    client: RawEtcdClient,
}

impl EtcdConnections {
    fn new(
        endpoints: Vec<String>,
        connect_timeout: Duration,
        security: Arc<ClusterSecurity>,
        io: IoRuntime,
    ) -> Arc<Self> {
        Arc::new(Self {
            io,
            endpoints,
            connect_timeout,
            security,
            clients: Mutex::new(HashMap::new()),
            opened: AtomicU64::new(0),
        })
    }

    fn lock(&self) -> tidb_goruntime::sync::MutexGuard<'_, HashMap<String, EtcdConnection>> {
        self.clients
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The connection to `endpoint`, opened on first use. The lock covers the
    /// map only: a slow dial never holds up another call.
    async fn client(&self, endpoint: &str) -> Result<EtcdConnection, EtcdError> {
        if let Some(client) = self.lock().get(endpoint) {
            return Ok(client.clone());
        }
        let options = etcd_connect_options_with_tls(
            endpoint,
            &self.security,
            ConnectOptions::new().with_connect_timeout(self.connect_timeout),
        )?;
        let client = RawEtcdClient::connect([strip_scheme(endpoint)], Some(options))
            .await
            .map_err(|error| EtcdError::Unreachable {
                endpoint: endpoint.to_owned(),
                code: "connect".to_owned(),
                message: error.to_string(),
            })?;
        let generation = self.opened.fetch_add(1, Ordering::AcqRel) + 1;
        Ok(self
            .lock()
            .entry(endpoint.to_owned())
            .or_insert(EtcdConnection { generation, client })
            .clone())
    }

    /// Drops the connection to `endpoint` opened as `generation` after a call failed on it with a
    /// transport error ([`connection_failed`]); the next call opens a fresh
    /// one. Only that connection: a call that held an older connection and
    /// fails late leaves the one opened since in place, with the watches
    /// and lease sessions already moved onto it.
    fn forget(&self, endpoint: &str, generation: u64) {
        let mut clients = self.lock();
        if clients
            .get(endpoint)
            .is_some_and(|cached| cached.generation == generation)
        {
            clients.remove(endpoint);
        }
    }
}

struct EtcdClientShared {
    connections: Arc<EtcdConnections>,
    timeout: Duration,
    /// Go `clientv3.Client.Close` cancels the client's context: calls in
    /// flight and every later call answer [`EtcdError::Closed`].
    closed: watch::Sender<bool>,
}

/// A bounded synchronous etcd KV client over the PD endpoints.
///
/// Cloning shares the client; the last handle dropped closes it. There is no
/// owner/handle distinction, because nothing here holds a stream whose
/// ownership has to be resolved at shutdown.
#[derive(Clone)]
pub struct EtcdClient {
    shared: Arc<EtcdClientShared>,
    namespace: Vec<u8>,
}

impl std::fmt::Debug for EtcdClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EtcdClient")
            .field("endpoints", &self.shared.connections.endpoints)
            .field("timeout", &self.shared.timeout)
            .finish_non_exhaustive()
    }
}

impl EtcdClient {
    /// Go `etcd.SetEtcdCliByNamespace`: wrap this client's KV and watches.
    /// Existing clones retain their namespace, as Go's saved unprefixed KV does.
    /// Prefixes compose without adding a separator. Lease IDs and keepalive/
    /// revoke operations are unchanged; attached keys are scoped by the KV calls.
    pub fn set_etcd_cli_by_namespace(&mut self, namespace_prefix: &str) {
        self.namespace.extend_from_slice(namespace_prefix.as_bytes());
    }

    /// Go `namespace.prefixInterval`: prefix the request key.
    fn namespace_key(&self, key: &[u8]) -> Vec<u8> {
        let mut encoded = Vec::with_capacity(self.namespace.len() + key.len());
        encoded.extend_from_slice(&self.namespace);
        encoded.extend_from_slice(key);
        encoded
    }

    /// Go `kvPrefix.unprefixGetResponse`: restore a logical response key.
    fn strip_namespace(&self, key: &mut Vec<u8>) {
        strip_namespace(&self.namespace, key);
    }

    /// The tenant the client's tasks work for: its namespace, the keyspace's
    /// etcd prefix (empty for the cluster-wide client).
    fn tenant(&self) -> Arc<str> {
        String::from_utf8_lossy(&self.namespace).into()
    }

    /// A client over the PD endpoints whose calls, watches and lease sessions
    /// run on `io`, the process's I/O runtime, in the caller's order.
    ///
    /// Connecting is lazy: this does not prove etcd is reachable, because the
    /// notification path must not make a node's startup depend on a surface
    /// whose failure it deliberately tolerates.
    pub fn connect<I, S>(endpoints: I, timeout: Duration, io: IoRuntime) -> Result<Self, EtcdError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        Self::connect_with_security(
            endpoints,
            timeout,
            Arc::new(ClusterSecurity::plaintext()),
            io,
        )
    }

    /// [`Self::connect`], securing every etcd channel with the given cluster
    /// TLS material. Plaintext security keeps [`Self::connect`]'s `http://`
    /// behavior.
    pub fn connect_with_security<I, S>(
        endpoints: I,
        timeout: Duration,
        security: Arc<ClusterSecurity>,
        io: IoRuntime,
    ) -> Result<Self, EtcdError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let endpoints = normalize_endpoints(endpoints, false)?;
        if endpoints.is_empty() {
            return Err(EtcdError::NoEndpoint);
        }
        Ok(Self::over(
            EtcdConnections::new(endpoints, timeout, security, io),
            timeout,
        ))
    }

    fn over(connections: Arc<EtcdConnections>, timeout: Duration) -> Self {
        Self {
            namespace: Vec::new(),
            shared: Arc::new(EtcdClientShared {
                connections,
                timeout,
                closed: watch::channel(false).0,
            }),
        }
    }

    /// Another client over this client's connections, as Go's
    /// `storepkg.NewEtcdCli` opens another `clientv3.Client` over the same
    /// endpoints: it starts without a namespace and is closed on its own
    /// ([`Self::close`] of one leaves the other open), but it adds no
    /// connection, runtime or thread.
    #[must_use]
    pub fn new_client_sharing_connections(&self) -> Self {
        Self::over(Arc::clone(&self.shared.connections), self.shared.timeout)
    }

    /// The endpoints this client dials, normalized.
    #[must_use]
    pub fn endpoints(&self) -> &[String] {
        &self.shared.connections.endpoints
    }

    /// The ordinary per-operation timeout configured for this client.
    #[must_use]
    pub fn timeout(&self) -> Duration {
        self.shared.timeout
    }

    /// Runs one call on the I/O runtime and waits for it
    /// ([`IoRuntime::block_on`]); a closed client answers
    /// [`EtcdError::Closed`], also to the calls in flight when it closes.
    fn run<T: Send>(
        &self,
        call: impl Future<Output = Result<T, EtcdError>> + Send,
    ) -> Result<T, EtcdError> {
        let mut closed = self.shared.closed.subscribe();
        if *closed.borrow_and_update() {
            return Err(EtcdError::Closed);
        }
        self.shared.connections.io.block_on(async move {
            tokio::select! {
                biased;
                _ = closed.wait_for(|closed| *closed) => Err(EtcdError::Closed),
                result = call => result,
            }
        })
    }

    /// Runs `call` against the endpoints ([`across_endpoints`]), each attempt
    /// within `timeout`.
    fn call<T, F, Fut>(&self, timeout: Duration, call: F) -> Result<T, EtcdError>
    where
        T: Send,
        F: FnMut(RawEtcdClient) -> Fut + Send,
        Fut: Future<Output = Result<T, RawEtcdError>> + Send,
    {
        self.run(across_endpoints(&self.shared.connections, timeout, call))
    }

    /// Starts a reconnecting single-key watch from `start_revision`.
    pub fn watch_key(
        &self,
        key: impl Into<Vec<u8>>,
        start_revision: i64,
        on_event: impl Fn(&EtcdWatchEvent) + Send + 'static,
    ) -> Result<EtcdWatcher, EtcdError> {
        let namespace = self.namespace.clone();
        EtcdWatcher::start(
            Arc::clone(&self.shared.connections),
            self.tenant(),
            self.namespace_key(&key.into()),
            start_revision,
            false,
            || false,
            move |response| {
                for event in &response.events {
                    let mut event = event.clone();
                    strip_namespace(&namespace, &mut event.key);
                    on_event(&event);
                }
            },
            WATCH_DELIVERY_CAPACITY,
        )
    }

    /// Go `namespace.NewWatcher`: watch one key and return logical response keys.
    pub fn watch_key_responses(
        &self,
        key: impl Into<Vec<u8>>,
        start_revision: i64,
        is_cancelled: impl Fn() -> bool + Send + 'static,
        on_response: impl Fn(&WatchResponse) + Send + 'static,
    ) -> Result<EtcdWatcher, EtcdError> {
        self.watch_namespaced_responses(key.into(), start_revision, false, is_cancelled, on_response)
    }

    /// Go `namespace.NewWatcher`: watch a prefix and return logical response keys.
    pub fn watch_prefix_responses(
        &self,
        prefix: impl Into<Vec<u8>>,
        start_revision: i64,
        is_cancelled: impl Fn() -> bool + Send + 'static,
        on_response: impl Fn(&WatchResponse) + Send + 'static,
    ) -> Result<EtcdWatcher, EtcdError> {
        self.watch_namespaced_responses(prefix.into(), start_revision, true, is_cancelled, on_response)
    }

    /// Go `watcherPrefix.Watch`: prefix requests and unprefix event keys.
    fn watch_namespaced_responses(
        &self,
        key: Vec<u8>,
        start_revision: i64,
        prefix: bool,
        is_cancelled: impl Fn() -> bool + Send + 'static,
        on_response: impl Fn(&WatchResponse) + Send + 'static,
    ) -> Result<EtcdWatcher, EtcdError> {
        let namespace = self.namespace.clone();
        EtcdWatcher::start(
            Arc::clone(&self.shared.connections),
            self.tenant(),
            self.namespace_key(&key),
            start_revision,
            prefix,
            is_cancelled,
            move |response| {
                let mut response = response.clone();
                for event in &mut response.events {
                    strip_namespace(&namespace, &mut event.key);
                }
                on_response(&response);
            },
            WATCH_DELIVERY_CAPACITY,
        )
    }

    /// Puts one key with no lease attached, exactly as
    /// `OwnerUpdateGlobalVersion` does.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<(), EtcdError> {
        self.put_with_timeout(key, value, self.shared.timeout)
    }

    /// Puts one key with the caller's exact per-operation deadline.
    ///
    /// Go derives this deadline with `context.WithTimeout` at the call site;
    /// the ordinary [`Self::put`] retains the timeout configured on the
    /// client.
    pub fn put_with_timeout(
        &self,
        key: &[u8],
        value: &[u8],
        timeout: Duration,
    ) -> Result<(), EtcdError> {
        let key = self.namespace_key(key);
        self.call(timeout, |mut client| {
            let (key, value) = (key.clone(), value.to_vec());
            async move { client.put(key, value, None).await.map(|_| ()) }
        })
    }

    /// Puts one key under a lease: the key expires with the lease -- the
    /// spelling `pkg/domain/serverinfo` stores `/tidb/server/info/<id>` with.
    pub fn put_with_lease(&self, key: &[u8], value: &[u8], lease: i64) -> Result<(), EtcdError> {
        self.put_with_lease_with_timeout(key, value, lease, self.shared.timeout)
    }

    /// Puts one key with a lease and the caller's exact operation deadline.
    pub fn put_with_lease_with_timeout(
        &self,
        key: &[u8],
        value: &[u8],
        lease: i64,
        timeout: Duration,
    ) -> Result<(), EtcdError> {
        let key = self.namespace_key(key);
        self.call(timeout, |mut client| {
            let (key, value) = (key.clone(), value.to_vec());
            async move {
                let options = PutOptions::new().with_lease(lease);
                client.put(key, value, Some(options)).await.map(|_| ())
            }
        })
    }

    /// Grants a lease of `ttl_seconds`; answers `(lease id, the TTL the
    /// server actually chose)`.
    pub fn lease_grant(&self, ttl_seconds: i64) -> Result<(i64, i64), EtcdError> {
        self.lease_grant_with_timeout(ttl_seconds, self.shared.timeout)
    }

    /// Grants a lease with the caller's exact per-operation deadline.
    pub fn lease_grant_with_timeout(
        &self,
        ttl_seconds: i64,
        timeout: Duration,
    ) -> Result<(i64, i64), EtcdError> {
        self.call(timeout, |mut client| async move {
            client
                .lease_grant(ttl_seconds, None)
                .await
                .map(|response| (response.id(), response.ttl()))
        })
    }

    /// Grants and continuously refreshes a lease until the supplied context
    /// predicate fires or the lease can no longer be refreshed.
    pub fn lease_session(
        &self,
        ttl_seconds: i64,
        operation_timeout: Duration,
        is_cancelled: impl Fn() -> bool + Send + 'static,
    ) -> Result<EtcdLeaseSession, EtcdError> {
        let (lease, granted_ttl) = self.lease_grant_with_timeout(ttl_seconds, operation_timeout)?;
        Ok(EtcdLeaseSession::spawn(
            Arc::clone(&self.shared.connections),
            self.tenant(),
            self.shared.timeout,
            lease,
            granted_ttl.max(1),
            is_cancelled,
        ))
    }

    /// Revokes a lease; every key stored under it expires immediately --
    /// the graceful-shutdown half of the serverinfo session.
    pub fn lease_revoke(&self, id: i64) -> Result<(), EtcdError> {
        self.call(self.shared.timeout, |mut client| async move {
            client.lease_revoke(id).await.map(|_| ())
        })
    }

    /// One keepalive round for the lease -- Go's `KeepAliveOnce`. Answers
    /// the refreshed TTL in seconds.
    pub fn lease_keep_alive_once(&self, id: i64) -> Result<i64, EtcdError> {
        self.call(self.shared.timeout, |mut client| async move {
            // `Client::lease_keep_alive` itself sends the first request and
            // validates the first response (`ttl > 0`) internally, but does
            // not hand that response's TTL back to the caller. Go's
            // `KeepAliveOnce` is a single request/response round trip; the
            // closest equivalent on this crate's public API sends one more
            // request on the same stream and reads its response for the TTL,
            // which is behaviorally equivalent (a freshly refreshed lease TTL
            // is returned) at the cost of one extra round trip on this
            // uncommon, non-hot-path call.
            let (mut keeper, mut stream) = client.lease_keep_alive(id).await?;
            keeper.keep_alive().await?;
            match stream.message().await? {
                Some(response) => Ok(response.ttl()),
                None => Err(RawEtcdError::LeaseKeepAliveError(
                    "keepalive stream closed without a response".to_owned(),
                )),
            }
        })
        .and_then(|ttl| {
            if ttl > 0 {
                Ok(ttl)
            } else {
                Err(EtcdError::LeaseExpired)
            }
        })
    }

    /// Reads every key under the prefix -- `clientv3.WithPrefix()`.
    pub fn get_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, EtcdError> {
        let prefix = self.namespace_key(prefix);
        self.call(self.shared.timeout, |mut client| {
            let prefix = prefix.clone();
            async move {
                let options = GetOptions::new().with_prefix();
                client.get(prefix, Some(options)).await.map(|mut response| {
                    response
                        .take_kvs()
                        .into_iter()
                        .map(|kv| kv.into_key_value())
                        .collect::<Vec<_>>()
                })
            }
        })
        .map(|mut entries| {
            for (key, _) in &mut entries {
                self.strip_namespace(key);
            }
            entries
        })
    }

    /// Go `Get(ctx, from, clientv3.WithRange(to), clientv3.WithLimit(limit))`:
    /// at most `limit` pairs of `[from, to)` in key order, and whether the
    /// range holds more.
    pub fn scan(
        &self,
        from: &[u8],
        to: &[u8],
        limit: i64,
    ) -> Result<(Vec<(Vec<u8>, Vec<u8>)>, bool), EtcdError> {
        let (from, to) = (self.namespace_key(from), self.namespace_key(to));
        self.call(self.shared.timeout, |mut client| {
            let (from, to) = (from.clone(), to.clone());
            async move {
                let options = GetOptions::new().with_range(to).with_limit(limit);
                client.get(from, Some(options)).await.map(|mut response| {
                    let more = response.more();
                    let kvs = response
                        .take_kvs()
                        .into_iter()
                        .map(|kv| kv.into_key_value())
                        .collect::<Vec<_>>();
                    (kvs, more)
                })
            }
        })
        .map(|(mut kvs, more)| {
            for (key, _) in &mut kvs {
                self.strip_namespace(key);
            }
            (kvs, more)
        })
    }

    /// Reads every key under `prefix`, ordered by creation revision, and
    /// retains the MVCC fields used by etcd's concurrency recipes.
    pub fn get_prefix_metadata(&self, prefix: &[u8]) -> Result<Vec<EtcdKeyValue>, EtcdError> {
        self.get_prefix_metadata_with_revision(prefix)
            .map(|(entries, _revision)| entries)
    }

    /// Reads every key under `prefix` and also returns the range response's
    /// header revision, for a race-free range-then-watch handoff.
    pub fn get_prefix_metadata_with_revision(
        &self,
        prefix: &[u8],
    ) -> Result<(Vec<EtcdKeyValue>, i64), EtcdError> {
        let prefix = self.namespace_key(prefix);
        self.call(self.shared.timeout, |mut client| {
            let prefix = prefix.clone();
            async move {
                let options = GetOptions::new()
                    .with_prefix()
                    .with_sort(SortTarget::Create, SortOrder::Ascend);
                client.get(prefix, Some(options)).await.map(|response| {
                    let revision = response.header().map_or(0, |header| header.revision());
                    let entries = response
                        .kvs()
                        .iter()
                        .map(|kv| EtcdKeyValue {
                            key: kv.key().to_vec(),
                            value: kv.value().to_vec(),
                            create_revision: kv.create_revision(),
                            mod_revision: kv.mod_revision(),
                            lease: kv.lease(),
                        })
                        .collect::<Vec<_>>();
                    (entries, revision)
                })
            }
        })
        .map(|(mut entries, revision)| {
            for entry in &mut entries {
                self.strip_namespace(&mut entry.key);
            }
            (entries, revision)
        })
    }

    /// Runs one transaction and answers whether its comparisons held.
    fn txn_succeeded(&self, txn: impl Fn() -> Txn + Sync) -> Result<bool, EtcdError> {
        self.call(self.shared.timeout, |mut client| {
            let txn = txn();
            async move { client.txn(txn).await.map(|response| response.succeeded()) }
        })
    }

    /// Creates `key` under `lease` iff it does not exist.
    pub fn create_with_lease(
        &self,
        key: &[u8],
        value: &[u8],
        lease: i64,
    ) -> Result<bool, EtcdError> {
        let key = self.namespace_key(key);
        self.txn_succeeded(|| {
            let put = TxnOp::put(
                key.clone(),
                value.to_vec(),
                Some(PutOptions::new().with_lease(lease)),
            );
            Txn::new()
                .when([Compare::create_revision(key.clone(), CompareOp::Equal, 0)])
                .and_then([put])
        })
    }

    /// Atomically creates `key` under `lease`, or returns the existing key's
    /// value and MVCC metadata when another owner already holds it.
    pub fn create_or_get_with_lease(
        &self,
        key: &[u8],
        value: &[u8],
        lease: i64,
    ) -> Result<EtcdCreateOrGet, EtcdError> {
        self.create_or_get_with_lease_with_timeout(key, value, lease, self.shared.timeout)
    }

    /// Creates a leased claim with the owner's operation deadline.
    pub fn create_or_get_with_lease_with_timeout(
        &self,
        key: &[u8],
        value: &[u8],
        lease: i64,
        timeout: Duration,
    ) -> Result<EtcdCreateOrGet, EtcdError> {
        let key = self.namespace_key(key);
        self.call(timeout, |mut client| {
            let put = TxnOp::put(
                key.clone(),
                value.to_vec(),
                Some(PutOptions::new().with_lease(lease)),
            );
            let txn = Txn::new()
                .when([Compare::create_revision(key.clone(), CompareOp::Equal, 0)])
                .and_then([put])
                .or_else([TxnOp::get(key.clone(), None)]);
            async move {
                client.txn(txn).await.map(|response| {
                    if response.succeeded() {
                        return EtcdCreateOrGet {
                            created: true,
                            existing: None,
                        };
                    }
                    let existing = response.op_responses().into_iter().find_map(|op| {
                        let TxnOpResponse::Get(get) = op else {
                            return None;
                        };
                        get.kvs().first().map(|kv| EtcdKeyValue {
                            key: kv.key().to_vec(),
                            value: kv.value().to_vec(),
                            create_revision: kv.create_revision(),
                            mod_revision: kv.mod_revision(),
                            lease: kv.lease(),
                        })
                    });
                    EtcdCreateOrGet {
                        created: false,
                        existing,
                    }
                })
            }
        })
        .map(|mut result| {
            if let Some(entry) = &mut result.existing {
                self.strip_namespace(&mut entry.key);
            }
            result
        })
    }

    /// Creates `key` without a lease iff it does not exist.
    pub fn create(&self, key: &[u8], value: &[u8]) -> Result<bool, EtcdError> {
        let key = self.namespace_key(key);
        self.txn_succeeded(|| {
            Txn::new()
                .when([Compare::create_revision(key.clone(), CompareOp::Equal, 0)])
                .and_then([TxnOp::put(key.clone(), value.to_vec(), None)])
        })
    }

    /// Replaces `key` iff its current value equals `expected_value`.
    pub fn compare_value_and_put(
        &self,
        key: &[u8],
        expected_value: &[u8],
        value: &[u8],
    ) -> Result<bool, EtcdError> {
        let key = self.namespace_key(key);
        self.txn_succeeded(|| {
            Txn::new()
                .when([Compare::value(
                    key.clone(),
                    CompareOp::Equal,
                    expected_value.to_vec(),
                )])
                .and_then([TxnOp::put(key.clone(), value.to_vec(), None)])
        })
    }

    /// Replaces `key` under `lease` iff its modification revision still
    /// equals `expected_mod_revision`.
    pub fn compare_and_put_with_lease(
        &self,
        key: &[u8],
        expected_mod_revision: i64,
        value: &[u8],
        lease: i64,
    ) -> Result<bool, EtcdError> {
        let key = self.namespace_key(key);
        self.txn_succeeded(|| {
            let put = TxnOp::put(
                key.clone(),
                value.to_vec(),
                Some(PutOptions::new().with_lease(lease)),
            );
            Txn::new()
                .when([Compare::mod_revision(
                    key.clone(),
                    CompareOp::Equal,
                    expected_mod_revision,
                )])
                .and_then([put])
        })
    }

    /// Replaces `key` iff its modification revision still equals
    /// `expected_mod_revision`.
    pub fn compare_and_put(
        &self,
        key: &[u8],
        expected_mod_revision: i64,
        value: &[u8],
    ) -> Result<bool, EtcdError> {
        let key = self.namespace_key(key);
        self.txn_succeeded(|| {
            Txn::new()
                .when([Compare::mod_revision(
                    key.clone(),
                    CompareOp::Equal,
                    expected_mod_revision,
                )])
                .and_then([TxnOp::put(key.clone(), value.to_vec(), None)])
        })
    }

    /// Deletes `key` iff its modification revision still equals the expected
    /// revision. A false result means another writer changed or removed it.
    pub fn delete_if_mod_revision(
        &self,
        key: &[u8],
        expected_mod_revision: i64,
    ) -> Result<bool, EtcdError> {
        let key = self.namespace_key(key);
        self.txn_succeeded(|| {
            Txn::new()
                .when([Compare::mod_revision(
                    key.clone(),
                    CompareOp::Equal,
                    expected_mod_revision,
                )])
                .and_then([TxnOp::delete(key.clone(), None)])
        })
    }

    /// Atomically deletes the listed keys and writes one leased key.
    pub fn delete_keys_and_put_with_lease(
        &self,
        delete_keys: Vec<Vec<u8>>,
        key: &[u8],
        value: &[u8],
        lease: i64,
    ) -> Result<(), EtcdError> {
        let delete_keys: Vec<Vec<u8>> =
            delete_keys.iter().map(|key| self.namespace_key(key)).collect();
        let key = self.namespace_key(key);
        self.call(self.shared.timeout, |mut client| {
            let mut operations = delete_keys
                .iter()
                .cloned()
                .map(|key| TxnOp::delete(key, None))
                .collect::<Vec<_>>();
            operations.push(TxnOp::put(
                key.clone(),
                value.to_vec(),
                Some(PutOptions::new().with_lease(lease)),
            ));
            async move { client.txn(Txn::new().and_then(operations)).await.map(|_| ()) }
        })
    }

    /// Deletes one key -- Go's `DeleteKeyFromEtcd`.
    pub fn delete(&self, key: &[u8]) -> Result<(), EtcdError> {
        self.delete_with_timeout(key, self.shared.timeout)
    }

    /// Deletes one key with the caller's exact per-operation deadline.
    pub fn delete_with_timeout(&self, key: &[u8], timeout: Duration) -> Result<(), EtcdError> {
        self.delete_count_with_timeout(key, timeout).map(|_| ())
    }

    /// Go `clientv3.KV.Delete(ctx, key)`: the response's `Deleted` count.
    pub fn delete_count(&self, key: &[u8]) -> Result<i64, EtcdError> {
        self.delete_count_with_timeout(key, self.shared.timeout)
    }

    fn delete_count_with_timeout(&self, key: &[u8], timeout: Duration) -> Result<i64, EtcdError> {
        let key = self.namespace_key(key);
        self.call(timeout, |mut client| {
            let key = key.clone();
            async move {
                client
                    .delete(key, None)
                    .await
                    .map(|response| response.deleted())
            }
        })
    }

    /// Deletes one key with Go's bounded retry contract.
    ///
    /// Each attempt gets its own timeout, and failures are logged before the
    /// next attempt. A zero retry count performs no operation, matching
    /// `errors.Trace(nil)` in Go's `DeleteKeyFromEtcd`.
    pub fn delete_with_retry(
        &self,
        key: &[u8],
        retry_cnt: usize,
        timeout: Duration,
    ) -> Result<(), EtcdError> {
        retry_delete(key, retry_cnt, || self.delete_with_timeout(key, timeout))
    }

    /// Deletes every key under the prefix -- Go's
    /// `DeleteKeysWithPrefixFromEtcd`.
    pub fn delete_prefix(&self, prefix: &[u8]) -> Result<(), EtcdError> {
        let prefix = self.namespace_key(prefix);
        self.call(self.shared.timeout, |mut client| {
            let prefix = prefix.clone();
            async move {
                let options = DeleteOptions::new().with_prefix();
                client.delete(prefix, Some(options)).await.map(|_| ())
            }
        })
    }

    /// Reads one key. `None` means the key is absent.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, EtcdError> {
        self.get_with_timeout(key, self.shared.timeout)
    }

    /// Reads one key with the caller's exact per-operation deadline.
    ///
    /// This is the synchronous equivalent of Go wrapping one `Get` in a
    /// child context: the deadline bounds this call only, so a client
    /// configured for a broader control-plane timeout cannot leak that
    /// broader deadline into this operation.
    pub fn get_with_timeout(
        &self,
        key: &[u8],
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, EtcdError> {
        let key = self.namespace_key(key);
        self.call(timeout, |mut client| {
            let key = key.clone();
            async move {
                let options = GetOptions::new().with_limit(1);
                client.get(key, Some(options)).await.map(|mut response| {
                    response
                        .take_kvs()
                        .into_iter()
                        .next()
                        .map(|kv| kv.into_key_value().1)
                })
            }
        })
    }

    /// Publishes a schema version under the key TiDB's own owner writes.
    ///
    /// The value is the decimal ASCII text of the `int64`
    /// (`strconv.FormatInt(version, 10)` in `OwnerUpdateGlobalVersion`), and
    /// the PUT carries no lease, so the key outlives the writer's session.
    pub fn put_global_schema_version(&self, version: i64) -> Result<(), EtcdError> {
        self.put(
            DDL_GLOBAL_SCHEMA_VERSION_KEY.as_bytes(),
            version.to_string().as_bytes(),
        )
    }

    /// Go `notifyUpdatePrivilege`'s `PutKVToEtcd(privilegeKey, data)`:
    /// announces a change of the cluster's accounts, `event` being Go's
    /// JSON-encoded `PrivilegeEvent`, so every peer's privilege watch reloads
    /// instead of waiting out its own tick.
    pub fn notify_privilege_update(&self, event: &str) -> Result<(), EtcdError> {
        self.put(PRIVILEGE_UPDATE_KEY.as_bytes(), event.as_bytes())
    }

    /// Announces that this node changed a `SET GLOBAL` value, so every
    /// peer's sysvar watch reloads instead of waiting out its own tick. The
    /// PUT carries no payload, matching Go's own empty-value write to this
    /// key (see [`SYSVAR_UPDATE_KEY`]).
    pub fn notify_sysvar_update(&self) -> Result<(), EtcdError> {
        self.put(SYSVAR_UPDATE_KEY.as_bytes(), b"")
    }

    /// Reads back whatever schema version the cluster last published.
    pub fn global_schema_version(&self) -> Result<Option<i64>, EtcdError> {
        let Some(value) = self.get(DDL_GLOBAL_SCHEMA_VERSION_KEY.as_bytes())? else {
            return Ok(None);
        };
        parse_global_schema_version(&value).map(Some)
    }
}

/// Go `kvPrefix.unprefixGetResponse` / `watcherPrefix.Watch`: strip the prefix.
fn strip_namespace(namespace: &[u8], key: &mut Vec<u8>) {
    if key.starts_with(namespace) {
        key.drain(..namespace.len());
    }
}

impl EtcdClient {
    /// Go `clientv3.Client.Close`: close all handles sharing this client.
    /// Calls in flight and every later call answer [`EtcdError::Closed`].
    /// The connections stay open for a client made by
    /// [`Self::new_client_sharing_connections`] and for the watches and lease
    /// sessions already started, and close with the last of them.
    pub fn close(&self) {
        self.shared.closed.send_replace(true);
    }
}

impl Drop for EtcdClient {
    fn drop(&mut self) {
        if Arc::strong_count(&self.shared) == 1 {self.close();}
    }
}

/// The decimal ASCII int64 contract of the global schema version value.
fn parse_global_schema_version(value: &[u8]) -> Result<i64, EtcdError> {
    let text = std::str::from_utf8(value)
        .map_err(|_| EtcdError::UnexpectedResponse(format!("non-UTF-8 version value {value:?}")))?;
    text.trim().parse::<i64>().map_err(|error| {
        EtcdError::UnexpectedResponse(format!("version value {text:?} is not an int64: {error}"))
    })
}

fn retry_delete<F>(key: &[u8], retry_cnt: usize, mut delete: F) -> Result<(), EtcdError>
where
    F: FnMut() -> Result<(), EtcdError>,
{
    let mut last_error = None;
    for attempt in 0..retry_cnt {
        match delete() {
            Ok(()) => return Ok(()),
            Err(error) => {
                tidb_logutil::bg_logger().warn(
                    "etcd-cli delete key failed",
                    &[
                        Field::new("key", Value::Str(String::from_utf8_lossy(key).into_owned())),
                        Field::new("error", Value::Str(error.to_string())),
                        Field::new("retryCnt", Value::I64(attempt as i64)),
                    ],
                );
                last_error = Some(error);
                if attempt + 1 < retry_cnt {
                    tidb_goruntime::proc::sleep(KEY_OP_RETRY_INTERVAL);
                }
            }
        }
    }
    last_error.map_or(Ok(()), Err)
}

/// Runs one call against the first endpoint that answers, each attempt
/// within `timeout`, the call's own deadline (Go's `context.WithTimeout` at
/// the call site); a connection is not keyed by it.
///
/// A connection a call failed on with a transport error is dropped rather
/// than reused: etcd inside a restarted PD gets a fresh connection on the
/// next call instead of a permanently broken one. An answer from etcd --
/// a missing lease, a failed precondition -- keeps it, as Go's clientv3
/// keeps its `grpc.ClientConn` for the client's life.
async fn across_endpoints<T, F, Fut>(
    connections: &EtcdConnections,
    timeout: Duration,
    mut call: F,
) -> Result<T, EtcdError>
where
    F: FnMut(RawEtcdClient) -> Fut,
    Fut: Future<Output = Result<T, RawEtcdError>>,
{
    let mut last = None;
    for endpoint in &connections.endpoints {
        // The connection the attempt runs on, for a timeout to drop.
        let mut in_use = None;
        let attempt = async {
            let EtcdConnection { generation, client } =
                connections.client(endpoint).await.map_err(|error| (error, None))?;
            in_use = Some(generation);
            call(client).await.map_err(|error| {
                let broken = connection_failed(&error).then_some(generation);
                (classify_rpc_error(endpoint, error), broken)
            })
        };
        let outcome = tokio::time::timeout(timeout, attempt).await;
        let (error, broken) = match outcome {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(failure)) => failure,
            Err(_) => (
                EtcdError::Unreachable {
                    endpoint: endpoint.clone(),
                    code: "timeout".to_owned(),
                    message: "context deadline exceeded".to_owned(),
                },
                in_use,
            ),
        };
        if let Some(generation) = broken {
            connections.forget(endpoint, generation);
        }
        // A confirmed missing lease is cluster state, not a failed
        // endpoint. Do not hide it behind another peer's outage.
        if error == EtcdError::LeaseExpired {
            return Err(error);
        }
        last = Some(error);
    }
    Err(last.unwrap_or(EtcdError::NoEndpoint))
}

/// Let etcd-client choose its transport from the configured TLS options, just
/// as Go does. Strip either advertised scheme while preserving the authority.
fn strip_scheme(endpoint: &str) -> &str {
    endpoint
        .strip_prefix("http://")
        .or_else(|| endpoint.strip_prefix("https://"))
        .unwrap_or(endpoint)
}

/// Whether a failed call says its connection may be broken: no answer from
/// etcd (the transport failed, the stream ended unanswered) or a gRPC status
/// the transport itself produces. An answer from etcd (`NotFound` for a
/// missing lease, `FailedPrecondition`, `OutOfRange` for a compacted
/// revision, ...) and the TTL-zero "lease not found" are cluster state, and
/// keep the connection, as grpc-go keeps a `ClientConn` through any RPC
/// error.
fn connection_failed(error: &RawEtcdError) -> bool {
    match error {
        RawEtcdError::GRpcStatus(status) => matches!(
            status.code(),
            tonic::Code::Unavailable
                | tonic::Code::Unknown
                | tonic::Code::Internal
                | tonic::Code::Cancelled
                | tonic::Code::DeadlineExceeded
        ),
        RawEtcdError::LeaseKeepAliveError(message) => !is_lease_not_found(message),
        RawEtcdError::TransportError(_)
        | RawEtcdError::IoError(_)
        | RawEtcdError::WatchError(_)
        | RawEtcdError::EndpointError(_)
        | RawEtcdError::Internal(_) => true,
        _ => false,
    }
}

/// etcd-client's answer for a keep-alive whose first response had TTL zero.
fn is_lease_not_found(message: &str) -> bool {
    message == "lease not found"
}

fn classify_rpc_error(endpoint: &str, error: RawEtcdError) -> EtcdError {
    match error {
        // etcd-client consumes the initial TTL-zero response and exposes it
        // through this precise variant/message. Preserve it as expiration,
        // not a transport outage, so claim owners can create a new session.
        RawEtcdError::LeaseKeepAliveError(message) if is_lease_not_found(&message) => {
            EtcdError::LeaseExpired
        }
        RawEtcdError::GRpcStatus(status) => EtcdError::Unreachable {
            endpoint: endpoint.to_owned(),
            code: format!("{:?}", status.code()),
            message: status.message().to_owned(),
        },
        other => EtcdError::Unreachable {
            endpoint: endpoint.to_owned(),
            code: "transport".to_owned(),
            message: other.to_string(),
        },
    }
}

/// Builds the TLS half of [`ConnectOptions`] from this crate's shared
/// [`ClusterSecurity`]. A connection carries no request timeout
/// (`ConnectOptions::with_timeout`): a KV call's deadline is its own, and a
/// `grpc-timeout` deadline applies to a streaming RPC's whole lifetime, so it
/// would end every watch and keep-alive stream sharing the connection.
fn etcd_connect_options_with_tls(
    endpoint: &str,
    security: &ClusterSecurity,
    options: ConnectOptions,
) -> Result<ConnectOptions, EtcdError> {
    match security
        .client_tls_config()
        .map_err(|error| EtcdError::InvalidEndpoint {
            endpoint: endpoint.to_owned(),
            message: error.to_string(),
        })? {
        Some(tls) => Ok(options.with_tls(tls)),
        None => Ok(options),
    }
}

/// What one watched key change was.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EtcdWatchEvent {
    /// Changed key.
    pub key: Vec<u8>,
    /// Whether the key was written or deleted.
    pub deleted: bool,
    /// The value written, empty for a delete.
    pub value: Vec<u8>,
    /// The store revision the change was applied at.
    pub mod_revision: i64,
}

/// One Go `clientv3.WatchResponse` after client-side create-frame filtering.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct WatchResponse {
    /// Store revision carried by the response header.
    pub header_revision: i64,
    /// Key changes delivered in this response.
    pub events: Vec<EtcdWatchEvent>,
    /// Whether etcd canceled this watch.
    pub canceled: bool,
    /// Minimum available revision when cancellation was caused by compaction.
    pub compact_revision: i64,
    /// Server-provided cancellation reason.
    pub cancel_reason: String,
}

/// What a watch has observed, for tests and for operators.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct EtcdWatchStats {
    /// Watch streams successfully created, including reconnections.
    pub streams: u64,
    /// Key changes delivered to the callback.
    pub events: u64,
    /// Streams that ended or failed and had to be re-established.
    pub reconnects: u64,
    /// Streams dropped because the consumer fell behind, resumed from the
    /// watch's revision once it caught up.
    pub resumes: u64,
}

#[derive(Debug, Default)]
struct WatchCounters {
    streams: AtomicU64,
    events: AtomicU64,
    reconnects: AtomicU64,
    resumes: AtomicU64,
}

impl WatchCounters {
    fn snapshot(&self) -> EtcdWatchStats {
        EtcdWatchStats {
            streams: self.streams.load(Ordering::Acquire),
            events: self.events.load(Ordering::Acquire),
            reconnects: self.reconnects.load(Ordering::Acquire),
            resumes: self.resumes.load(Ordering::Acquire),
        }
    }
}

/// A caller's context-cancellation predicate, callable from a task on any
/// worker of the I/O runtime.
#[derive(Clone)]
struct Cancelled(Arc<Mutex<Box<dyn Fn() -> bool + Send>>>);

impl Cancelled {
    fn new(is_cancelled: impl Fn() -> bool + Send + 'static) -> Self {
        Self(Arc::new(Mutex::new(Box::new(is_cancelled))))
    }

    fn get(&self) -> bool {
        (self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner))()
    }
}

/// A Go `concurrency.Session`-style lease refresher: a task on the I/O
/// runtime, over its client's connections.
///
/// Dropping the handle or canceling its context stops refreshes and lets the
/// lease expire. It deliberately does not revoke the lease: pinned
/// `pkg/ddl/serverstate` retains a session but never calls `Session.Close`.
#[derive(Debug)]
pub struct EtcdLeaseSession {
    lease: i64,
    shutdown: watch::Sender<bool>,
    io: IoRuntime,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl EtcdLeaseSession {
    fn spawn(
        connections: Arc<EtcdConnections>,
        tenant: Arc<str>,
        timeout: Duration,
        lease: i64,
        ttl_seconds: i64,
        is_cancelled: impl Fn() -> bool + Send + 'static,
    ) -> Self {
        let (shutdown, shutdown_rx) = watch::channel(false);
        let io = connections.io.clone();
        let task = io.spawn_for_tenant(
            tenant,
            keep_lease_alive(
                connections,
                timeout,
                lease,
                ttl_seconds,
                Cancelled::new(is_cancelled),
                shutdown_rx,
            ),
        );
        Self {
            lease,
            shutdown,
            io,
            task: Some(task),
        }
    }

    /// Go `concurrency.Session.Lease`: the lease the session refreshes.
    #[must_use]
    pub fn lease(&self) -> i64 {
        self.lease
    }

    /// Go `concurrency.Session.Done`: whether the session stopped refreshing
    /// its lease -- the lease expired or was revoked, the session could not
    /// reach etcd within the lease's TTL, or its context was canceled.
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.task
            .as_ref()
            .is_none_or(tokio::task::JoinHandle::is_finished)
    }

    /// Stops refreshing and waits for the session's task. The lease is left
    /// to expire, matching a canceled Go session context.
    pub fn shutdown(&mut self) {
        self.shutdown.send_replace(true);
        if let Some(task) = self.task.take() {
            let _ = self.io.block_on(task);
        }
    }
}

impl Drop for EtcdLeaseSession {
    fn drop(&mut self) {
        self.shutdown();
    }
}

const LEASE_RECONNECT_DELAY: Duration = Duration::from_millis(500);

async fn keep_lease_alive(
    connections: Arc<EtcdConnections>,
    timeout: Duration,
    lease: i64,
    ttl_seconds: i64,
    is_cancelled: Cancelled,
    mut shutdown: watch::Receiver<bool>,
) {
    let is_cancelled = &is_cancelled;
    let ttl = Duration::from_secs(u64::try_from(ttl_seconds).unwrap_or(1));
    let first_response_timeout = timeout
        .checked_add(Duration::from_secs(1))
        .unwrap_or(Duration::MAX);
    let mut deadline = std::time::Instant::now()
        .checked_add(first_response_timeout)
        .unwrap_or(std::time::Instant::now());

    'reconnect: loop {
        if *shutdown.borrow() || is_cancelled.get() || std::time::Instant::now() >= deadline {
            return;
        }
        for endpoint in &connections.endpoints {
            let EtcdConnection { generation, mut client } = tokio::select! {
                result = connections.client(endpoint) => {
                    let Ok(connection) = result else { continue; };
                    connection
                }
                _ = shutdown.changed() => return,
                () = wait_until_cancelled(is_cancelled) => return,
                () = tokio::time::sleep(deadline.saturating_duration_since(std::time::Instant::now())) => return,
            };
            let (mut keeper, mut stream) = tokio::select! {
                result = client.lease_keep_alive(lease) => {
                    match result {
                        Ok(session) => session,
                        // The first response had TTL zero: the lease is
                        // gone, and the session ends, as in the loop below
                        // (Go `lessor.recvKeepAlive`: `karesp.TTL <= 0`
                        // closes the keep-alive). The connection stays.
                        Err(RawEtcdError::LeaseKeepAliveError(message)) if is_lease_not_found(&message) => {
                            return;
                        }
                        Err(error) => {
                            if connection_failed(&error) {
                                connections.forget(endpoint, generation);
                            }
                            continue;
                        }
                    }
                }
                _ = shutdown.changed() => return,
                () = wait_until_cancelled(is_cancelled) => return,
                () = tokio::time::sleep(deadline.saturating_duration_since(std::time::Instant::now())) => return,
            };

            // `lease_keep_alive` has already sent and validated the first
            // response. Subsequent sends follow etcd/clientv3's TTL/3 cadence;
            // while a response is overdue it retries every 500ms.
            deadline = std::time::Instant::now()
                .checked_add(ttl)
                .unwrap_or(std::time::Instant::now());
            let mut next_send = std::time::Instant::now()
                .checked_add(ttl / 3)
                .unwrap_or(std::time::Instant::now());
            loop {
                let now = std::time::Instant::now();
                let message = tokio::select! {
                    result = stream.message() => Some(result),
                    () = tokio::time::sleep(next_send.saturating_duration_since(now)) => {
                        if keeper.keep_alive().await.is_err() {
                            break;
                        }
                        next_send = std::time::Instant::now()
                            .checked_add(LEASE_RECONNECT_DELAY)
                            .unwrap_or(std::time::Instant::now());
                        None
                    }
                    _ = shutdown.changed() => return,
                    () = wait_until_cancelled(is_cancelled) => return,
                    () = tokio::time::sleep(deadline.saturating_duration_since(now)) => return,
                };
                let Some(message) = message else {
                    continue;
                };
                let Ok(Some(response)) = message else {
                    break;
                };
                if response.ttl() <= 0 {
                    return;
                }
                let response_ttl = Duration::from_secs(u64::try_from(response.ttl()).unwrap_or(1));
                let received = std::time::Instant::now();
                deadline = received.checked_add(response_ttl).unwrap_or(received);
                next_send = received.checked_add(response_ttl / 3).unwrap_or(received);
            }
        }

        tokio::select! {
            () = tokio::time::sleep(LEASE_RECONNECT_DELAY) => continue 'reconnect,
            _ = shutdown.changed() => return,
            () = wait_until_cancelled(is_cancelled) => return,
            () = tokio::time::sleep(deadline.saturating_duration_since(std::time::Instant::now())) => return,
        }
    }
}

/// How many responses a watch holds for a consumer that has not taken them
/// yet. A watch whose consumer is this far behind stops reading its stream
/// and resumes from its revision once the consumer has caught up.
const WATCH_DELIVERY_CAPACITY: usize = 64;

/// The bounded queue between one watch's stream and its consumer. The
/// consumer's callback runs on the I/O runtime's blocking pool, one response
/// at a time and in order, so a callback that blocks holds neither a worker
/// nor another watch.
struct WatchDelivery {
    /// The I/O runtime's handle: a drainer that outlives its watcher never
    /// holds the runtime itself.
    runtime: tokio::runtime::Handle,
    tenant: Arc<str>,
    capacity: usize,
    state: Mutex<DeliveryState>,
    /// Signalled when the drainer stops.
    idle: Condvar,
    /// Wakes the watch waiting for its consumer to catch up.
    drained: Notify,
    /// Dropped once the watch has ended and its last response was taken, as
    /// Go closes a watch channel when its context is done.
    on_response: Mutex<Option<Box<dyn Fn(&WatchResponse) + Send>>>,
    /// The watch task's stop signal (the watcher's shutdown), sent when the
    /// consumer is gone so the task ends even while its stream is idle.
    stop_watch: Arc<watch::Sender<bool>>,
}

/// What became of a response offered to the consumer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Offered {
    Queued,
    /// The queue is full: the consumer fell behind.
    Full,
    /// The consumer is gone (its callback panicked, or the watcher closed):
    /// nothing is delivered any more.
    ConsumerGone,
}

#[derive(Default)]
struct DeliveryState {
    queue: VecDeque<WatchResponse>,
    /// A drainer runs on the blocking pool.
    draining: bool,
    /// The drainer's thread, while it runs.
    drainer: Option<std::thread::ThreadId>,
    /// The watch has ended; nothing more is offered.
    finished: bool,
    closed: bool,
}

impl WatchDelivery {
    fn lock(&self) -> tidb_goruntime::sync::MutexGuard<'_, DeliveryState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Queues `response` for the consumer.
    fn offer(self: &Arc<Self>, response: WatchResponse) -> Offered {
        let mut state = self.lock();
        if state.closed {
            return Offered::ConsumerGone;
        }
        if state.queue.len() >= self.capacity {
            return Offered::Full;
        }
        state.queue.push_back(response);
        if !state.draining {
            state.draining = true;
            drop(state);
            let delivery = Arc::clone(self);
            self.runtime.spawn_blocking(move || {
                let tenant = Arc::clone(&delivery.tenant);
                enter_tenant(&tenant, || delivery.drain());
            });
        }
        Offered::Queued
    }

    fn callback(&self) -> tidb_goruntime::sync::MutexGuard<'_, Option<Box<dyn Fn(&WatchResponse) + Send>>> {
        self.on_response
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Hands the queued responses to the consumer until the queue is empty;
    /// drops the consumer's callback after the last one of an ended watch.
    fn drain(&self) {
        self.lock().drainer = Some(std::thread::current().id());
        // A callback that panics ends this drainer: the guard releases it,
        // so a close waiting for it and the watch waiting for the consumer
        // to catch up both return.
        let _released = DrainerExit(self);
        loop {
            let response = {
                let mut state = self.lock();
                if state.closed {
                    None
                } else {
                    state.queue.pop_front()
                }
            };
            if let Some(response) = response {
                if let Some(on_response) = self.callback().as_ref() {
                    on_response(&response);
                }
                continue;
            }
            let mut state = self.lock();
            if !state.closed && !state.queue.is_empty() {
                continue;
            }
            if state.closed || state.finished {
                drop(state);
                drop(self.callback().take());
                state = self.lock();
            }
            state.draining = false;
            state.drainer = None;
            drop(state);
            self.idle.notify_all();
            self.drained.notify_one();
            return;
        }
    }

    /// The drainer is unwinding from a panic in the consumer's callback: the
    /// consumer is gone. Close the delivery (what is queued and what comes
    /// later is dropped), drop the callback -- and with it what it holds, so
    /// a consumer reading a channel the callback sent on sees it
    /// disconnected, as Go closes a watch channel -- stop the watch task even
    /// while its stream is idle, release the drainer and wake both waiters.
    fn release_after_panic(&self) {
        let mut state = self.lock();
        state.closed = true;
        state.queue.clear();
        drop(state);
        drop(self.callback().take());
        self.stop_watch.send_replace(true);
        let mut state = self.lock();
        state.draining = false;
        state.drainer = None;
        drop(state);
        tidb_logutil::bg_logger().warn(
            "etcd watch consumer panicked; its deliveries stop",
            &[Field::new("tenant", Value::Str(self.tenant.to_string()))],
        );
        self.idle.notify_all();
        self.drained.notify_one();
    }

    /// The watch ended: the callback goes once the consumer has taken what
    /// is queued.
    fn finish(&self) {
        let mut state = self.lock();
        state.finished = true;
        if state.draining {
            return;
        }
        drop(state);
        drop(self.callback().take());
    }

    /// Waits until the consumer has taken every queued response.
    async fn wait_drained(&self) {
        loop {
            let drained = self.drained.notified();
            if self.lock().queue.is_empty() {
                return;
            }
            drained.await;
        }
    }

    /// Stops deliveries, waits for a callback that is running unless it is
    /// the caller, and drops the callback.
    fn close(&self) {
        let mut state = self.lock();
        state.closed = true;
        state.queue.clear();
        if state.drainer == Some(std::thread::current().id()) {
            return;
        }
        while state.draining {
            state = self
                .idle
                .wait(state)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        drop(state);
        drop(self.callback().take());
    }
}

/// Releases a drainer whose consumer's callback panicked.
struct DrainerExit<'a>(&'a WatchDelivery);

impl Drop for DrainerExit<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.release_after_panic();
        }
    }
}

/// Ends a watch's delivery however its task ends.
struct FinishDelivery(Arc<WatchDelivery>);

impl Drop for FinishDelivery {
    fn drop(&mut self) {
        self.0.finish();
    }
}

/// A reconnecting etcd watch of one key or prefix, running until dropped: a
/// task on the I/O runtime over its client's connections.
///
/// Go's `Syncer.SyncLoop` treats a closed watch channel as "need rewatch" and
/// re-establishes it while the `lease/2` ticker keeps reloading meanwhile
/// (`pkg/infoschema/issyncer/syncer.go`). The same division holds here: this
/// task reconnects on its own, and the caller's tick is what guarantees
/// progress while it is disconnected.
pub struct EtcdWatcher {
    shutdown: Arc<watch::Sender<bool>>,
    stats: Arc<WatchCounters>,
    io: IoRuntime,
    delivery: Arc<WatchDelivery>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl std::fmt::Debug for EtcdWatcher {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EtcdWatcher")
            .field("stats", &self.stats.snapshot())
            .finish_non_exhaustive()
    }
}

impl EtcdWatcher {
    /// Starts watching one key over a connection of its own on `io`, calling
    /// `on_event` for every change.
    ///
    /// The callback runs on the I/O runtime's blocking pool; the intended
    /// use is nudging a reload thread, not reloading inline.
    pub fn spawn<I, S>(
        endpoints: I,
        timeout: Duration,
        io: IoRuntime,
        key: impl Into<Vec<u8>>,
        on_event: impl Fn(&EtcdWatchEvent) + Send + 'static,
    ) -> Result<Self, EtcdError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        Self::spawn_with_security(
            endpoints,
            timeout,
            Arc::new(ClusterSecurity::plaintext()),
            io,
            key,
            on_event,
        )
    }

    /// Starts a watch, securing the stream channel with the given cluster TLS
    /// material. Plaintext security keeps [`Self::spawn`]'s `http://` behavior.
    pub fn spawn_with_security<I, S>(
        endpoints: I,
        timeout: Duration,
        security: Arc<ClusterSecurity>,
        io: IoRuntime,
        key: impl Into<Vec<u8>>,
        on_event: impl Fn(&EtcdWatchEvent) + Send + 'static,
    ) -> Result<Self, EtcdError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let endpoints = normalize_endpoints(endpoints, false)?;
        if endpoints.is_empty() {
            return Err(EtcdError::NoEndpoint);
        }
        Self::start(
            EtcdConnections::new(endpoints, timeout, security, io),
            Arc::from(""),
            key.into(),
            0,
            false,
            || false,
            move |response| {
                for event in &response.events {
                    on_event(event);
                }
            },
            WATCH_DELIVERY_CAPACITY,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn start(
        connections: Arc<EtcdConnections>,
        tenant: Arc<str>,
        key: Vec<u8>,
        start_revision: i64,
        with_prefix: bool,
        is_cancelled: impl Fn() -> bool + Send + 'static,
        on_response: impl Fn(&WatchResponse) + Send + 'static,
        capacity: usize,
    ) -> Result<Self, EtcdError> {
        let (shutdown, shutdown_rx) = watch::channel(false);
        let shutdown = Arc::new(shutdown);
        let stats = Arc::new(WatchCounters::default());
        let io = connections.io.clone();
        let delivery = Arc::new(WatchDelivery {
            stop_watch: Arc::clone(&shutdown),
            runtime: io.handle().clone(),
            tenant: Arc::clone(&tenant),
            capacity: capacity.max(1),
            state: Mutex::new(DeliveryState::default()),
            idle: Condvar::new(),
            drained: Notify::new(),
            on_response: Mutex::new(Some(Box::new(on_response))),
        });
        let task = io.spawn_for_tenant(
            tenant,
            watch_forever(
                connections,
                key,
                start_revision,
                with_prefix,
                Cancelled::new(is_cancelled),
                Arc::clone(&delivery),
                Arc::clone(&stats),
                shutdown_rx,
            ),
        );
        Ok(Self {
            shutdown,
            stats,
            io,
            delivery,
            task: Some(task),
        })
    }

    /// What the watch has observed so far.
    #[must_use]
    pub fn stats(&self) -> EtcdWatchStats {
        self.stats.snapshot()
    }

    /// Stops the watch, waits for its task and for a callback that is
    /// running; no callback runs after it returns. Idempotent; [`Drop`]
    /// calls it.
    pub fn shutdown(&mut self) {
        self.shutdown.send_replace(true);
        if let Some(task) = self.task.take() {
            let _ = self.io.block_on(task);
        }
        self.delivery.close();
    }
}

impl Drop for EtcdWatcher {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Pinned clientv3's maximum unavailable-stream backoff.
const WATCH_RECONNECT_DELAY: Duration = Duration::from_millis(100);

#[allow(clippy::too_many_arguments)]
async fn watch_forever(
    connections: Arc<EtcdConnections>,
    key: Vec<u8>,
    mut next_revision: i64,
    with_prefix: bool,
    is_cancelled: Cancelled,
    delivery: Arc<WatchDelivery>,
    stats: Arc<WatchCounters>,
    mut shutdown: watch::Receiver<bool>,
) {
    let _finish = FinishDelivery(Arc::clone(&delivery));
    let is_cancelled = &is_cancelled;
    let mut established = false;
    loop {
        if *shutdown.borrow() || is_cancelled.get() {
            return;
        }
        let mut behind = false;
        for endpoint in &connections.endpoints {
            if *shutdown.borrow() || is_cancelled.get() {
                return;
            }
            if established {
                stats.reconnects.fetch_add(1, Ordering::AcqRel);
                established = false;
            }
            match watch_one_stream(
                &connections,
                endpoint,
                &key,
                &mut next_revision,
                with_prefix,
                is_cancelled,
                &delivery,
                &stats,
                &mut shutdown,
            )
            .await
            {
                WatchEnd::Shutdown | WatchEnd::Canceled | WatchEnd::ContextCancelled => return,
                WatchEnd::Disconnected => {
                    established = true;
                    break;
                }
                WatchEnd::Behind => {
                    behind = true;
                    break;
                }
                WatchEnd::NotEstablished { broken } => {
                    if let Some(generation) = broken {
                        connections.forget(endpoint, generation);
                    }
                }
            }
        }
        if behind {
            // The consumer fell behind: the stream was dropped with the
            // revision of the first response it did not take. Resume from
            // there once it has caught up; a compaction meanwhile reaches it
            // as the server's canceled response, as on any reconnect.
            stats.resumes.fetch_add(1, Ordering::AcqRel);
            tokio::select! {
                () = delivery.wait_drained() => continue,
                _ = shutdown.changed() => return,
                () = wait_until_cancelled(is_cancelled) => return,
            }
        }
        // Either the stream ended or no endpoint accepted one. Waiting before
        // the next attempt is what keeps a down PD from becoming a spin loop;
        // the caller's lease tick is still reloading throughout.
        tokio::select! {
            () = tokio::time::sleep(WATCH_RECONNECT_DELAY) => {}
            _ = shutdown.changed() => return,
            () = wait_until_cancelled(is_cancelled) => return,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WatchEnd {
    /// No stream was opened; `broken` is the connection a transport error
    /// was seen on.
    NotEstablished { broken: Option<u64> },
    Disconnected,
    /// The consumer's queue was full; the stream was dropped.
    Behind,
    Canceled,
    ContextCancelled,
    Shutdown,
}

/// Go's watch loop wakes only on `ctx.Done()`. `is_cancelled` is a plain
/// flag with no wake handle, so it is polled; the interval backs off from
/// 10 ms to one second so that a long-lived idle watch costs one wake-up per
/// second instead of a hundred. Shutdown and watcher drop still wake the
/// stream at once through the `shutdown` channel selected alongside this
/// future.
async fn wait_until_cancelled(is_cancelled: &Cancelled) {
    let mut interval = Duration::from_millis(10);
    while !is_cancelled.get() {
        tokio::time::sleep(interval).await;
        interval = (interval * 2).min(Duration::from_secs(1));
    }
}

/// Runs one watch stream to its end. `next_revision` follows clientv3's
/// `serveSubstream`: a created response pins a current-revision watch to the
/// store revision, and every response the consumer took moves it past its
/// last event, or past its header revision when it has no events.
#[allow(clippy::too_many_arguments)]
async fn watch_one_stream(
    connections: &EtcdConnections,
    endpoint: &str,
    key: &[u8],
    next_revision: &mut i64,
    with_prefix: bool,
    is_cancelled: &Cancelled,
    delivery: &Arc<WatchDelivery>,
    stats: &WatchCounters,
    shutdown: &mut watch::Receiver<bool>,
) -> WatchEnd {
    let EtcdConnection { generation, mut client } = tokio::select! {
        result = connections.client(endpoint) => {
            let Ok(connection) = result else {
                return WatchEnd::NotEstablished { broken: None };
            };
            connection
        }
        _ = shutdown.changed() => return WatchEnd::Shutdown,
        () = wait_until_cancelled(is_cancelled) => return WatchEnd::ContextCancelled,
    };
    let options = if *next_revision > 0 || with_prefix {
        let mut options = etcd_client::WatchOptions::new();
        if *next_revision > 0 {
            options = options.with_start_revision(*next_revision);
        }
        if with_prefix {
            options = options.with_prefix();
        }
        Some(options)
    } else {
        None
    };
    let mut stream = tokio::select! {
        result = client.watch(key.to_vec(), options) => {
            match result {
                Ok(stream) => stream,
                Err(error) => {
                    return WatchEnd::NotEstablished {
                        broken: connection_failed(&error).then_some(generation),
                    };
                }
            }
        }
        _ = shutdown.changed() => return WatchEnd::Shutdown,
        () = wait_until_cancelled(is_cancelled) => return WatchEnd::ContextCancelled,
    };
    stats.streams.fetch_add(1, Ordering::AcqRel);
    loop {
        let message = tokio::select! {
            message = stream.message() => message,
            _ = shutdown.changed() => return WatchEnd::Shutdown,
            () = wait_until_cancelled(is_cancelled) => return WatchEnd::ContextCancelled,
        };
        let Ok(Some(response)) = message else {
            return WatchEnd::Disconnected;
        };
        let header_revision = response.header().map_or(0, |header| header.revision());
        if response.created() {
            if *next_revision == 0 {
                *next_revision = header_revision;
            }
            continue;
        }
        // clientv3 `serveSubstream`: a response's header revision is the
        // store's progress, so an empty response (a progress notification)
        // moves the watch past it; a response with events moves it past its
        // last event only, since a response replayed from history carries a
        // header revision past events not sent yet. (Fragments are merged
        // before this in clientv3 and are not requested here; a compaction
        // cancels the watch, which then ends.)
        let mut resume_revision = *next_revision;
        if header_revision != 0 {
            resume_revision = header_revision + 1;
        }
        let mut last_event_revision = None;
        let raw_events = response.events();
        let mut events = Vec::with_capacity(raw_events.len());
        for event in raw_events {
            let deleted = event.event_type() == EventType::Delete;
            let (key, value, mod_revision) = event.kv().map_or_else(
                || (Vec::new(), Vec::new(), 0),
                |kv| (kv.key().to_vec(), kv.value().to_vec(), kv.mod_revision()),
            );
            last_event_revision = Some(mod_revision);
            events.push(EtcdWatchEvent {
                key,
                deleted,
                value,
                mod_revision,
            });
        }
        if let Some(last) = last_event_revision {
            resume_revision = last + 1;
        }
        let delivered = events.len() as u64;
        let canceled = response.canceled();
        match delivery.offer(WatchResponse {
            header_revision,
            events,
            canceled,
            compact_revision: response.compact_revision(),
            cancel_reason: response.cancel_reason().to_owned(),
        }) {
            Offered::Queued => {}
            Offered::Full => return WatchEnd::Behind,
            // Nothing is delivered or counted once the consumer is gone.
            Offered::ConsumerGone => return WatchEnd::Shutdown,
        }
        *next_revision = resume_revision;
        stats.events.fetch_add(delivered, Ordering::AcqRel);
        if canceled {
            return WatchEnd::Canceled;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use super::*;

    /// The I/O runtime the tests' clients run on.
    pub(super) fn test_io() -> IoRuntime {
        static IO: std::sync::OnceLock<IoRuntime> = std::sync::OnceLock::new();
        IO.get_or_init(|| IoRuntime::new(2, "etcd-test-io").unwrap())
            .clone()
    }

    #[test]
    fn util_etcd_retry_constants_match_go() {
        assert_eq!(KEY_OP_DEFAULT_TIMEOUT, Duration::from_secs(2));
        assert_eq!(KEY_OP_DEFAULT_RETRY_CNT, 5);
        assert_eq!(KEY_OP_RETRY_INTERVAL, Duration::from_millis(30));
    }

    #[test]
    fn delete_retry_repeats_until_success_and_preserves_zero_count_contract() {
        let mut attempts = 0;
        let result = retry_delete(b"k", 3, || {
            attempts += 1;
            if attempts == 3 {
                Ok(())
            } else {
                Err(EtcdError::Closed)
            }
        });
        assert_eq!(result, Ok(()));
        assert_eq!(attempts, 3);

        let mut called = false;
        assert_eq!(
            retry_delete(b"k", 0, || {
                called = true;
                Ok(())
            }),
            Ok(())
        );
        assert!(!called);
    }

    /// Points the global logger at a fresh file and returns the file.
    fn capture_log(name: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!(
            "tidb-{name}-{}-{}.log",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut file = tidb_logutil::new_file_log_config(300);
        file.filename = path.to_string_lossy().into_owned();
        let config = tidb_logutil::new_log_config("info", "text", "", "", file, false);
        tidb_logutil::init_logger(&config).unwrap();
        path
    }

    /// Go `DeleteKeyFromEtcd` logs each failed attempt with its 0-based count.
    #[test]
    fn delete_retry_logs_each_failed_attempt_like_go() {
        let path = capture_log("etcd-delete");
        let _ = retry_delete(b"/tidb/ddl/all_schema_versions/1", 2, || {
            Err(EtcdError::Closed)
        });
        let content = std::fs::read_to_string(&path).unwrap();
        assert!(content.contains("[WARN] [etcd.rs:"), "{content}");
        for retry in 0..2 {
            assert!(
                content.contains(&format!(
                    "[\"etcd-cli delete key failed\"] \
                     [key=/tidb/ddl/all_schema_versions/1] \
                     [error=\"the etcd client is closed\"] [retryCnt={retry}]\n"
                )),
                "{content}"
            );
        }
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn the_global_schema_version_value_is_decimal_ascii() {
        // `OwnerUpdateGlobalVersion` writes `strconv.FormatInt(version, 10)`:
        // text, not a fixed-width or varint encoding.
        assert_eq!(parse_global_schema_version(b"127").unwrap(), 127);
        assert_eq!(parse_global_schema_version(b"-1").unwrap(), -1);
        assert_eq!(
            parse_global_schema_version(i64::MAX.to_string().as_bytes()).unwrap(),
            i64::MAX
        );
        assert!(matches!(
            parse_global_schema_version(&[0, 0, 0, 7]),
            Err(EtcdError::UnexpectedResponse(_))
        ));
        assert!(matches!(
            parse_global_schema_version(b"1.5"),
            Err(EtcdError::UnexpectedResponse(_))
        ));
    }

    #[test]
    fn the_watched_key_is_the_one_the_ddl_owner_writes() {
        // A typo here would make the watch silently never fire, which is
        // exactly the failure the lease tick would hide.
        assert_eq!(
            DDL_GLOBAL_SCHEMA_VERSION_KEY,
            "/tidb/ddl/global_schema_version"
        );
    }

    #[test]
    fn a_client_without_endpoints_is_refused_rather_than_started() {
        assert_eq!(
            EtcdClient::connect(Vec::<String>::new(), Duration::from_secs(1), test_io()).unwrap_err(),
            EtcdError::NoEndpoint
        );
        assert_eq!(
            EtcdWatcher::spawn(Vec::<String>::new(), Duration::from_secs(1), test_io(), "/k", |_| {})
                .unwrap_err(),
            EtcdError::NoEndpoint
        );
    }

    /// Go `TestManager` closes its etcd connection even while callers retain handles.
    #[test]
    fn test_cross_ks_client_close() {
        let client=EtcdClient::connect(["127.0.0.1:1"],Duration::from_millis(100),test_io()).unwrap();
        let retained=client.clone();
        client.close();
        client.close();
        assert_eq!(retained.get(b"/tidb/server/info/closed"),Err(EtcdError::Closed));
    }

    #[test]
    fn endpoints_preserve_authority_and_defer_scheme_to_security() {
        let client = EtcdClient::connect(["127.0.0.1:2379"], Duration::from_millis(50), test_io()).unwrap();
        assert_eq!(client.endpoints(), ["http://127.0.0.1:2379".to_owned()]);
        for endpoint in [
            "127.0.0.1:2379",
            "http://127.0.0.1:2379",
            "https://127.0.0.1:2379",
        ] {
            assert_eq!(strip_scheme(endpoint), "127.0.0.1:2379");
        }
    }

    #[test]
    fn a_put_to_an_unreachable_endpoint_fails_without_hanging() {
        // Port 1 has no listener; the call must come back as Unreachable
        // rather than block the DDL path that is best-effort calling it.
        let client = EtcdClient::connect(["127.0.0.1:1"], Duration::from_millis(200), test_io()).unwrap();
        assert!(matches!(
            client.put_global_schema_version(9),
            Err(EtcdError::Unreachable { .. })
        ));
    }

    #[test]
    fn one_key_operations_honor_the_call_site_timeout() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        let (stop_sender, stop_receiver) = mpsc::channel();
        let blocker = std::thread::spawn(move || {
            let (_stream, _) = listener.accept().unwrap();
            let _ = stop_receiver.recv_timeout(Duration::from_secs(3));
        });
        let client = EtcdClient::connect([endpoint], Duration::from_secs(5), test_io()).unwrap();
        let started = std::time::Instant::now();
        assert!(client
            .get_with_timeout(b"/serverstate-timeout", Duration::from_millis(100))
            .is_err());
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "the call-site timeout must override the client's five-second timeout"
        );
        let _ = stop_sender.send(());
        drop(client);
        blocker.join().unwrap();
    }

    #[test]
    fn lease_session_worker_stops_with_its_context() {
        let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let worker_cancelled = Arc::clone(&cancelled);
        let connections = EtcdConnections::new(
            normalize_endpoints(["127.0.0.1:1"], false).unwrap(),
            Duration::from_secs(5),
            Arc::new(ClusterSecurity::plaintext()),
            test_io(),
        );
        let mut session = EtcdLeaseSession::spawn(
            connections,
            Arc::from(""),
            Duration::from_secs(5),
            1,
            90,
            move || worker_cancelled.load(Ordering::Acquire),
        );
        cancelled.store(true, Ordering::Release);
        let started = std::time::Instant::now();
        test_io().block_on(session.task.take().unwrap()).unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(session.is_done());
    }

    #[test]
    fn a_watcher_on_an_unreachable_endpoint_stops_promptly() {
        let mut watcher = EtcdWatcher::spawn(
            ["127.0.0.1:1"],
            Duration::from_millis(100),
            test_io(),
            DDL_GLOBAL_SCHEMA_VERSION_KEY,
            |_| unreachable!("no event can arrive from a closed port"),
        )
        .unwrap();
        let stopping = std::time::Instant::now();
        watcher.shutdown();
        assert!(stopping.elapsed() < Duration::from_secs(5));
        assert_eq!(watcher.stats().events, 0);
    }

    /// End-to-end against a real PD, opt in with
    /// `TIDB_ETCD_PROBE_PD=127.0.0.1:2379 cargo test -p tidb-pd-client -- --ignored`.
    ///
    /// Nothing else in this file can prove the watch stream actually works:
    /// PD's embedded etcd is the only implementation of the contract, and a
    /// projection that compiles is not a projection that is understood.
    #[test]
    #[ignore = "requires a live PD; set TIDB_ETCD_PROBE_PD"]
    fn a_put_wakes_a_watch_on_a_real_pd() {
        let Ok(endpoint) = std::env::var("TIDB_ETCD_PROBE_PD") else {
            panic!("set TIDB_ETCD_PROBE_PD to a PD client address");
        };
        let timeout = Duration::from_secs(5);
        let key = "/tidb/ddl/global_schema_version";
        let (sender, receiver) = std::sync::mpsc::channel();
        let mut watcher = EtcdWatcher::spawn([endpoint.as_str()], timeout, test_io(), key, move |event| {
            let _ = sender.send(event.clone());
        })
        .unwrap();
        // The stream is created asynchronously; a PUT that races its creation
        // would be missed by etcd itself, not by this code.
        std::thread::sleep(Duration::from_millis(500));

        let client = EtcdClient::connect([endpoint.as_str()], timeout, test_io()).unwrap();
        client.put_global_schema_version(4242).unwrap();
        let event = receiver
            .recv_timeout(Duration::from_secs(10))
            .expect("the watch must deliver the PUT");
        assert_eq!(event.value, b"4242");
        assert!(!event.deleted);
        assert_eq!(client.global_schema_version().unwrap(), Some(4242));
        assert!(watcher.stats().streams >= 1);
        watcher.shutdown();
    }

    #[test]
    fn a_cloned_client_keeps_the_worker_alive_until_the_last_handle_drops() {
        let client =
            EtcdClient::connect(["127.0.0.1:1"], Duration::from_millis(100), test_io()).unwrap();
        let clone = client.clone();
        drop(client);
        // The client is still open: this answers with a transport failure,
        // not `Closed`.
        assert!(matches!(
            clone.get(b"/k"),
            Err(EtcdError::Unreachable { .. })
        ));
    }

    use super::mock_server::MockEtcd;

    /// Waits up to five seconds for `ready`.
    fn eventually(what: &str, ready: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !ready() {
            assert!(std::time::Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Go's `clientv3.Client` multiplexes its calls, watches and keep-alives
    /// over one connection per endpoint, whatever each call's deadline.
    #[test]
    fn calls_of_any_deadline_watches_and_leases_share_one_connection() {
        let server = MockEtcd::start();
        let client =
            EtcdClient::connect([server.endpoint()], Duration::from_secs(5), test_io()).unwrap();
        client.put(b"/k", b"v").unwrap();
        for millis in [100, 700, 1_500, 3_000] {
            assert_eq!(
                client.get_with_timeout(b"/k", Duration::from_millis(millis)).unwrap(),
                Some(b"v".to_vec())
            );
        }
        let (sender, events) = mpsc::channel();
        let mut watcher = client
            .watch_key(b"/k".to_vec(), 0, move |event| {
                let _ = sender.send(event.clone());
            })
            .unwrap();
        let mut session = client.lease_session(5, Duration::from_secs(2), || false).unwrap();
        let shared = client.new_client_sharing_connections();
        eventually("the watch stream", || watcher.stats().streams == 1);
        shared.put_with_timeout(b"/k", b"w", Duration::from_millis(300)).unwrap();
        assert_eq!(events.recv_timeout(Duration::from_secs(5)).unwrap().value, b"w");
        assert!(!session.is_done());
        assert_eq!(server.connections(), 1);
        session.shutdown();
        watcher.shutdown();
    }

    /// An answer from etcd is no broken connection: a missing lease -- the
    /// keep-alive's TTL zero, a revoke's or a leased write's `NotFound` --
    /// leaves the connection a live watch shares in place, and later calls
    /// reuse it (grpc-go keeps a `ClientConn` through any RPC error).
    #[test]
    fn a_missing_lease_keeps_the_connection_a_watch_shares() {
        let server = MockEtcd::start();
        let client =
            EtcdClient::connect([server.endpoint()], Duration::from_secs(5), test_io()).unwrap();
        let (sender, events) = mpsc::channel();
        let mut watcher = client
            .watch_key(b"/k".to_vec(), 0, move |event| {
                let _ = sender.send(event.clone());
            })
            .unwrap();
        eventually("the watch stream", || watcher.stats().streams == 1);
        assert_eq!(server.connections(), 1);

        let missing = 4242;
        assert_eq!(client.lease_keep_alive_once(missing), Err(EtcdError::LeaseExpired));
        assert!(
            matches!(client.lease_revoke(missing), Err(EtcdError::Unreachable { ref code, .. }) if code == "NotFound")
        );
        assert!(client.put_with_lease(b"/leased", b"v", missing).is_err());
        client.put(b"/k", b"v").unwrap();
        assert_eq!(events.recv_timeout(Duration::from_secs(5)).unwrap().value, b"v");
        assert_eq!(server.connections(), 1, "an answer from etcd dropped the connection");
        assert_eq!(watcher.stats().streams, 1, "the watch moved");
        watcher.shutdown();
    }

    /// A call that held a connection already replaced and fails late drops
    /// only that connection: the one opened since stays cached.
    #[test]
    fn a_stale_connections_failure_keeps_its_replacement() {
        let server = MockEtcd::start();
        let client =
            EtcdClient::connect([server.endpoint()], Duration::from_secs(5), test_io()).unwrap();
        client.put(b"/k", b"1").unwrap();
        assert_eq!(server.connections(), 1);

        // A call holds the first connection until the test fails it.
        let (fail_late, late) = tokio::sync::oneshot::channel::<()>();
        let (started, holding) = mpsc::channel();
        let stale = {
            let client = client.clone();
            std::thread::spawn(move || {
                let mut late = Some(late);
                client.call(Duration::from_secs(10), move |_client| {
                    let late = late.take();
                    let started = started.clone();
                    async move {
                        let _ = started.send(());
                        if let Some(late) = late {
                            let _ = late.await;
                        }
                        Err::<(), _>(RawEtcdError::IoError(std::io::Error::other("connection reset")))
                    }
                })
            })
        };
        holding.recv_timeout(Duration::from_secs(5)).unwrap();

        // Another call's transport failure drops the first connection, and
        // the next call opens its replacement.
        assert!(client
            .call(Duration::from_secs(5), |_client| async {
                Err::<(), _>(RawEtcdError::IoError(std::io::Error::other("connection reset")))
            })
            .is_err());
        client.put(b"/k", b"2").unwrap();
        assert_eq!(server.connections(), 2);

        // The stale call fails now; the replacement stays.
        let _ = fail_late.send(());
        assert!(stale.join().unwrap().is_err());
        client.put(b"/k", b"3").unwrap();
        assert_eq!(server.connections(), 2, "a stale connection's failure evicted its replacement");
    }

    /// Go `clientv3.Client.Close` cancels the client's context: a call in
    /// flight ends at once, while a client over the same connections made by
    /// `new_client_sharing_connections` (Go's second `NewEtcdCli`) stays open.
    #[test]
    fn closing_a_client_ends_its_calls_in_flight_and_only_its_own() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        let (stop_sender, stop_receiver) = mpsc::channel::<()>();
        let blocker = std::thread::spawn(move || {
            // One connection: the two clients share it.
            let (_stream, _) = listener.accept().unwrap();
            let _ = stop_receiver.recv_timeout(Duration::from_secs(10));
        });
        let client = EtcdClient::connect([endpoint], Duration::from_secs(5), test_io()).unwrap();
        let other = client.new_client_sharing_connections();
        let caller = client.clone();
        let call = std::thread::spawn(move || {
            let started = std::time::Instant::now();
            (caller.get(b"/hangs"), started.elapsed())
        });
        std::thread::sleep(Duration::from_millis(200));
        client.close();
        let (result, elapsed) = call.join().unwrap();
        assert_eq!(result, Err(EtcdError::Closed));
        assert!(elapsed < Duration::from_secs(2), "{elapsed:?}");
        assert!(matches!(
            other.get_with_timeout(b"/hangs", Duration::from_millis(100)),
            Err(EtcdError::Unreachable { .. })
        ));
        let _ = stop_sender.send(());
        blocker.join().unwrap();
    }

    /// A gate the test opens: every call before it is opened blocks.
    struct Gate(Mutex<Option<mpsc::Receiver<()>>>);

    impl Gate {
        fn new() -> (mpsc::Sender<()>, Self) {
            let (open, gate) = mpsc::channel();
            (open, Self(Mutex::new(Some(gate))))
        }

        fn pass(&self) {
            let mut gate = self.0.lock().unwrap();
            if let Some(receiver) = gate.as_ref() {
                // The sender's drop opens the gate for good.
                let _ = receiver.recv();
                *gate = None;
            }
        }
    }

    fn watch_with_capacity(
        client: &EtcdClient,
        key: &[u8],
        capacity: usize,
        on_response: impl Fn(&WatchResponse) + Send + 'static,
    ) -> EtcdWatcher {
        EtcdWatcher::start(
            Arc::clone(&client.shared.connections),
            client.tenant(),
            key.to_vec(),
            0,
            false,
            || false,
            on_response,
            capacity,
        )
        .unwrap()
    }

    /// Puts `key` `count` times and answers the revisions it was written at.
    fn put_revisions(client: &EtcdClient, key: &[u8], count: usize) -> Vec<i64> {
        (0..count)
            .map(|index| {
                client
                    .put_with_timeout(key, index.to_string().as_bytes(), Duration::from_secs(2))
                    .unwrap();
                client.get_prefix_metadata(key).unwrap()[0].mod_revision
            })
            .collect()
    }

    /// The US-Codex rule for watches on a shared runtime: a consumer whose
    /// callback blocks holds neither a worker nor another watch, and once it
    /// resumes it gets every revision once, in order -- its watch stopped
    /// reading when its queue filled and resumed from its revision.
    #[test]
    fn a_stalled_watch_consumer_neither_blocks_others_nor_loses_revisions() {
        let server = MockEtcd::start();
        // One worker: a callback run on it would stop every watch and call.
        let io = IoRuntime::new(1, "etcd-stall-test").unwrap();
        let client = EtcdClient::connect([server.endpoint()], Duration::from_secs(2), io).unwrap();
        let (open, gate) = Gate::new();
        let (a_sender, a_revisions) = mpsc::channel();
        let mut a = watch_with_capacity(&client, b"/a", 2, move |response| {
            gate.pass();
            for event in &response.events {
                a_sender.send(event.mod_revision).unwrap();
            }
        });
        let (b_sender, b_revisions) = mpsc::channel();
        let mut b = watch_with_capacity(&client, b"/b", 2, move |response| {
            for event in &response.events {
                b_sender.send(event.mod_revision).unwrap();
            }
        });
        // Opened first if the test fails, so the watchers can stop.
        let open = open;
        eventually("both watch streams", || a.stats().streams == 1 && b.stats().streams == 1);

        // The writes come from another runtime: only the watches share `io`.
        let writer =
            EtcdClient::connect([server.endpoint()], Duration::from_secs(2), test_io()).unwrap();
        let a_written = put_revisions(&writer, b"/a", 12);
        let b_written = put_revisions(&writer, b"/b", 12);
        let b_seen: Vec<i64> = (0..12)
            .map(|_| {
                b_revisions
                    .recv_timeout(Duration::from_secs(5))
                    .expect("B's event while A is stalled")
            })
            .collect();
        assert_eq!(b_seen, b_written, "B keeps getting its events while A is stalled");
        eventually("A to fall behind", || a.stats().resumes >= 1);
        assert!(a_revisions.try_recv().is_err());

        drop(open);
        let a_seen: Vec<i64> = (0..12)
            .map(|_| a_revisions.recv_timeout(Duration::from_secs(5)).unwrap())
            .collect();
        assert_eq!(a_seen, a_written, "A gets every revision once, in order");
        std::thread::sleep(Duration::from_millis(300));
        assert!(a_revisions.try_recv().is_err(), "no revision is delivered twice");
        a.shutdown();
        b.shutdown();
    }

    /// A gate that lets a counted number of calls through: every call blocks
    /// until the test grants it a pass, or opens the gate for good.
    struct Passes(Mutex<Option<usize>>, tidb_goruntime::sync::Condvar);

    impl Passes {
        fn new() -> Arc<Self> {
            Arc::new(Self(Mutex::new(Some(0)), tidb_goruntime::sync::Condvar::new()))
        }

        fn pass(&self) {
            let mut passes = self.0.lock().unwrap();
            loop {
                match passes.as_mut() {
                    None => return,
                    Some(0) => passes = self.1.wait(passes).unwrap(),
                    Some(left) => {
                        *left -= 1;
                        return;
                    }
                }
            }
        }

        fn grant(&self, count: usize) {
            if let Some(left) = self.0.lock().unwrap().as_mut() {
                *left += count;
            }
            self.1.notify_all();
        }

        fn open(&self) {
            *self.0.lock().unwrap() = None;
            self.1.notify_all();
        }
    }

    /// Opens the passes when the test ends, so a failed test's watcher stops.
    struct OpenOnDrop(Arc<Passes>);

    impl Drop for OpenOnDrop {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    /// etcd replays history with the store's current revision in each
    /// response's header, past the response's last event. A consumer that
    /// falls behind once, catches up for a few responses and falls behind
    /// again in the middle of that replay must resume after the last event it
    /// took (clientv3 `serveSubstream`), not after the header revision: it
    /// gets every revision once, in order.
    #[test]
    fn a_consumer_that_falls_behind_again_during_a_replay_skips_and_repeats_nothing() {
        let server = MockEtcd::start();
        let io = IoRuntime::new(1, "etcd-replay-test").unwrap();
        let client = EtcdClient::connect([server.endpoint()], Duration::from_secs(2), io).unwrap();
        let passes = Passes::new();
        let consumer = Arc::clone(&passes);
        let (sender, revisions) = mpsc::channel();
        let mut watcher = watch_with_capacity(&client, b"/r", 1, move |response| {
            consumer.pass();
            for event in &response.events {
                sender.send(event.mod_revision).unwrap();
            }
        });
        let _open = OpenOnDrop(Arc::clone(&passes));
        eventually("the watch stream", || watcher.stats().streams == 1);
        let writer =
            EtcdClient::connect([server.endpoint()], Duration::from_secs(2), test_io()).unwrap();
        let written = put_revisions(&writer, b"/r", 12);
        eventually("the first fall behind", || watcher.stats().resumes >= 1);
        // Everything is written: the resumed stream replays history, each
        // response's header at the last write.
        passes.grant(4);
        eventually("a second fall behind during the replay", || {
            watcher.stats().resumes >= 2
        });
        passes.open();
        let seen: Vec<i64> = (0..written.len())
            .map(|_| {
                revisions
                    .recv_timeout(Duration::from_secs(5))
                    .expect("every written revision")
            })
            .collect();
        assert_eq!(seen, written, "every revision once, in order");
        std::thread::sleep(Duration::from_millis(300));
        assert!(revisions.try_recv().is_err(), "no revision is delivered twice");
        watcher.shutdown();
    }

    /// The replay case against a real etcd server, whose history responses
    /// carry up to a thousand events each under the store's current revision
    /// (etcd 3.5.15 sent headers at 3251 for batches ending at 1001 and
    /// 2001): after a second fall behind mid-replay, every write arrives
    /// once, in order. Run against an isolated server (PD's embedded etcd
    /// serves too): `TIDB_ETCD_TEST_ENDPOINT=127.0.0.1:2379`.
    #[test]
    #[ignore = "requires TIDB_ETCD_TEST_ENDPOINT (an isolated etcd server)"]
    fn a_consumer_that_falls_behind_again_during_a_real_etcd_replay_skips_nothing() {
        const WRITES: usize = 3250;
        let endpoint = std::env::var("TIDB_ETCD_TEST_ENDPOINT").unwrap();
        let key = format!("/replay-{}-{}", std::process::id(), std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos());
        let io = IoRuntime::new(1, "etcd-real-replay").unwrap();
        let client = EtcdClient::connect([endpoint.as_str()], Duration::from_secs(5), io).unwrap();
        let passes = Passes::new();
        let consumer = Arc::clone(&passes);
        let (sender, revisions) = mpsc::channel();
        let mut watcher = watch_with_capacity(&client, key.as_bytes(), 1, move |response| {
            consumer.pass();
            for event in &response.events {
                sender.send(event.mod_revision).unwrap();
            }
        });
        let _open = OpenOnDrop(Arc::clone(&passes));
        eventually("the watch stream", || watcher.stats().streams == 1);
        let writer =
            EtcdClient::connect([endpoint.as_str()], Duration::from_secs(5), test_io()).unwrap();
        let written = put_revisions(&writer, key.as_bytes(), WRITES);
        eventually("the first fall behind", || watcher.stats().resumes >= 1);
        // The consumer finishes the response it holds and the queued one;
        // the watch resumes once the consumer is idle.
        passes.grant(2);
        eventually("a second fall behind during the replay", || {
            watcher.stats().resumes >= 2
        });
        passes.open();
        let mut seen = Vec::with_capacity(WRITES);
        while seen.len() < WRITES {
            match revisions.recv_timeout(Duration::from_secs(10)) {
                Ok(revision) => seen.push(revision),
                Err(_) => break,
            }
        }
        std::thread::sleep(Duration::from_millis(300));
        seen.extend(revisions.try_iter());
        assert_eq!(seen.len(), WRITES, "every write delivered once");
        assert_eq!(seen, written, "in order, none skipped");
        watcher.shutdown();
        writer.delete(key.as_bytes()).unwrap();
    }

    /// A consumer whose callback panics ends its own deliveries, nothing
    /// else: the drainer is released, so the watcher still shuts down (a
    /// close waits for a running drainer) and other watches keep going.
    #[test]
    fn a_panicking_watch_consumer_does_not_hang_its_watcher() {
        let server = MockEtcd::start();
        let client =
            EtcdClient::connect([server.endpoint()], Duration::from_secs(2), test_io()).unwrap();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = Arc::clone(&calls);
        let watcher = watch_with_capacity(&client, b"/panics", 4, move |_| {
            seen.fetch_add(1, Ordering::AcqRel);
            panic!("the consumer panics");
        });
        let (sender, other_events) = mpsc::channel();
        let mut other = watch_with_capacity(&client, b"/fine", 4, move |response| {
            for event in &response.events {
                sender.send(event.mod_revision).unwrap();
            }
        });
        eventually("both watch streams", || watcher.stats().streams == 1 && other.stats().streams == 1);
        client.put(b"/panics", b"1").unwrap();
        client.put(b"/panics", b"2").unwrap();
        eventually("the callback to panic", || calls.load(Ordering::Acquire) >= 1);
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(calls.load(Ordering::Acquire), 1, "a panicked consumer gets nothing more");
        client.put(b"/fine", b"v").unwrap();
        other_events
            .recv_timeout(Duration::from_secs(5))
            .expect("another watch keeps its deliveries");
        let (done, finished) = mpsc::channel();
        std::thread::spawn(move || {
            let mut watcher = watcher;
            watcher.shutdown();
            done.send(()).unwrap();
        });
        finished
            .recv_timeout(Duration::from_secs(5))
            .expect("the watcher of a panicked consumer shuts down");
        other.shutdown();
    }

    /// A consumer whose callback panics is disconnected, as Go closes the
    /// watch channel: the callback and the sender it holds are dropped, so
    /// the consumer's receiver reports Disconnected without anyone calling
    /// `shutdown`, the watch task stops though its stream is idle, and a
    /// later write is neither delivered nor counted.
    #[test]
    fn a_panicking_watch_consumer_is_disconnected_and_nothing_more_is_counted() {
        let server = MockEtcd::start();
        let client =
            EtcdClient::connect([server.endpoint()], Duration::from_secs(2), test_io()).unwrap();
        let (sender, revisions) = mpsc::channel::<i64>();
        let watcher = watch_with_capacity(&client, b"/gone", 4, move |response| {
            for event in &response.events {
                sender.send(event.mod_revision).unwrap();
            }
            panic!("the consumer panics");
        });
        eventually("the watch stream", || watcher.stats().streams == 1);
        client.put(b"/gone", b"1").unwrap();
        revisions
            .recv_timeout(Duration::from_secs(5))
            .expect("the first write is delivered");
        assert_eq!(
            revisions.recv_timeout(Duration::from_secs(5)),
            Err(mpsc::RecvTimeoutError::Disconnected),
            "the panicked callback's sender was not dropped"
        );
        let counted = watcher.stats().events;
        client.put(b"/gone", b"2").unwrap();
        client.put(b"/gone", b"3").unwrap();
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(watcher.stats().events, counted, "a write after the panic was counted as delivered");
        let (done, finished) = mpsc::channel();
        std::thread::spawn(move || {
            let mut watcher = watcher;
            watcher.shutdown();
            done.send(()).unwrap();
        });
        finished
            .recv_timeout(Duration::from_secs(5))
            .expect("the watcher of a panicked consumer shuts down");
    }

    /// A consumer that falls behind past a compaction is told so: its watch
    /// resumes from its revision and gets etcd's canceled response with the
    /// compact revision, after the revisions it had been given, with none
    /// skipped silently.
    #[test]
    fn a_stalled_consumer_whose_revision_was_compacted_is_told_so() {
        let server = MockEtcd::start();
        let io = IoRuntime::new(1, "etcd-compact-test").unwrap();
        let client = EtcdClient::connect([server.endpoint()], Duration::from_secs(2), io).unwrap();
        let (open, gate) = Gate::new();
        let (sender, responses) = mpsc::channel();
        let mut watcher = watch_with_capacity(&client, b"/c", 1, move |response| {
            gate.pass();
            sender.send(response.clone()).unwrap();
        });
        let open = open;
        eventually("the watch stream", || watcher.stats().streams == 1);
        let writer =
            EtcdClient::connect([server.endpoint()], Duration::from_secs(2), test_io()).unwrap();
        let written = put_revisions(&writer, b"/c", 6);
        eventually("the consumer to fall behind", || watcher.stats().resumes >= 1);
        let compacted = server.compact();

        drop(open);
        let mut seen = Vec::new();
        let canceled = loop {
            let response = responses.recv_timeout(Duration::from_secs(5)).unwrap();
            if response.canceled {
                break response;
            }
            seen.extend(response.events.iter().map(|event| event.mod_revision));
        };
        assert!(!seen.is_empty());
        assert_eq!(seen, written[..seen.len()], "a prefix of the writes, in order");
        assert_eq!(canceled.compact_revision, compacted);
        assert!(seen.last().unwrap() + 1 < compacted, "the rest was compacted away");
        watcher.shutdown();
    }

    /// Go closes a watch channel when the watch's context is done: the
    /// callback (and what it holds) is dropped when the watch ends, after
    /// the responses already queued.
    #[test]
    fn a_watch_drops_its_callback_when_its_context_is_done() {
        let server = MockEtcd::start();
        let client =
            EtcdClient::connect([server.endpoint()], Duration::from_secs(2), test_io()).unwrap();
        let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let watch_cancelled = Arc::clone(&cancelled);
        let (sender, responses) = mpsc::channel();
        let watcher = client
            .watch_key_responses(
                b"/done".to_vec(),
                0,
                move || watch_cancelled.load(Ordering::Acquire),
                move |response| sender.send(response.clone()).unwrap(),
            )
            .unwrap();
        eventually("the watch stream", || watcher.stats().streams == 1);
        client.put(b"/done", b"v").unwrap();
        assert_eq!(
            responses.recv_timeout(Duration::from_secs(5)).unwrap().events[0].value,
            b"v"
        );
        cancelled.store(true, Ordering::Release);
        assert_eq!(
            responses.recv_timeout(Duration::from_secs(5)),
            Err(mpsc::RecvTimeoutError::Disconnected)
        );
        drop(watcher);
    }

    /// Spawns `tasks` tasks on `io` that each compute for a millisecond and
    /// yield, until `stop`.
    fn load(io: &IoRuntime, tasks: usize, stop: &Arc<std::sync::atomic::AtomicBool>) {
        for _ in 0..tasks {
            let stop = Arc::clone(stop);
            io.handle().spawn(async move {
                while !stop.load(Ordering::Acquire) {
                    let started = std::time::Instant::now();
                    while started.elapsed() < Duration::from_millis(1) {
                        std::hint::spin_loop();
                    }
                    tokio::task::yield_now().await;
                }
            });
        }
    }

    /// A lease session is a task on the shared I/O runtime: while the runtime
    /// is busy its keep-alives still go out on clientv3's TTL/3 cadence, and
    /// a lease lost meanwhile is reported at the next keep-alive response,
    /// as promptly as a session with a thread of its own.
    #[test]
    fn lease_keep_alives_stay_on_time_on_a_busy_io_runtime() {
        let server = MockEtcd::start();
        let io = IoRuntime::new(2, "etcd-busy-test").unwrap();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        load(&io, 64, &stop);
        let client =
            EtcdClient::connect([server.endpoint()], Duration::from_secs(2), io.clone()).unwrap();
        let ttl = Duration::from_secs(3);
        let session = client.lease_session(3, Duration::from_secs(2), || false).unwrap();
        let lease = session.lease();
        std::thread::sleep(Duration::from_millis(4_500));
        let sent = server.keep_alives(lease);
        assert!(sent.len() >= 4, "{} keep-alives in 4.5s", sent.len());
        for pair in sent.windows(2) {
            let gap = pair[1] - pair[0];
            assert!(gap < ttl / 3 + Duration::from_millis(300), "a keep-alive came {gap:?} late");
        }
        assert!(server.lease_alive(lease));
        assert!(!session.is_done());

        assert!(server.revoke(lease));
        let revoked = std::time::Instant::now();
        while !session.is_done() {
            assert!(
                revoked.elapsed() < ttl / 3 + Duration::from_millis(500),
                "the lost lease was not reported"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        stop.store(true, Ordering::Release);
        drop(session);
    }
}

#[cfg(test)]
mod mock_server;
#[cfg(test)]
mod namespace_tests;
