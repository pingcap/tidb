// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Bounded concurrent listener and worker-local query-session ownership.

use tidb_domain_core::connection_ids::new_connection_id_allocator;
use tidb_worker_stack::SQL_WORKER_STACK_BYTES;
use std::fmt;
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use tidb_goruntime::chan as mpsc;
use tidb_goruntime::sync::Mutex;
use tidb_goruntime::proc::JoinHandle;
use tidb_goruntime::wait_group::WaitGroup;
use std::time::{Duration, Instant};

use tidb_globalconn::Allocator;

use crate::configured_user_store::ConfiguredUserStore;
use crate::client_socket::ClientSocket;
use tidb_session::domain::peer_address::PeerAddress;
use crate::keyspace_registry::ConnectionRouter;
use crate::conn::{
    serve_mysql_connection_with_runtime, MysqlConnectionError, MysqlConnectionRuntime,
};
use crate::mysql_tls::{MysqlTlsManager, TlsRotation};
use crate::node_config::NodeConfig;
pub use crate::session_api::*;
use crate::driver::QuerySessionFactory;

const ACCEPT_POLL_INTERVAL: Duration = Duration::from_millis(10);
/// Wakes the accept loop out of its blocking `accept` by connecting to the
/// listener once: Go closes its listener so `Accept` returns, and this is the
/// same wake for a listener the loop keeps owning.
#[derive(Clone, Debug, Default)]
struct AcceptWaker {
    address: Arc<tidb_goruntime::sync::Mutex<Option<WakeAddress>>>,
}

/// The listener a wake connects to: the TCP one, or `socket` when the node
/// has no other.
#[derive(Clone, Debug)]
enum WakeAddress {
    Tcp(SocketAddr),
    #[cfg(unix)]
    Unix(std::path::PathBuf),
}

impl AcceptWaker {
    fn bind_to(&self, listener: &TcpListener) {
        let Ok(mut address) = listener.local_addr() else {
            return;
        };
        if address.ip().is_unspecified() {
            address.set_ip(match address {
                SocketAddr::V4(_) => std::net::Ipv4Addr::LOCALHOST.into(),
                SocketAddr::V6(_) => std::net::Ipv6Addr::LOCALHOST.into(),
            });
        }
        *self
            .address
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(WakeAddress::Tcp(address));
    }

    #[cfg(unix)]
    fn bind_to_socket(&self, path: &std::path::Path) {
        *self
            .address
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(WakeAddress::Unix(path.to_owned()));
    }

    fn wake(&self) {
        let address = self
            .address
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        match address {
            Some(WakeAddress::Tcp(address)) => {
                let _ = TcpStream::connect_timeout(&address, Duration::from_millis(500));
            }
            #[cfg(unix)]
            Some(WakeAddress::Unix(path)) => {
                let _ = std::os::unix::net::UnixStream::connect(path);
            }
            None => {}
        }
    }
}

/// Cloneable process shutdown signal for the sole production accept loop.
#[derive(Clone, Debug, Default)]
pub struct ShutdownHandle {
    /// Go `Server.startShutdown` ran.
    started: Arc<AtomicBool>,
    /// Go `Server.inShutdownMode`.
    requested: Arc<AtomicBool>,
    waker: AcceptWaker,
}

impl ShutdownHandle {
    /// Requests shutdown. Repeated requests are idempotent.
    pub fn shutdown(&self) {
        if self.started.swap(true, Ordering::AcqRel) {
            return;
        }
        // Go `Server.startShutdown`.
        let logger = tidb_logutil::bg_logger();
        logger.info("setting tidb-server to report unhealthy (shutting-down)", &[]);
        crate::standby_node::SERVER_HEALTH.store(false, Ordering::Release);
        // give the load balancer a chance to receive a few unhealthy health
        // reports before blocking connections.
        let wait_time = Duration::from_secs(
            u64::try_from(
                tidb_config::config_tree::config::get_global_config().graceful_wait_before_shutdown,
            )
            .unwrap_or(0),
        );
        if !wait_time.is_zero() {
            logger.info(
                "waiting for stray connections before starting shutdown process",
                &[tidb_log::Field::duration("waitTime", wait_time)],
            );
            tidb_goruntime::proc::sleep(wait_time);
        }
        self.requested.store(true, Ordering::SeqCst);
        self.waker.wake();
    }

    /// Go `!Server.health.Load()`: the shutdown started, and the server may
    /// still accept connections while it waits.
    pub(crate) fn has_started(&self) -> bool {
        self.started.load(Ordering::Acquire)
    }

    /// Go `Server.enterShutdownMode`.
    fn enter_shutdown_mode(&self) {
        self.started.store(true, Ordering::SeqCst);
        self.requested.store(true, Ordering::SeqCst);
    }

    /// Whether shutdown has been requested.
    #[must_use]
    pub fn is_shutdown_requested(&self) -> bool {
        self.requested.load(Ordering::Acquire)
    }
}

/// Shared per-server connection accounting and command admission. Every socket
/// for this server retains this authority, including dedicated worker threads.
pub struct ConnectionTracker {
    pub(crate) command_limiter: crate::conn::CommandLimiter,
    /// Go `Server.userResource`.
    pub(crate) user_resource: crate::user_connections::UserResource,
    /// Go `Server.clients`.
    pub(crate) clients: ServerClients,
    connection_ids: Arc<dyn Allocator + Send + Sync>,
    identity: Option<Arc<tidb_domain::server_id::ServerIdAuthority>>,
    active: AtomicUsize,
    max_active: AtomicUsize,
    accepted: AtomicU64,
    completed: AtomicU64,
    failed: AtomicU64,
}


/// Go `Server.clients`: the connections past their handshake, which
/// `checkConnectionCount` counts against `Instance.MaxConnections`.
#[derive(Default)]
pub(crate) struct ServerClients {
    count: AtomicUsize,
}

impl ServerClients {
    /// Go `Server.ConnectionCount`.
    pub(crate) fn connection_count(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }

    /// Go `Server.checkConnectionCount`: `openSession` refuses a connection
    /// while the registered ones reach the configured limit, read when the
    /// connection opens its session (`SET GLOBAL max_connections` applies).
    pub(crate) fn check_connection_count(
        &self,
    ) -> Result<(), tidb_terror::MysqlError> {
        let max_connections = tidb_config::config_tree::config::get_global_config().instance.max_connections;
        // When the value of Instance.MaxConnections is 0, the number of
        // connections is unlimited.
        if max_connections == 0 {
            return Ok(());
        }
        if self.connection_count() >= max_connections as usize {
            let error = tidb_server_err::ERR_CON_COUNT.gen_with_stack_by_args(&[]);
            tidb_logutil::bg_logger().error(
                "too many connections",
                &[
                    tidb_log::Field::new("max connections", tidb_log::Value::U64(u64::from(max_connections))),
                    tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string())),
                ],
            );
            return Err(tidb_terror::MysqlError::from_terror(&error));
        }
        Ok(())
    }

    /// Go `Server.registerConn`, with `onConn`'s deferred removal from
    /// `s.clients` when the returned guard drops.
    pub(crate) fn register_conn(&self) -> ClientRegistration<'_> {
        self.count.fetch_add(1, Ordering::AcqRel);
        ClientRegistration { clients: self }
    }
}

/// One connection in [`ServerClients`].
pub(crate) struct ClientRegistration<'a> {
    clients: &'a ServerClients,
}

impl Drop for ClientRegistration<'_> {
    fn drop(&mut self) {
        self.clients.count.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Default for ConnectionTracker {
    fn default() -> Self {
        Self::with_token_limit(tidb_config::config_tree::Config::default().token_limit)
    }
}

impl ConnectionTracker {
    fn with_token_limit(limit: usize) -> Self {
        let config = tidb_config::config_tree::Config {
            token_limit: limit,
            ..Default::default()
        };
        Self::with_config(&config, None, None)
    }

    /// `connection_ids` is the node's shared allocator when its session
    /// factory owns one (Go's `Domain.connIDAllocator`, which `newClientConn`
    /// reads through `dom.NextConnID`); otherwise the tracker builds the same
    /// allocator for itself.
    fn with_config(
        config: &tidb_config::config_tree::Config,
        identity: Option<Arc<tidb_domain::server_id::ServerIdAuthority>>,
        connection_ids: Option<Arc<dyn Allocator + Send + Sync>>,
    ) -> Self {
        // A multi-keyspace node's handshakes stop on its process
        // reservation's loss, not on one keyspace's (design §6.6).
        let identity = identity
            .filter(|_| config.enable_global_kill)
            .map(|identity| identity.admission());
        let connection_ids =
            connection_ids.unwrap_or_else(|| new_connection_id_allocator(config, identity.clone()));
        Self {
            command_limiter: crate::conn::CommandLimiter::new(config.token_limit),
            user_resource: crate::user_connections::UserResource::default(),
            clients: ServerClients::default(),
            connection_ids,
            identity,
            active: AtomicUsize::default(),
            max_active: AtomicUsize::default(),
            accepted: AtomicU64::default(),
            completed: AtomicU64::default(),
            failed: AtomicU64::default(),
        }
    }

    pub(crate) fn identity_lost(&self) -> bool {
        self.identity
            .as_ref()
            .is_some_and(|identity| identity.is_lost())
    }
}

impl fmt::Debug for ConnectionTracker {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectionTracker")
            .field("active", &self.active())
            .field("max_active", &self.max_active())
            .field("accepted", &self.accepted())
            .field("completed", &self.completed())
            .field("failed", &self.failed())
            .finish()
    }
}

impl ConnectionTracker {
    pub(crate) fn begin(self: &Arc<Self>) -> ConnectionLease {
        // Before the ID: a loss in between leaves the greeting stale.
        let greeting = self.identity.as_ref().and_then(|identity| identity.greeting());
        let id = self.connection_ids.next_id();
        self.accepted.fetch_add(1, Ordering::AcqRel);
        let active = self.active.fetch_add(1, Ordering::AcqRel) + 1;
        self.max_active.fetch_max(active, Ordering::AcqRel);
        ConnectionLease {
            tracker: Arc::clone(self),
            id,
            greeting,
            failed: false,
        }
    }

    /// Number of accepted connections currently inside their lifecycle.
    #[must_use]
    pub fn active(&self) -> usize {
        self.active.load(Ordering::Acquire)
    }

    /// Maximum simultaneously active connection count observed.
    #[must_use]
    pub fn max_active(&self) -> usize {
        self.max_active.load(Ordering::Acquire)
    }

    /// Total accepted connections.
    #[must_use]
    pub fn accepted(&self) -> u64 {
        self.accepted.load(Ordering::Acquire)
    }

    /// Total lifecycles released exactly once.
    #[must_use]
    pub fn completed(&self) -> u64 {
        self.completed.load(Ordering::Acquire)
    }

    /// Total lifecycles that ended on a connection error.
    #[must_use]
    pub fn failed(&self) -> u64 {
        self.failed.load(Ordering::Acquire)
    }
}

pub(crate) struct ConnectionLease {
    tracker: Arc<ConnectionTracker>,
    id: u64,
    /// The node identity's greeting, taken as the ID was allocated.
    greeting: Option<tidb_domain::server_id::Greeting>,
    failed: bool,
}

impl ConnectionLease {
    pub(crate) const fn id(&self) -> u64 {
        self.id
    }

    pub(crate) const fn greeting(&self) -> Option<tidb_domain::server_id::Greeting> {
        self.greeting
    }

    pub(crate) const fn mark_failed(&mut self) {
        self.failed = true;
    }
}

impl Drop for ConnectionLease {
    fn drop(&mut self) {
        // `active` falls last: a drain that waits for it to reach zero must
        // find this connection's outcome and released id already recorded.
        self.tracker.completed.fetch_add(1, Ordering::AcqRel);
        if self.failed {
            self.tracker.failed.fetch_add(1, Ordering::AcqRel);
        }
        self.tracker.connection_ids.release(self.id);
        let previous = self.tracker.active.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous > 0, "connection count underflow");
    }
}

struct IdentitySocketRegistration(Arc<tidb_domain::server_id::ServerIdAuthority>);
impl Drop for IdentitySocketRegistration {
    fn drop(&mut self) {
        self.0.set_connection_killer(None);
    }
}

struct ConnectionWork {
    stream: ClientSocket,
    peer_addr: PeerAddress,
    cancellation: ConnectionCancellation,
    registration: ActiveSocketRegistration,
}

struct WorkerConnectionConfig<F> {
    server_port: u16,
    max_allowed_packet: usize,
    tls: Option<Arc<MysqlTlsManager>>,
    /// Chooses each connection's keyspace from its user name when the node
    /// serves more than one (`crate::keyspace_registry`); `None` serves
    /// every connection from the node's one factory.
    router: Option<Arc<dyn ConnectionRouter<F>>>,
    proxy_protocol: Option<Arc<crate::proxy_protocol::ProxyProtocolListener>>,
    proxy_unix: bool,
}

impl<F> Clone for WorkerConnectionConfig<F> {
    fn clone(&self) -> Self {
        Self {
            server_port: self.server_port,
            max_allowed_packet: self.max_allowed_packet,
            tls: self.tls.clone(),
            router: self.router.clone(),
            proxy_protocol: self.proxy_protocol.clone(),
            proxy_unix: self.proxy_unix,
        }
    }
}

struct WorkerHandle {
    index: usize,
    join: WorkerJoin,
}

/// A connection's goroutine (a thread in the drain tests).
enum WorkerJoin {
    Thread(JoinHandle<()>),
    Goroutine(tidb_goruntime::proc::JoinHandle<()>),
}

impl WorkerJoin {
    fn is_finished(&self) -> bool {
        match self {
            Self::Thread(thread) => thread.is_finished(),
            Self::Goroutine(goroutine) => goroutine.is_finished(),
        }
    }

    fn join(self) -> std::thread::Result<()> {
        match self {
            Self::Thread(thread) => thread.join(),
            Self::Goroutine(goroutine) => goroutine.join(),
        }
    }
}

impl From<JoinHandle<()>> for WorkerJoin {
    fn from(thread: JoinHandle<()>) -> Self {
        Self::Thread(thread)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerTerminalKind {
    Returned,
    Panicked,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct WorkerTerminal {
    index: usize,
    kind: WorkerTerminalKind,
}

/// The terminal channel's sender: a PANICKED serving thread also wakes the
/// accept loop, so admission stops at once rather than at the next client.
/// A thread that merely returned needs no wake; the loop reaps it on its next
/// pass.
#[derive(Clone)]
struct TerminalSender {
    sender: mpsc::Sender<WorkerTerminal>,
    waker: AcceptWaker,
}

impl TerminalSender {
    fn send(&self, terminal: WorkerTerminal) -> Result<(), mpsc::SendError<WorkerTerminal>> {
        let sent = self.sender.send(terminal);
        if terminal.kind == WorkerTerminalKind::Panicked {
            self.waker.wake();
        }
        sent
    }
}

impl From<mpsc::Sender<WorkerTerminal>> for TerminalSender {
    fn from(sender: mpsc::Sender<WorkerTerminal>) -> Self {
        Self {
            sender,
            waker: AcceptWaker::default(),
        }
    }
}

struct WorkerTerminalGuard {
    index: usize,
    terminal: TerminalSender,
    kind: WorkerTerminalKind,
}

#[cfg(test)]
mod terminal_progress;

impl WorkerTerminalGuard {
    fn new(index: usize, terminal: TerminalSender) -> Self {
        Self { index, terminal, kind: WorkerTerminalKind::Panicked }
    }

    fn run(index: usize, terminal: TerminalSender, work: impl FnOnce()) {
        // A sibling can suspend in Drop during unwinding. The thread's
        // panic flag then belongs to that sibling, not this connection.
        let mut guard = Self::new(index, terminal);
        work();
        guard.kind = WorkerTerminalKind::Returned;
    }
}

impl Drop for WorkerTerminalGuard {
    fn drop(&mut self) {
        let _ = self.terminal.send(WorkerTerminal {
            index: self.index,
            kind: self.kind,
        });
    }
}

/// Surfaces a PANICKED connection goroutine to the accept loop so admission
/// stops, draining everything else. A goroutine reporting `Returned` is just
/// its one client disconnecting -- exactly how Go's per-connection goroutines
/// end, thousands of times over a server's life -- so only an actual panic
/// stops admission here.
fn poll_terminal(terminal: &mpsc::Receiver<WorkerTerminal>) -> Result<(), SqlNodeError> {
    while let Ok(worker) = terminal.try_recv() {
        if worker.kind == WorkerTerminalKind::Panicked {
            return Err(SqlNodeError::WorkerTerminated {
                index: worker.index,
                panicked: true,
            });
        }
    }
    Ok(())
}

#[derive(Default)]
struct ActiveSockets {
    streams: Mutex<Vec<ActiveSocket>>,
}

struct ActiveSocket {
    key: u64,
    stream: ClientSocket,
    cancellation: ConnectionCancellation,
    idle: Arc<AtomicBool>,
    /// Go `conn.getCtx().Session.GetCommitWaitGroup()`.
    commits: Option<Arc<WaitGroup>>,
}

/// One connection in [`ActiveSockets`], held by the connection itself.
pub(crate) struct ActiveSocketRegistration {
    key: u64,
    sockets: Arc<ActiveSockets>,
    /// Go `connStatusReading` outside a transaction: the connection waits for
    /// a command and holds no work a drain must wait for.
    idle: Arc<AtomicBool>,
    /// The address of the wait group the entry holds: a reset connection has
    /// a new session, and so a new group.
    commits: std::cell::Cell<usize>,
    shutdown: ShutdownHandle,
}

impl ActiveSocketRegistration {
    /// The connection is about to wait for a command (Go
    /// `CompareAndSwapStatus(connStatusDispatching, connStatusReading)`) in a
    /// session whose background commits are `commits`.
    pub(crate) fn begin_reading(&self, in_txn: bool, commits: Option<&Arc<WaitGroup>>) {
        if let Some(commits) = commits {
            let address = Arc::as_ptr(commits) as usize;
            if self.commits.replace(address) != address {
                self.sockets.set_commits(self.key, Arc::clone(commits));
            }
        }
        self.idle.store(!in_txn, Ordering::Release);
    }

    /// The connection has a command to run (Go
    /// `CompareAndSwapStatus(connStatusReading, connStatusDispatching)`).
    /// Must come before [`Self::in_shutdown_mode`]: a drain that took this
    /// connection for idle has entered shutdown mode by then.
    pub(crate) fn begin_dispatch(&self) {
        self.idle.store(false, Ordering::SeqCst);
    }

    /// Go `server.inShutdownMode.Load()`.
    pub(crate) fn in_shutdown_mode(&self) -> bool {
        self.shutdown.requested.load(Ordering::SeqCst)
    }

    /// Go `!server.health.Load()`.
    pub(crate) fn is_shutting_down(&self) -> bool {
        self.shutdown.has_started()
    }
}

impl Drop for ActiveSocketRegistration {
    fn drop(&mut self) {
        self.sockets.remove(self.key);
    }
}

impl ActiveSockets {
    fn lock_streams(&self) -> tidb_goruntime::sync::MutexGuard<'_, Vec<ActiveSocket>> {
        self.streams.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn register(
        self: &Arc<Self>,
        key: u64,
        stream: ClientSocket,
        cancellation: ConnectionCancellation,
        shutdown: ShutdownHandle,
    ) -> ActiveSocketRegistration {
        // Go registers a connection once its handshake succeeded; until its
        // first command one still in it holds no drain up.
        let idle = Arc::new(AtomicBool::new(true));
        self.lock_streams().push(ActiveSocket {
            key,
            stream,
            cancellation,
            idle: Arc::clone(&idle),
            commits: None,
        });
        ActiveSocketRegistration { key, sockets: Arc::clone(self), idle, commits: std::cell::Cell::new(0), shutdown }
    }

    fn set_commits(&self, key: u64, commits: Arc<WaitGroup>) {
        if let Some(socket) = self.lock_streams().iter_mut().find(|socket| socket.key == key) {
            socket.commits = Some(commits);
        }
    }

    /// The background commits of every connection.
    fn commits(&self) -> Vec<Arc<WaitGroup>> {
        self.lock_streams().iter().filter_map(|socket| socket.commits.clone()).collect()
    }

    fn remove(&self, key: u64) {
        self.lock_streams().retain(|socket| socket.key != key);
    }

    fn len(&self) -> usize {
        self.lock_streams().len()
    }

    /// The connections with a running command or an open transaction.
    fn busy(&self) -> usize {
        self.lock_streams().iter().filter(|socket| !socket.idle.load(Ordering::SeqCst)).count()
    }

    fn shutdown_all(&self) -> usize {
        let streams = self.lock_streams();
        for socket in streams.iter() {
            socket.cancellation.cancel();
            let _ = socket.stream.shutdown(Shutdown::Both);
        }
        streams.len()
    }

    fn cancel_queries(&self) {
        for socket in self.lock_streams().iter() {
            socket.cancellation.cancel();
        }
    }
}

/// A loopback SQL node serving each accepted connection on its own goroutine
/// -- Go's `go s.onConn(clientConn)` per accept -- under a bounded
/// accepted-socket queue.
pub struct ConcurrentSqlNode<F: QuerySessionFactory> {
    /// Go `Server.cfg`.
    config: NodeConfig,
    /// Go's TCP listener, when `host` is configured.
    listener: Option<TcpListener>,
    /// Go `proxyprotocol.NewLazyListener` around the first listener, when
    /// `proxy-protocol.networks` is configured.
    proxy_protocol: Option<Arc<crate::proxy_protocol::ProxyProtocolListener>>,
    /// Go's `socket` listener, when `socket` is configured.
    socket: Option<SocketListener>,
    factory: Arc<F>,
    users: Arc<ConfiguredUserStore>,
    /// See [`WorkerConnectionConfig::router`].
    router: Option<Arc<dyn ConnectionRouter<F>>>,
    tracker: Arc<ConnectionTracker>,
    /// Shared TLS owner; each accepted connection uses its current material
    /// to advertise `CLIENT_SSL` and retains that snapshot through handshake.
    tls: Arc<MysqlTlsManager>,
    /// This server's `SHOW STATUS` provider, unregistered when it drops.
    _statistics: crate::stat::RegisteredStatistics,
    _tls_rotation: Option<TlsRotation>,
    /// Go `Server.authTokenCancelFunc`: stops the JWKS reload on drop.
    _auth_token_jwks: Option<AuthTokenJwksReload>,
    shutdown: ShutdownHandle,
    /// A test override of Go `GracefulCloseConnectionsTimeout`.
    shutdown_grace: Option<Duration>,
    /// Go `Server.autoIDService`, which a starter node's standby shutdown
    /// closes before it waits for its connections.
    auto_id: Option<Arc<tidb_autoid_service::Service>>,
    /// Go `Server` as a session manager, for the standby controller.
    session_manager: Option<Arc<dyn tidb_sessmgr::processinfo::SessionManager>>,
    _server_memory_limit: Option<HandleRunner>,
    _memory_usage_alarm: Option<HandleRunner>,
}

/// Go `go dom.ExpensiveQueryHandle().SetSessionManager(svr).Run()`: the
/// handle runs until its domain closes the exit it was built over.
pub(crate) fn run_expensive_query_handle(
    handle: Arc<tidb_expensivequery::Handle>,
    manager: Arc<dyn tidb_sessmgr::processinfo::SessionManager>,
) {
    handle.set_session_manager(manager);
    tidb_goruntime::go::spawn(move || handle.run());
}

/// One of the server's background handles: told to exit and joined when
/// dropped.
struct HandleRunner {
    exit: mpsc::Sender<()>,
    thread: Option<tidb_goruntime::proc::JoinHandle<()>>,
}

impl HandleRunner {
    /// Go `servermemorylimit.Handle`'s.
    fn start_server_memory_limit(manager: Arc<dyn tidb_sessmgr::processinfo::SessionManager>) -> Self {
        let (exit, receiver) = mpsc::unbounded();
        let mut handle = tidb_servermemorylimit::new_server_memory_limit_handle(receiver);
        handle.set_session_manager(manager);
        let thread = tidb_goruntime::go::spawn(move || handle.run());
        Self {
            exit,
            thread: Some(thread),
        }
    }
}

impl Drop for HandleRunner {
    fn drop(&mut self) {
        let _ = self.exit.send(());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl HandleRunner {
    /// Go `memoryusagealarm.Handle`'s.
    fn start_memory_usage_alarm(manager: Arc<dyn tidb_sessmgr::processinfo::SessionManager>) -> Self {
        let (exit, receiver) = tidb_goruntime::chan::unbounded();
        let handle = tidb_memoryusagealarm::Handle::new(
            receiver,
            Arc::new(tidb_memoryusagealarm::TiDBConfigProvider),
        );
        handle.set_session_manager(Some(manager));
        let thread = tidb_goruntime::go::spawn(move || handle.run());
        Self {
            exit,
            thread: Some(thread),
        }
    }
}

/// Go `setSystemTimeZoneVariable`: `@@system_time_zone` is the zone the
/// cluster was bootstrapped in, which `mysql.tidb` holds, not this host's.
/// `setSysTimeZoneOnce` keeps servers of one process from racing on it.
pub(crate) fn set_system_time_zone_variable() {
    static SET_SYS_TIME_ZONE_ONCE: std::sync::Once = std::sync::Once::new();
    SET_SYS_TIME_ZONE_ONCE.call_once(|| match tidb_timeutil::get_system_tz() {
        Ok(tz) => tidb_variable::sysvar::set_sys_var(tidb_vardef::sysvar::SYSTEM_TIME_ZONE, &tz),
        Err(error) => tidb_logutil::bg_logger().error(
            "Error getting SystemTZ, use default value instead",
            &[
                crate::zap_error(error.to_string()),
                tidb_log::Field::string(
                    "default system_time_zone",
                    tidb_variable::sysvar::get_sys_var(tidb_vardef::sysvar::SYSTEM_TIME_ZONE)
                        .map_or("", |definition| definition.value),
                ),
            ],
        ),
    });
}

impl<F: QuerySessionFactory> ConcurrentSqlNode<F> {
    /// Go `createServer` with its listener: [`Self::new`],
    /// [`Self::prepare_for_activation`] and [`Self::init_tidb_listener`].
    pub fn bind(
        config: &NodeConfig,
        factory: Arc<F>,
        users: Arc<ConfiguredUserStore>,
    ) -> Result<Self, SqlNodeError> {
        let mut node = Self::new(config, factory, users)?;
        node.prepare_for_activation()?;
        node.init_tidb_listener()?;
        Ok(node)
    }

    /// Go `NewServer`: the server before it listens.
    pub fn new(
        config: &NodeConfig,
        factory: Arc<F>,
        users: Arc<ConfiguredUserStore>,
    ) -> Result<Self, SqlNodeError> {
        set_system_time_zone_variable();
        let tls =
            MysqlTlsManager::new(config).map_err(|error| SqlNodeError::Tls(error.to_string()))?;
        let tls_variables = tls.variables();
        if tls.current().is_some() {
            // Go `NewServer`, once a TLS config is in place.
            let client_verification = tls_variables
                .iter()
                .any(|(name, value)| *name == "ssl_ca" && !value.is_empty());
            tidb_logutil::bg_logger().info(
                "mysql protocol server secure connection is enabled",
                &[tidb_log::Field::new(
                    "client verification enabled",
                    tidb_log::Value::Bool(client_verification),
                )],
            );
        }
        factory.install_tls_manager(tls.clone(), tls_variables);
        // Go `NewServer`: `variable.RegisterStatistics(s)`.
        let statistics = crate::stat::RegisteredStatistics::register(Arc::new(
            crate::stat::ServerStatistics {
                tls: Arc::clone(&tls),
            },
        ));
        let tls_rotation = TlsRotation::start(Arc::clone(&tls));
        let auth_token_jwks = AuthTokenJwksReload::start(&tidb_config::config_tree::config::get_global_config().security);
        let session_manager = factory.session_manager();
        let server_memory_limit = session_manager
            .as_ref()
            .map(|manager| HandleRunner::start_server_memory_limit(Arc::clone(manager)));
        if let (Some(handle), Some(manager)) = (factory.expensive_query_handle(), &session_manager) {
            run_expensive_query_handle(handle, Arc::clone(manager));
        }
        let standby_session_manager = session_manager.clone();
        let memory_usage_alarm = session_manager.map(HandleRunner::start_memory_usage_alarm);
        let shutdown = ShutdownHandle::default();
        let tracker = Arc::new(ConnectionTracker::with_config(
            &config.global_config,
            factory.server_identity(),
            factory.connection_ids(),
        ));
        Ok(Self {
            config: config.clone(),
            listener: None,
            router: None,
            proxy_protocol: None,
            socket: None,
            factory,
            users,
            tracker,
            tls,
            _statistics: statistics,
            _tls_rotation: tls_rotation,
            _auth_token_jwks: auth_token_jwks,
            shutdown,
            shutdown_grace: None,
            auto_id: None,
            session_manager: standby_session_manager,
            _server_memory_limit: server_memory_limit,
            _memory_usage_alarm: memory_usage_alarm,
        })
    }

    /// What Go `main` does with the created server before it runs it: a
    /// standby node binds its listener and answers the activation API, and
    /// `keyspace-activate-mode` ends here.
    pub fn prepare_for_activation(&mut self) -> Result<(), SqlNodeError> {
        // Go `standbyController.PrepareForActivation(svr)`: the activation
        // API answers once the listener is bound (or with its failure).
        if let Some(controller) = crate::standby_node::standby_controller() {
            let bound = self.init_tidb_listener();
            controller.end_standby(bound.as_ref().err().map(ToString::to_string));
            bound?;
        }
        // Go `main`: `svr.StandbyController.OnServerCreated(svr)`.
        if let Some(controller) = crate::standby_node::server_standby_controller() {
            controller.on_server_created(Arc::new(crate::standby_node::NodeStandbyServer {
                tracker: Arc::clone(&self.tracker),
                session_manager: self.session_manager.clone(),
                auto_id: None,
            }));
        }
        // Go `main`: `if deploymode.IsStarter() && cfg.KeyspaceActivateMode {
        // exitAfterKeyspaceActivate(svr, storage, dom) }` -- the node closes
        // as soon as its server is created, and the process exits cleanly.
        if tidb_config_deploymode::is_starter()
            && tidb_config::config_tree::config::get_global_config().keyspace_activate_mode
        {
            tidb_logutil::bg_logger().info("keyspace activation completed, exiting", &[]);
            self.shutdown.shutdown();
        }
        Ok(())
    }

    /// Go `initTiDBListener`: binds what is configured and not bound yet.
    pub fn init_tidb_listener(&mut self) -> Result<(), SqlNodeError> {
        if self.listener.is_some() || self.socket.is_some() {
            return Ok(());
        }
        let config = &self.config;
        // Go's listener blocks in `Accept`; shutdown and a panicked serving
        // thread wake it (`AcceptWaker`).
        // Go `initTiDBListener`: an empty `host` is no TCP listener.
        let listener = if !config.host.is_empty() {
            crate::net_listen::listen_tcp(&config.host, config.port, config.global_config.enable_tcp4_only).map(Some)
        } else if config.socket.is_empty() {
            Err(std::io::Error::other(
                "Server not configured to listen on either -socket or -host and -port",
            ))
        } else {
            Ok(None)
        }
        .map_err(SqlNodeError::Bind)?;
        if listener.is_some() {
            crate::log_mysql_listening(&config.host, config.port);
        }
        let socket = (!config.socket.is_empty())
            .then(|| SocketListener::bind(&config.socket))
            .transpose()?;
        let proxy_config = &config.global_config.proxy_protocol;
        let proxy_protocol = (!proxy_config.networks.is_empty())
            .then(|| {
                crate::proxy_protocol::ProxyProtocolListener::new(&proxy_config.networks, proxy_config.fallbackable)
                    .map(Arc::new)
                    .map_err(|error| {
                        tidb_logutil::bg_logger().error("ProxyProtocol networks parameter invalid", &[]);
                        SqlNodeError::Bind(std::io::Error::other(error))
                    })
            })
            .transpose()?;
        if proxy_protocol.is_some() {
            let (name, value) =
                if listener.is_some() { ("host", &config.host) } else { ("socket", &config.socket) };
            tidb_logutil::bg_logger().info(
                "server is running MySQL protocol (through PROXY protocol)",
                &[tidb_log::Field::new(name, tidb_log::Value::Str(value.clone()))],
            );
        }
        if let Some(listener) = &listener {
            self.shutdown.waker.bind_to(listener);
        }
        #[cfg(unix)]
        if let (None, Some(socket)) = (&listener, &socket) {
            self.shutdown.waker.bind_to_socket(&socket.path);
        }
        self.listener = listener;
        self.socket = socket;
        self.proxy_protocol = proxy_protocol;
        Ok(())
    }

    /// Returns the operating-system-selected listener address: `0.0.0.0:0`
    /// for a node that serves its `socket` only.
    pub fn local_addr(&self) -> Result<SocketAddr, SqlNodeError> {
        match &self.listener {
            Some(listener) => listener.local_addr().map_err(SqlNodeError::Listener),
            None => Ok((std::net::Ipv4Addr::UNSPECIFIED, 0).into()),
        }
    }

    /// Returns shared exact connection lifecycle counters.
    #[must_use]
    pub fn tracker(&self) -> Arc<ConnectionTracker> {
        Arc::clone(&self.tracker)
    }

    /// Returns the signal that stops acceptance and starts worker drain.
    #[must_use]
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        self.shutdown.clone()
    }

    /// Returns the configured bound on graceful connection drain: Go
    /// `cleanup`'s `GracefulCloseConnectionsTimeout` seconds, read when the
    /// drain starts, unless a test overrode it.
    #[must_use]
    pub fn shutdown_grace_ms(&self) -> u128 {
        self.shutdown_grace().as_millis()
    }

    fn shutdown_grace(&self) -> Duration {
        self.shutdown_grace.unwrap_or_else(|| {
            let timeout = tidb_config::config_tree::config::get_global_config().graceful_close_connections_timeout;
            Duration::from_secs(u64::try_from(timeout).unwrap_or(0))
        })
    }

    /// Overrides the graceful drain interval for deterministic lifecycle tests.
    #[must_use]
    pub fn with_shutdown_grace(mut self, grace: Duration) -> Self {
        self.shutdown_grace = Some(grace);
        self
    }

    /// Serves each connection from the keyspace its user name selects.
    #[must_use]
    pub(crate) fn with_router(mut self, router: Arc<dyn ConnectionRouter<F>>) -> Self {
        self.router = Some(router);
        self
    }

    /// The TLS owner this node bound, for the keyspaces it opens later.
    pub(crate) fn tls_manager(&self) -> Arc<MysqlTlsManager> {
        Arc::clone(&self.tls)
    }

    /// Go `Server.autoIDService`: the service this node's standby shutdown
    /// closes.
    #[must_use]
    pub fn with_auto_id_service(
        mut self,
        auto_id: Option<Arc<tidb_autoid_service::Service>>,
    ) -> Self {
        self.auto_id = auto_id;
        self
    }

    /// Runs the production accept loop indefinitely.
    pub fn run(self) -> Result<(), SqlNodeError> {
        self.run_accept_loop(None)
    }

    /// Accepts exactly `connections` sockets, then drains all fixed workers.
    ///
    /// This bounded entry point exists for lifecycle and concurrency proofs;
    /// production uses [`Self::run`].
    pub fn serve_connections(self, connections: usize) -> Result<(), SqlNodeError> {
        self.run_accept_loop(Some(connections))
    }

    fn run_accept_loop(self, limit: Option<usize>) -> Result<(), SqlNodeError> {
        // Go `Server.Run`, and `closeListener` once every worker is done.
        let event = |name| tidb_metrics::server::EVENT_TOTAL.with_label_values(&[name]).inc();
        event("server-start");
        let result = self.run_accept_loop_with(limit, prepare_accepted_stream);
        event("server-stop");
        result
    }

    fn run_accept_loop_with<P>(
        self,
        limit: Option<usize>,
        mut prepare_stream: P,
    ) -> Result<(), SqlNodeError>
    where
        P: FnMut(&ClientSocket) -> Result<(), SqlNodeError>,
    {
        // Go `Server.Run`: the plaintext slow-query worker is independent of
        // tidb_redact_log. Tests start it explicitly when they exercise
        // slow-query cache behavior.
        if !tidb_intest::in_test() {
            tidb_executor::slow_query_cache::start_slow_query_cache();
        }
        // Go `Server.Run`: `s.health.Store(true)`.
        if !self.shutdown.is_shutdown_requested() {
            crate::standby_node::SERVER_HEALTH.store(true, Ordering::Release);
        }
        let active_sockets = Arc::new(ActiveSockets::default());
        // Includes sockets still in authentication, before ProcessRegistry has
        // a SQL session. A lost lease must retire those IDs as well.
        let _identity_registration = self.tracker.identity.as_ref().map(|identity| {
            let sockets = Arc::clone(&active_sockets);
            identity.set_connection_killer(Some(Arc::new(move || {
                sockets.cancel_queries();
                sockets.shutdown_all();
            })));
            IdentitySocketRegistration(Arc::clone(identity))
        });
        // Go `go s.onConn(clientConn)`: one goroutine per accepted
        // connection, nothing pre-spawned.
        let (terminal_channel, terminal_workers) = mpsc::unbounded();
        let terminal_sender = TerminalSender {
            sender: terminal_channel,
            waker: self.shutdown.waker.clone(),
        };

        let (acceptors, incoming) = Acceptors::start(self.listener.as_ref(), self.socket.as_ref())?;
        let mut accepted = 0_usize;
        let mut dedicated_workers: Vec<WorkerHandle> = Vec::new();
        let mut next_worker_index = 0;
        let connection_config = WorkerConnectionConfig {
            server_port: self.config.port,
            max_allowed_packet: self.config.max_allowed_packet,
            tls: Some(Arc::clone(&self.tls)),
            router: self.router.clone(),
            proxy_protocol: self.proxy_protocol.clone(),
            proxy_unix: self.listener.is_none(),
        };
        let accept_result = (|| loop {
            if limit == Some(accepted) || self.shutdown.is_shutdown_requested() {
                break Ok(());
            }
            // A panicked or returned worker must stop admission promptly, so
            // the terminal channel is polled on every iteration -- not only
            // while the loop idles inside accept.
            poll_terminal(&terminal_workers)?;
            // Reap connection goroutines whose client has gone, so the
            // drain's join list holds only live connections.
            dedicated_workers = dedicated_workers
                .drain(..)
                .filter_map(|handle| {
                    if handle.join.is_finished() {
                        // A panic already surfaced through the terminal guard,
                        // so the join outcome itself needs no handling: the
                        // point is releasing the dead thread's stack.
                        let _ = handle.join.join();
                        None
                    } else {
                        Some(handle)
                    }
                })
                .collect();
            let (stream, peer_addr) = match incoming.recv() {
                Ok(Ok(connection)) => connection,
                Ok(Err(error)) => break Err(SqlNodeError::Listener(error)),
                Err(mpsc::RecvError) => {
                    break Err(SqlNodeError::Listener(std::io::Error::other(
                        "every listener stopped",
                    )))
                }
            };
            // A wake (shutdown, or a panicked serving thread) is a connection
            // the loop drops unserved, as Go's closed listener ends `Accept`.
            if self.shutdown.is_shutdown_requested() {
                drop(stream);
                break Ok(());
            }
            if let Err(error) = poll_terminal(&terminal_workers) {
                drop(stream);
                break Err(error);
            }
            if self.tracker.identity_lost() {
                drop(stream);
                continue;
            }
            // Go `newConn` logs a socket option it could not set and serves
            // the connection anyway: one client's socket never ends the
            // listener (a peer that already closed fails its handshake).
            if let Err(error) = prepare_stream(&stream) {
                tidb_logutil::bg_logger()
                    .error("failed to set connection socket options", &[crate::zap_error(error)]);
            }
            let connection_key = u64::try_from(accepted)
                .ok()
                .and_then(|value| value.checked_add(1))
                .expect("accepted connection count fits u64");
            let cancellation = ConnectionCancellation::default();
            let registration = active_sockets.register(
                connection_key,
                stream.try_clone().map_err(SqlNodeError::Listener)?,
                cancellation.clone(),
                self.shutdown.clone(),
            );
            // Go `go s.onConn(clientConn)`: every connection on its own
            // goroutine, on a connection worker.
            {
                let index = next_worker_index;
                next_worker_index += 1;
                let job = dedicated_connection_job(
                    index,
                    stream,
                    peer_addr,
                    cancellation,
                    registration,
                    Arc::clone(&self.factory),
                    Arc::clone(&self.users),
                    Arc::clone(&self.tracker),
                    connection_config.clone(),
                    terminal_sender.clone(),
                );
                match tidb_goruntime::proc::spawn_connection(SQL_WORKER_STACK_BYTES, job) {
                    Ok(join) => dedicated_workers.push(WorkerHandle { index, join: WorkerJoin::Goroutine(join) }),
                    Err(error) => break Err(SqlNodeError::WorkerSpawn(error)),
                }
                accepted += 1;
            }
        })();

        acceptors.stop(&self.shutdown.waker);
        // Go `Server.startShutdown`: a starter node hands its shutdown to the
        // standby controller before its listener closes.
        crate::standby_node::on_server_shutdown(Arc::new(crate::standby_node::NodeStandbyServer {
            tracker: Arc::clone(&self.tracker),
            session_manager: self.session_manager.clone(),
            auto_id: self.auto_id.clone(),
        }));
        drop(terminal_sender);
        let workers = dedicated_workers;
        // Go `cleanup`.
        self.factory.stop_auto_analyze();
        // Go `cleanup`: a forced starter shutdown waits for no client.
        let drain_client_wait = if tidb_config_deploymode::is_starter()
            && crate::standby_node::get_force_shutdown()
        {
            Duration::ZERO
        } else {
            self.shutdown_grace()
        };
        // A bounded run ([`Self::serve_connections`]) serves its connections
        // to their end; every other end of the loop is Go's shutdown.
        let clients = if accept_result.is_ok() && !self.shutdown.is_shutdown_requested() {
            DrainClients::All
        } else {
            self.shutdown.enter_shutdown_mode();
            DrainClients::Busy
        };
        let kill_sys_processes = || self.factory.kill_sys_processes();
        let drain_result = drain_workers(workers, &active_sockets, clients, drain_client_wait, &kill_sys_processes);
        // Kill sys processes such as auto analyze. Otherwise, the server cannot exit until auto analyze is
        // finished (Go issue 40038).
        kill_sys_processes();
        combine_node_results(accept_result, drain_result)
    }
}

/// Go's `socket` listener (`net.Listen("unix", cfg.Socket)`). Go's
/// `UnixListener` unlinks its socket file on `Close`; dropping this does.
struct SocketListener {
    #[cfg(unix)]
    listener: std::os::unix::net::UnixListener,
    path: std::path::PathBuf,
}

impl SocketListener {
    #[cfg(unix)]
    fn bind(socket: &str) -> Result<Self, SqlNodeError> {
        cleanup_stale_socket(socket)?;
        let listener =
            std::os::unix::net::UnixListener::bind(socket).map_err(SqlNodeError::Bind)?;
        tidb_logutil::bg_logger().info(
            "server is running MySQL protocol",
            &[tidb_log::Field::new("socket", tidb_log::Value::Str(socket.to_owned()))],
        );
        Ok(Self {
            listener,
            path: socket.into(),
        })
    }

    #[cfg(not(unix))]
    fn bind(_socket: &str) -> Result<Self, SqlNodeError> {
        Err(SqlNodeError::Bind(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "Unix-domain sockets are not supported on this platform",
        )))
    }
}

impl Drop for SocketListener {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Go `cleanupStaleSocket`: a socket file a previous server left behind is
/// removed, but a live socket or a file that is no socket is an error.
#[cfg(unix)]
fn cleanup_stale_socket(socket: &str) -> Result<(), SqlNodeError> {
    use std::os::unix::fs::FileTypeExt;
    let refuse = |message: String| SqlNodeError::Bind(std::io::Error::other(message));
    let metadata = match std::fs::metadata(socket) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(SqlNodeError::Bind(error)),
    };
    if !metadata.file_type().is_socket() {
        return Err(refuse(format!(
            "the specified socket file {socket} is a {:?} instead of a socket file",
            metadata.file_type()
        )));
    }
    if std::os::unix::net::UnixStream::connect(socket).is_ok() {
        return Err(refuse(format!(
            "unix socket {socket} exists and is functional, not removing it"
        )));
    }
    std::fs::remove_file(socket).map_err(|error| {
        refuse(format!("failed to cleanup stale Unix socket file {socket}: {error}"))
    })
}

type Accepted = std::io::Result<(ClientSocket, PeerAddress)>;

/// Go's `startNetworkListener` per listener: each accepts on its own thread
/// and hands connections to the one accept loop.
struct Acceptors {
    stop: Arc<AtomicBool>,
    threads: Vec<JoinHandle<()>>,
    socket_path: Option<std::path::PathBuf>,
}

impl Acceptors {
    fn start(
        listener: Option<&TcpListener>,
        socket: Option<&SocketListener>,
    ) -> Result<(Self, mpsc::Receiver<Accepted>), SqlNodeError> {
        let stop = Arc::new(AtomicBool::new(false));
        let (sender, incoming) = mpsc::unbounded::<Accepted>();
        let mut threads = Vec::new();
        if let Some(listener) = listener {
            let tcp = listener.try_clone().map_err(SqlNodeError::Listener)?;
            threads.push(Self::spawn(&stop, &sender, move || {
                tcp.accept()
                    .map(|(stream, address)| (ClientSocket::from(stream), PeerAddress::Tcp(crate::net_listen::canonical_peer(address))))
            })?);
        }
        #[cfg(unix)]
        if let Some(socket) = socket {
            let unix = socket.listener.try_clone().map_err(SqlNodeError::Listener)?;
            threads.push(Self::spawn(&stop, &sender, move || {
                // The peer's address is unused (Go's `PeerHost` is
                // `localhost`), and std's `accept` fails on macOS for an
                // unnamed client whose address it cannot parse.
                rustix::net::accept(&unix)
                    .map(|fd| {
                        (
                            ClientSocket::from(std::os::unix::net::UnixStream::from(fd)),
                            PeerAddress::Unix,
                        )
                    })
                    .map_err(std::io::Error::from)
            })?);
        }
        Ok((
            Self {
                stop,
                threads,
                socket_path: socket.map(|socket| socket.path.clone()),
            },
            incoming,
        ))
    }

    fn spawn(
        stop: &Arc<AtomicBool>,
        sender: &mpsc::Sender<Accepted>,
        mut accept: impl FnMut() -> Accepted + Send + 'static,
    ) -> Result<JoinHandle<()>, SqlNodeError> {
        let stop = Arc::clone(stop);
        let sender = sender.clone();
        tidb_goruntime::proc::spawn_thread(std::thread::Builder::new()
            .name("tidb-sql-accept".to_owned()), move || loop {
                let accepted = accept();
                if stop.load(Ordering::Acquire) {
                    return;
                }
                match accepted {
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(error) => {
                        let _ = sender.send(Err(error));
                        return;
                    }
                    Ok(connection) => {
                        if sender.send(Ok(connection)).is_err() {
                            return;
                        }
                    }
                }
            })
            .map_err(SqlNodeError::WorkerSpawn)
    }

    /// Ends every acceptor: each is woken out of its `accept` by one
    /// connection it then drops, as Go's closed listener ends `Accept`.
    fn stop(self, waker: &AcceptWaker) {
        self.stop.store(true, Ordering::Release);
        waker.wake();
        #[cfg(unix)]
        let socket_woken = self
            .socket_path
            .as_ref()
            .is_none_or(|path| std::os::unix::net::UnixStream::connect(path).is_ok());
        #[cfg(not(unix))]
        let socket_woken = true;
        for thread in self.threads {
            if socket_woken || thread.is_finished() {
                let _ = thread.join();
            }
        }
    }
}

type WorkerJob = Box<dyn FnOnce() + Send + 'static>;

/// Serves one accepted connection to completion on its goroutine: the
/// handshake/query loop Go runs inside every `onConn` goroutine.
fn serve_connection_work<F: QuerySessionFactory>(
    work: ConnectionWork,
    factory: &Arc<F>,
    users: &Arc<ConfiguredUserStore>,
    tracker: &Arc<ConnectionTracker>,
    connection: &WorkerConnectionConfig<F>,
) {
    let ConnectionWork {
        stream,
        peer_addr,
        cancellation,
        registration,
    } = work;
    let tls = connection
        .tls
        .as_ref()
        .and_then(|manager| manager.current());
    // The connection logs and counts its own end.
    let _ = serve_mysql_connection_with_runtime(
        stream,
        peer_addr,
        cancellation,
        factory.as_ref(),
        users.as_ref(),
        connection.router.as_deref(),
        tracker,
        MysqlConnectionRuntime {
            server_port: Some(connection.server_port),
            max_allowed_packet: connection.max_allowed_packet,
            tls: tls.as_ref(),
            proxy_protocol: connection
                .proxy_protocol
                .as_deref()
                .filter(|_| peer_addr.is_unix_socket() == connection.proxy_unix),
            client_registration: Some(registration),
        },
    );
}

/// Builds the job for the goroutine that serves exactly ONE accepted socket,
/// Go's per-connection goroutine (`server.go`: `go s.onConn(clientConn)`).
/// The terminal guard reports a panic, so admission stops when a connection
/// goroutine dies unexpectedly.
#[allow(clippy::too_many_arguments)]
fn dedicated_connection_job<F: QuerySessionFactory>(
    index: usize,
    stream: ClientSocket,
    peer_addr: PeerAddress,
    cancellation: ConnectionCancellation,
    registration: ActiveSocketRegistration,
    factory: Arc<F>,
    users: Arc<ConfiguredUserStore>,
    tracker: Arc<ConnectionTracker>,
    connection: WorkerConnectionConfig<F>,
    terminal: TerminalSender,
) -> WorkerJob {
    Box::new(move || {
        WorkerTerminalGuard::run(index, terminal, || serve_connection_work(
            ConnectionWork {
                stream,
                peer_addr,
                cancellation,
                registration,
            },
            &factory,
            &users,
            &tracker,
            &connection,
        ));
    })
}

fn join_worker_failures(workers: Vec<WorkerHandle>) -> Vec<SqlNodeError> {
    let mut panicked = Vec::new();
    for worker in workers {
        if worker.join.join().is_err() {
            panicked.push(worker.index);
        }
    }
    if panicked.is_empty() {
        Vec::new()
    } else {
        vec![SqlNodeError::WorkersPanicked { indexes: panicked }]
    }
}

/// Which connections a drain waits for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DrainClients {
    /// Those with a running command or an open transaction, as Go's shutdown.
    Busy,
    /// Every one, until its client leaves.
    All,
}

/// Go `cleanup`'s `cancelClientWait`.
const CANCEL_CLIENT_WAIT: Duration = Duration::from_secs(1);

/// Go `Server.DrainClients`: waits up to `grace` for the connections with
/// work in progress and for the background commits of all, then kills every
/// connection and gives them [`CANCEL_CLIENT_WAIT`] to quit.
fn drain_workers(
    mut workers: Vec<WorkerHandle>,
    active_sockets: &ActiveSockets,
    clients: DrainClients,
    grace: Duration,
    kill_sys_processes: &dyn Fn(),
) -> Result<(), SqlNodeError> {
    let logger = tidb_logutil::bg_logger();
    logger.info("start drain clients", &[]);
    let commits = active_sockets.commits();
    let committed = || commits.iter().all(|commits| commits.is_done());
    let deadline = Instant::now() + grace;
    loop {
        let waiting = match clients {
            DrainClients::Busy => active_sockets.busy(),
            DrainClients::All => active_sockets.len(),
        };
        match waiting {
            0 if committed() => {
                logger.info("all sessions quit in drain wait time", &[]);
                break;
            }
            _ if Instant::now() < deadline => tidb_goruntime::proc::sleep(ACCEPT_POLL_INTERVAL),
            _ => {
                logger.info("timeout waiting all sessions quit", &[]);
                break;
            }
        }
    }
    // Go `KillAllConnections`.
    logger.info(
        "kill all connections.",
        &[tidb_log::Field::new(
            "category",
            tidb_log::Value::Str("server".to_owned()),
        )],
    );
    if active_sockets.len() != 0 {
        active_sockets.shutdown_all();
    }
    kill_sys_processes();
    let deadline = Instant::now() + CANCEL_CLIENT_WAIT;
    while (workers.iter().any(|worker| !worker.join.is_finished()) || !committed()) && Instant::now() < deadline {
        tidb_goruntime::proc::sleep(ACCEPT_POLL_INTERVAL);
    }
    // A statement that sees no kill does not hold up the exit.
    let running = workers.len();
    workers.retain(|worker| worker.join.is_finished());
    if workers.len() != running || !committed() {
        logger.warn("some sessions do not quit in cancel wait time", &[]);
    }
    let failures = join_worker_failures(workers);
    if failures.is_empty() {
        Ok(())
    } else {
        Err(collapse_node_failures(failures))
    }
}

fn combine_node_results(
    first: Result<(), SqlNodeError>,
    second: Result<(), SqlNodeError>,
) -> Result<(), SqlNodeError> {
    match (first, second) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        (Err(first), Err(second)) => Err(collapse_node_failures(vec![first, second])),
    }
}

fn collapse_node_failures(mut failures: Vec<SqlNodeError>) -> SqlNodeError {
    if failures.len() == 1 {
        failures.pop().expect("one SQL node failure")
    } else {
        SqlNodeError::Multiple(failures)
    }
}

/// Startup or runtime failure from [`ConcurrentSqlNode`].
#[derive(Debug)]
pub enum SqlNodeError {
    /// The configured address could not be bound.
    Bind(std::io::Error),
    /// The active listener failed.
    Listener(std::io::Error),
    /// A fixed connection worker could not be created.
    WorkerSpawn(std::io::Error),
    /// Every fixed worker exited before the accepted socket was handed off.
    WorkerQueueClosed,
    /// A worker exited while the accept loop still expected it to serve.
    WorkerTerminated {
        /// Fixed worker index.
        index: usize,
        /// Whether unwind caused the terminal observation.
        panicked: bool,
    },
    /// Every worker was joined; these indexes panicked.
    WorkersPanicked {
        /// Worker indexes whose join handles carried panics.
        indexes: Vec<usize>,
    },
    /// Shared admission or active-socket state was poisoned.
    /// One accepted connection failed in a direct lifecycle proof.
    Connection(MysqlConnectionError),
    /// Server TLS material for the MySQL port could not be obtained.
    Tls(String),
    /// Independent node or drain failures retained after all cleanup attempts.
    Multiple(Vec<SqlNodeError>),
}

impl fmt::Display for SqlNodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bind(error) => write!(formatter, "failed to bind SQL listener: {error}"),
            Self::Listener(error) => write!(formatter, "SQL listener failed: {error}"),
            Self::WorkerSpawn(error) => write!(formatter, "failed to spawn SQL worker: {error}"),
            Self::WorkerQueueClosed => formatter.write_str("SQL worker queue closed"),
            Self::WorkerTerminated { index, panicked } => write!(
                formatter,
                "SQL worker {index} terminated while admission was active (panicked={panicked})"
            ),
            Self::WorkersPanicked { indexes } => {
                write!(formatter, "SQL workers panicked during join: {indexes:?}")
            }
            Self::Connection(error) => write!(formatter, "MySQL connection failed: {error}"),
            Self::Tls(detail) => write!(formatter, "MySQL port TLS is unusable: {detail}"),
            Self::Multiple(failures) => {
                formatter.write_str("multiple SQL node failures")?;
                for failure in failures {
                    write!(formatter, "; {failure}")?;
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for SqlNodeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Bind(error) | Self::Listener(error) | Self::WorkerSpawn(error) => Some(error),
            Self::Connection(error) => Some(error),
            Self::WorkerQueueClosed
            | Self::WorkerTerminated { .. }
            | Self::WorkersPanicked { .. }
            | Self::Tls(_)
            | Self::Multiple(_) => None,
        }
    }
}

/// Go `Server.newConn`'s socket options for one accepted connection.
///
/// No deadline is set: Go's `PacketIO` reads the handshake with none and
/// writes with none; the command loop reads under `@@wait_timeout`.
pub(crate) fn prepare_accepted_stream(stream: &ClientSocket) -> Result<(), SqlNodeError> {
    if let Some(tcp) = stream.tcp() {
        let config = tidb_config::config_tree::config::get_global_config();
        crate::net_listen::configure_accepted(tcp, config.performance.tcp_keep_alive, config.performance.tcp_no_delay);
    }
    stream
        .set_nonblocking(false)
        .map_err(SqlNodeError::Listener)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::driver::QuerySession;
    use crate::node_config::MemoryArbitratorConfig;
    use std::io::Read;
    use std::net::{IpAddr, Ipv4Addr};
    use tidb_terror::MysqlError;

    #[test]
    fn cluster_lifecycle_batch_disabled_global_kill_uses_simple_ids() {
        let mut config = test_config();
        config.global_config.enable_global_kill = false;
        let users =
            Arc::new(ConfiguredUserStore::parse("root\t%\tmysql_native_password\t\n").unwrap());
        let node = ConcurrentSqlNode::bind(&config, Arc::new(UnusedFactory), users).unwrap();
        assert_eq!(node.tracker.connection_ids.next_id(), 1);
        assert_eq!(node.tracker.connection_ids.next_id(), 2);
    }

    #[test]
    fn cluster_lifecycle_batch_64bit_configuration_reaches_allocator() {
        let mut config = test_config();
        config.global_config.enable_32bits_connection_id = false;
        let users =
            Arc::new(ConfiguredUserStore::parse("root\t%\tmysql_native_password\t\n").unwrap());
        let node = ConcurrentSqlNode::bind(&config, Arc::new(UnusedFactory), users).unwrap();
        let (id, truncated) =
            tidb_globalconn::parse_conn_id(node.tracker.connection_ids.next_id()).unwrap();
        assert!(id.is_64bits && !truncated);
        assert_eq!(id.server_id, 1);
    }

    #[test]
    fn cluster_lifecycle_batch_standalone_publishes_its_allocator_identity() {
        let mut info = tidb_session::domain::serverinfo_etcd::get_server_info(&test_config());
        let encoded = info.marshal().unwrap();
        let value: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(value["server_id"], 1);
    }

    #[test]
    fn cluster_lifecycle_batch_unclaimed_identity_closes_before_handshake() {
        struct LostFactory(Arc<tidb_domain::server_id::ServerIdAuthority>);
        impl QuerySessionFactory for LostFactory {
            type Session = UnusedSession;
            fn open_session(&self, _: SessionContext) -> Result<Self::Session, MysqlError> {
                panic!("unclaimed identity must not authenticate a session")
            }
            fn server_identity(&self) -> Option<Arc<tidb_domain::server_id::ServerIdAuthority>> {
                Some(self.0.clone())
            }
        }
        let client =
            tidb_pd_client::EtcdClient::connect(["127.0.0.1:1"], Duration::from_millis(100), tidb_kv::driver::tikv_store::process_io_runtime().unwrap())
                .unwrap();
        let identity = tidb_domain::server_id::ServerIdAuthority::new(
            Some(Arc::new(tidb_ddl::etcd_ops::EtcdClientOps::new(
                Arc::new(client),
            ))),
            true,
        );
        let users =
            Arc::new(ConfiguredUserStore::parse("root\t%\tmysql_native_password\t\n").unwrap());
        let node = ConcurrentSqlNode::bind(&test_config(), Arc::new(LostFactory(identity)), users)
            .unwrap();
        let address = node.local_addr().unwrap();
        let shutdown = node.shutdown_handle();
        let tracker = node.tracker();
        let serving = std::thread::spawn(move || node.run());
        let mut stream = TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let observed = stream.read(&mut [0u8; 1]);
        shutdown.shutdown();
        serving.join().unwrap().unwrap();
        assert!(
            matches!(observed, Ok(0)),
            "unexpected handshake/read: {observed:?}"
        );
        assert_eq!(tracker.accepted(), 0);
    }

    struct UnusedSession;

    impl QuerySession for UnusedSession {
        fn parse_statement(&mut self, sql: &str) -> Result<tidb_ast::Stmt, MysqlError> {
            // A fixture session takes any command text; one that is not SQL
        // stands as a plain statement.
        Ok(tidb_parser::parse(sql)
            .unwrap_or_else(|_| tidb_parser::parse("SELECT 1").expect("a statement")))
        }

        fn execute_stmt<'a>(
            &'a mut self,
            _sql: &str,
            _stmt: &tidb_ast::Stmt,
        ) -> Result<Option<QueryResult<'a>>, MysqlError> {
            panic!("the drain regression never completes authentication")
        }
    }

    struct UnusedFactory;

    impl QuerySessionFactory for UnusedFactory {
        type Session = UnusedSession;

        fn open_session(&self, _context: SessionContext) -> Result<Self::Session, MysqlError> {
            panic!("the drain regression never completes authentication")
        }
    }

    /// Go `Server.Stats` reads `Uptime` from the server info's
    /// `StartTimestamp`: the node's server info and the uptime clock are the
    /// same instant, fixed when the node builds its server info.
    #[test]
    fn uptime_counts_from_the_server_infos_start_timestamp() {
        let uptime_start = tidb_session::domain::real_tikv_node::server_start_unix_timestamp();
        // A server info built a second later still carries the process start.
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(1100));
        let info = tidb_session::domain::serverinfo_etcd::get_server_info(&test_config());
        assert_eq!(info.static_info.start_timestamp, uptime_start);
    }

    fn test_config() -> NodeConfig {
        NodeConfig {
            report_status: false,
            advertise_address: String::new(),
            status_host: "0.0.0.0".to_owned(),
            status_port: 0,
            socket: String::new(),
            isolation_read_engines: Vec::new(),
            store_kind: crate::node_config::StoreKind::TiKv,
            host: "127.0.0.1".to_owned(),
            port: 0,
            affinity_cpus: Vec::new(),
            pd_endpoints: vec!["127.0.0.1:2379".to_owned()],
            max_allowed_packet: tidb_protocol::DEFAULT_MAX_ALLOWED_PACKET,
            ssl_cert: None,
            ssl_key: None,
            ssl_ca: None,
            min_tls_version: String::new(),
            // The unit tests here exercise worker lifecycle, not the wire, so
            // they take the plaintext port rather than pay for key generation.
            auto_tls: false,
            disconnect_on_expired_password: true,
            sem_enabled: false,
            sem_config: String::new(),
            skip_grant_table: false,
            max_connections: 2,
            deadlock_history_capacity: 10,
            deadlock_history_collect_retryable: false,
            schema_lease: Duration::from_millis(45_000),
            run_ddl: true,
            stats_lease: crate::node_config::StatsLease::Positive(Duration::from_secs(3)),
            plan_replayer_gc_lease: Duration::from_secs(600),
            bind_info_lease: Duration::from_secs(3),
            commit_timeout: Duration::from_secs(41),
            cluster_security: tidb_pd_client::ClusterSecurity::plaintext(),
            spill_storage: tidb_spill_storage::SpillStorageSpec {
                path: std::env::temp_dir().join("tidb-sql-node-unit-spill"),
                quota_bytes: -1,
                encryption: tidb_spill_storage::SpillEncryptionMethod::Plaintext,
            },
            memory_arbitrator: MemoryArbitratorConfig {
                server_memory_limit: "80%".to_owned(),
                mode: "disable".to_owned(),
                soft_limit: "0".to_owned(),
            },
            global_config: tidb_config::config_tree::Config::default(),
        }
    }

    /// The first packet's payload.
    fn read_payload(client: &mut impl std::io::Read) -> Vec<u8> {
        let mut header = [0; 4];
        client.read_exact(&mut header).unwrap();
        let mut payload = vec![0; usize::from(header[0]) | usize::from(header[1]) << 8];
        client.read_exact(&mut payload).unwrap();
        payload
    }

    /// Go `NewServer` with an empty `host`: the Unix socket is the only
    /// listener; with neither the server does not start.
    #[cfg(unix)]
    #[test]
    fn a_node_serves_its_socket_without_a_host() {
        let users = || Arc::new(ConfiguredUserStore::parse(
            "root\t127.0.0.1\tmysql_native_password\t*0000000000000000000000000000000000000000\n",
        )
        .unwrap());
        let mut config = test_config();
        config.host = String::new();
        let error = ConcurrentSqlNode::bind(&config, Arc::new(UnusedFactory), users()).err().unwrap();
        assert!(
            error.to_string().contains("Server not configured to listen on either -socket or -host and -port"),
            "{error}"
        );
        let path = std::path::PathBuf::from(format!("/tmp/tidb-a16-{}.sock", std::process::id()));
        config.socket = path.to_string_lossy().into_owned();
        let node = ConcurrentSqlNode::bind(&config, Arc::new(UnusedFactory), users()).unwrap();
        let shutdown = node.shutdown_handle();
        let server = std::thread::spawn(move || node.run());
        let mut client = std::os::unix::net::UnixStream::connect(&path).unwrap();
        assert_eq!(read_payload(&mut client)[0], 10, "the greeting");
        drop(client);
        shutdown.shutdown();
        server.join().unwrap().unwrap();
    }

    /// Go `proxyprotocol.NewLazyListener`: a PROXY header names the client the
    /// login is checked for.
    #[test]
    fn a_proxy_header_names_the_client() {
        let users = ConfiguredUserStore::parse(
            "root\t127.0.0.1\tmysql_native_password\t*0000000000000000000000000000000000000000\n",
        )
        .unwrap();
        let mut config = test_config();
        config.global_config.proxy_protocol.networks = "nothost".to_owned();
        assert!(ConcurrentSqlNode::bind(&config, Arc::new(UnusedFactory), Arc::new(users.clone())).is_err());
        config.global_config.proxy_protocol.networks = "*".to_owned();
        let node = ConcurrentSqlNode::bind(&config, Arc::new(UnusedFactory), Arc::new(users)).unwrap();
        let address = node.local_addr().unwrap();
        let shutdown = node.shutdown_handle();
        let server = std::thread::spawn(move || node.run());
        let mut client = TcpStream::connect(address).unwrap();
        read_payload(&mut client);
        // CLIENT_PROTOCOL_41, CLIENT_SECURE_CONNECTION and CLIENT_PLUGIN_AUTH.
        let mut response = 0x0008_8200_u32.to_le_bytes().to_vec();
        response.extend_from_slice(&[0, 0, 0, 1, 46]);
        response.extend_from_slice(&[0; 23]);
        response.extend_from_slice(b"nobody\0\0mysql_native_password\0");
        let mut bytes = b"PROXY TCP4 192.168.1.100 192.168.1.50 5678 3306\r\n".to_vec();
        bytes.extend_from_slice(&[u8::try_from(response.len()).unwrap(), 0, 0, 1]);
        bytes.extend_from_slice(&response);
        std::io::Write::write_all(&mut client, &bytes).unwrap();
        let answer = String::from_utf8_lossy(&read_payload(&mut client)).into_owned();
        assert!(answer.contains("Access denied for user 'nobody'@'192.168.1.100'"), "{answer}");
        drop(client);
        shutdown.shutdown();
        server.join().unwrap().unwrap();
    }

    /// Go `newConn` only logs a socket option it could not set: the
    /// connection is still served and the listener keeps accepting.
    #[test]
    fn accepted_socket_setup_error_is_logged_and_the_connection_still_served() {
        let users = ConfiguredUserStore::parse(
            "root\t127.0.0.1\tmysql_native_password\t*0000000000000000000000000000000000000000\n",
        )
        .unwrap();
        let node =
            ConcurrentSqlNode::bind(&test_config(), Arc::new(UnusedFactory), Arc::new(users))
                .unwrap()
                .with_shutdown_grace(Duration::from_millis(20));
        assert_eq!(node.shutdown_grace_ms(), 20);
        let address = node.local_addr().unwrap();
        let tracker = node.tracker();
        let server = std::thread::spawn(move || {
            let mut prepared = 0;
            node.run_accept_loop_with(Some(2), move |stream| {
                let timeout = Duration::from_secs(5);
                prepared += 1;
                if prepared == 2 {
                    return Err(SqlNodeError::Listener(std::io::Error::other(
                        "injected accepted-socket setup failure",
                    )));
                }
                stream
                    .set_nonblocking(false)
                    .map_err(SqlNodeError::Listener)?;
                stream
                    .set_read_timeout(Some(timeout))
                    .map_err(SqlNodeError::Listener)?;
                stream
                    .set_write_timeout(Some(timeout))
                    .map_err(SqlNodeError::Listener)
            })
        });

        let stalled_client = TcpStream::connect(address).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while tracker.active() != 1 {
            assert!(Instant::now() < deadline, "first worker did not start");
            tidb_goruntime::proc::sleep(Duration::from_millis(1));
        }
        let failed_setup_client = TcpStream::connect(address).unwrap();
        server.join().unwrap().unwrap();

        assert_eq!(tracker.accepted(), 2, "the failed setup is still served");
        assert_eq!(tracker.completed(), 2);
        assert_eq!(
            tracker.active(),
            0,
            "all workers must be joined before return"
        );
        drop(failed_setup_client);
        drop(stalled_client);
    }

    #[test]
    fn worker_join_collects_every_panic_index() {
        let workers = vec![
            WorkerHandle {
                index: 0,
                join: tidb_goruntime::go::spawn_os_thread(|| panic!("first worker panic")).into(),
            },
            WorkerHandle {
                index: 1,
                join: tidb_goruntime::go::spawn_os_thread(|| {}).into(),
            },
            WorkerHandle {
                index: 2,
                join: tidb_goruntime::go::spawn_os_thread(|| panic!("last worker panic")).into(),
            },
        ];

        let failures = join_worker_failures(workers);
        let [SqlNodeError::WorkersPanicked { indexes }] = failures.as_slice() else {
            panic!("one aggregate worker panic failure");
        };
        assert_eq!(indexes, &[0, 2]);
    }

    #[test]
    fn worker_panic_surfaces_through_terminal_poll_and_stops_admission() {
        let (_available_tx, _available_rx) = mpsc::bounded::<usize>(1);
        let (terminal_tx, terminal_rx) = mpsc::unbounded();
        let worker = std::thread::spawn(move || {
            let _terminal = WorkerTerminalGuard::new(3, terminal_tx.into());
            panic!("injected pre-availability worker panic");
        });
        // The panicked guard's terminal surfaces through the same poll the
        // accept loop runs every iteration; poll with a deadline because the
        // guard only sends while the panic unwinds.
        let deadline = Instant::now() + Duration::from_secs(2);
        let surfaced = loop {
            match poll_terminal(&terminal_rx) {
                Err(error @ SqlNodeError::WorkerTerminated { .. }) => break error,
                _ if Instant::now() < deadline => tidb_goruntime::proc::sleep(Duration::from_millis(5)),
                _ => panic!("the panicked worker never surfaced through the terminal poll"),
            }
        };
        assert!(matches!(
            surfaced,
            SqlNodeError::WorkerTerminated {
                index: 3,
                panicked: true,
            }
        ));
        // A connection goroutine whose client simply disconnected reports
        // `Returned`; that is normal goroutine completion and must not stop
        // admission.
        let (returned_tx, returned_rx) = mpsc::unbounded();
        returned_tx
            .send(WorkerTerminal {
                index: 4,
                kind: WorkerTerminalKind::Returned,
            })
            .unwrap();
        drop(returned_tx);
        assert!(poll_terminal(&returned_rx).is_ok());
        // An empty channel keeps the accept loop admitting.
        assert!(poll_terminal(&terminal_rx).is_ok());
        assert!(worker.join().is_err());
    }

    #[test]
    fn worker_panic_after_admission_releases_socket_and_stops_admission() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let _client = TcpStream::connect(address).unwrap();
        let (server, peer_addr) = listener.accept().unwrap();
        let sockets = Arc::new(ActiveSockets::default());
        let cancellation = ConnectionCancellation::default();
        let connection_key = 11;
        let registration = sockets.register(
            connection_key,
            server.try_clone().unwrap().into(),
            cancellation.clone(),
            ShutdownHandle::default(),
        );
        let (terminal_tx, terminal_rx) = mpsc::unbounded();
        let worker = tidb_goruntime::proc::spawn(1 << 20, move || {
            let _terminal = WorkerTerminalGuard::new(2, terminal_tx.into());
            let _work = ConnectionWork {
                stream: server.into(),
                peer_addr: peer_addr.into(),
                cancellation,
                registration,
            };
            panic!("injected post-admission worker panic");
        })
        .unwrap();

        let terminal = terminal_rx.recv_timeout(Duration::from_secs(1)).unwrap();

        assert_eq!(
            terminal,
            WorkerTerminal {
                index: 2,
                kind: WorkerTerminalKind::Panicked,
            }
        );
        assert_eq!(sockets.len(), 0);
        assert!(worker.join().is_err());
    }

    /// Go `Server.DrainClients` waits for `Session.GetCommitWaitGroup()` of an
    /// idle connection too: "it may run background commit goroutines at any
    /// time".
    #[test]
    fn a_drain_waits_for_background_commits() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        let sockets = Arc::new(ActiveSockets::default());
        let registration =
            sockets.register(3, server.into(), ConnectionCancellation::default(), ShutdownHandle::default());
        let commits = Arc::new(WaitGroup::new());
        registration.begin_reading(false, Some(&commits));
        assert_eq!(sockets.busy(), 0);

        commits.add(1);
        let (drained, drains) = mpsc::unbounded();
        let draining = Arc::clone(&sockets);
        let drain = std::thread::spawn(move || {
            drain_workers(Vec::new(), &draining, DrainClients::Busy, Duration::from_secs(60), &|| {}).unwrap();
            drained.send(()).unwrap();
        });
        assert!(drains.recv_timeout(Duration::from_millis(100)).is_err(), "a commit still runs");
        commits.done();
        drains.recv_timeout(Duration::from_secs(5)).expect("the drain ends with the commit");
        drain.join().unwrap();
    }

    #[test]
    fn simultaneous_accept_and_drain_failures_are_both_retained() {
        let error = combine_node_results(
            Err(SqlNodeError::Listener(std::io::Error::other(
                "injected accept failure",
            ))),
            Err(SqlNodeError::WorkersPanicked {
                indexes: vec![1, 4],
            }),
        )
        .unwrap_err();

        let SqlNodeError::Multiple(failures) = error else {
            panic!("independent accept and drain failures must be aggregated");
        };
        assert!(matches!(failures[0], SqlNodeError::Listener(_)));
        assert!(matches!(
            &failures[1],
            SqlNodeError::WorkersPanicked { indexes } if indexes == &[1, 4]
        ));
    }

    /// Go `TestSeverHealth`: a server is healthy while it runs.
    #[test]
    fn test_sever_health() {
        if crate::isolate_process_globals() {
            return;
        }
        use crate::standby_node::SERVER_HEALTH;
        let users = ConfiguredUserStore::parse(
            "root\t127.0.0.1\tmysql_native_password\t*0000000000000000000000000000000000000000\n",
        )
        .unwrap();
        let node =
            ConcurrentSqlNode::bind(&test_config(), Arc::new(UnusedFactory), Arc::new(users))
                .unwrap();
        assert!(!SERVER_HEALTH.load(Ordering::Acquire), "server should not be healthy");
        let shutdown = node.shutdown_handle();
        let server = std::thread::spawn(move || node.run());
        let deadline = Instant::now() + Duration::from_secs(5);
        while !SERVER_HEALTH.load(Ordering::Acquire) {
            assert!(Instant::now() < deadline, "server should be healthy");
            tidb_goruntime::proc::sleep(Duration::from_millis(5));
        }
        shutdown.shutdown();
        server.join().unwrap().unwrap();
        assert!(!SERVER_HEALTH.load(Ordering::Acquire));
    }

    /// Go `TestStartShutdownMarksUnhealthyBeforeStarterCallback`.
    #[test]
    fn test_start_shutdown_marks_unhealthy_before_starter_callback() {
        if crate::isolate_process_globals() {
            return;
        }
        use crate::standby_node::{set_server_standby_controller, StandbyController, SERVER_HEALTH};
        if tidb_config_kerneltype::is_classic() {
            // only for nextgen kernel
            return;
        }
        struct MockStandbyController {
            shutdown: ShutdownHandle,
            /// `(serverHealth, serverInShutdownMode)` when the callback ran.
            called: Mutex<Option<(bool, bool)>>,
        }
        impl StandbyController for MockStandbyController {
            fn on_conn_active(&self) {}
            fn on_server_created(&self, _: Arc<dyn tidb_standby::IdleServer>) {}
            fn on_server_shutdown(&self, _: &Arc<dyn tidb_standby::StandbyShutdownServer>) {
                *self.called.lock().unwrap() = Some((
                    SERVER_HEALTH.load(Ordering::Acquire),
                    self.shutdown.is_shutdown_requested(),
                ));
            }
        }

        let original_mode = tidb_config_deploymode::get();
        tidb_config_deploymode::set(tidb_config_deploymode::Mode::Starter).unwrap();
        let users = ConfiguredUserStore::parse(
            "root\t127.0.0.1\tmysql_native_password\t*0000000000000000000000000000000000000000\n",
        )
        .unwrap();
        let node =
            ConcurrentSqlNode::bind(&test_config(), Arc::new(UnusedFactory), Arc::new(users))
                .unwrap();
        SERVER_HEALTH.store(true, Ordering::Release);
        let shutdown = node.shutdown_handle();
        let controller = Arc::new(MockStandbyController {
            shutdown: shutdown.clone(),
            called: Mutex::new(None),
        });
        set_server_standby_controller(Some(Arc::clone(&controller) as Arc<dyn StandbyController>));

        shutdown.shutdown();
        node.serve_connections(0).unwrap();

        assert_eq!(
            *controller.called.lock().unwrap(),
            Some((false, true)),
            "starter shutdown callback was not called"
        );
        set_server_standby_controller(None);
        tidb_config_deploymode::set(original_mode).unwrap();
    }

    #[test]
    fn repeated_shutdown_signals_are_idempotent_and_stop_admission() {
        let users = ConfiguredUserStore::parse(
            "root\t127.0.0.1\tmysql_native_password\t*0000000000000000000000000000000000000000\n",
        )
        .unwrap();
        let node =
            ConcurrentSqlNode::bind(&test_config(), Arc::new(UnusedFactory), Arc::new(users))
                .unwrap();
        let shutdown = node.shutdown_handle();
        shutdown.shutdown();
        shutdown.shutdown();
        shutdown.shutdown();
        assert!(shutdown.is_shutdown_requested());

        // Admission stops before any accept: the bounded loop drains and
        // returns without ever handing a socket to a worker.
        let tracker = node.tracker();
        let server = std::thread::spawn(move || node.serve_connections(1).unwrap());
        let deadline = Instant::now() + Duration::from_secs(2);
        while !server.is_finished() {
            assert!(Instant::now() < deadline, "shutdown did not stop admission");
            tidb_goruntime::proc::sleep(Duration::from_millis(5));
        }
        server.join().unwrap();
        assert_eq!(tracker.accepted(), 0);
    }

    #[test]
    fn queued_connection_receiver_death_releases_active_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let _client = TcpStream::connect(address).unwrap();
        let (server, peer_addr) = listener.accept().unwrap();
        let sockets = Arc::new(ActiveSockets::default());
        let cancellation = ConnectionCancellation::default();
        let connection_key = 17;
        let registration = sockets.register(
            connection_key,
            server.try_clone().unwrap().into(),
            cancellation.clone(),
            ShutdownHandle::default(),
        );
        let (sender, receiver) = mpsc::unbounded();
        sender
            .send(ConnectionWork {
                stream: server.into(),
                peer_addr: peer_addr.into(),
                cancellation,
                registration,
            })
            .unwrap();

        drop(receiver);

        assert_eq!(sockets.len(), 0);
    }

    #[test]
    fn an_accepted_mysql_socket_leaves_preparation_with_nodelay_set() {
        let listener = TcpListener::bind((IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();

        prepare_accepted_stream(&ClientSocket::from(server.try_clone().unwrap())).unwrap();

        // Go's `setDefaultListenerSockopts` puts TCP_NODELAY on every accepted
        // connection; the Rust accept loop must match it or a Nagle-enabled
        // hop between server and client stalls small responses behind the
        // client's delayed ACK.
        assert_eq!(server.nodelay().unwrap(), true);
        // Go's `PacketIO` sets no deadline on an accepted connection: the
        // handshake and every write run without one.
        assert_eq!(server.read_timeout().unwrap(), None);
        assert_eq!(server.write_timeout().unwrap(), None);
        drop(client);
    }
}

/// Go `NewServer`: "Automatically reload JWKS for tidb_auth_token" every
/// `security.auth-token-refresh-interval` (Go's default when it does not
/// parse); dropping it is Go's `authTokenCancelFunc`.
struct AuthTokenJwksReload {
    stop: Arc<std::sync::atomic::AtomicBool>,
}

impl AuthTokenJwksReload {
    fn start(security: &tidb_config::config_tree::big_sections::Security) -> Option<Self> {
        if security.auth_token_jwks.is_empty() {
            return None;
        }
        let interval = match tidb_config_configtypes::parse_duration(&security.auth_token_refresh_interval) {
            Ok(nanos) => std::time::Duration::from_nanos(nanos.max(0) as u64),
            Err(_) => {
                tidb_logutil::bg_logger().error(
                    "Fail to parse security.auth-token-refresh-interval. Use default value",
                    &[tidb_log::Field::new(
                        "security.auth-token-refresh-interval",
                        tidb_log::Value::Str(security.auth_token_refresh_interval.clone()),
                    )],
                );
                // Go `config.DefAuthTokenRefreshInterval`.
                std::time::Duration::from_secs(3600)
            }
        };
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        if tidb_privilege::tidb_auth_token::GLOBAL_JWKS
            .load_jwks_4_auth_token(Some((interval, Arc::clone(&stop))), &security.auth_token_jwks)
            .is_err()
        {
            tidb_logutil::bg_logger().error(
                "Fail to load JWKS from the path",
                &[tidb_log::Field::new("jwks", tidb_log::Value::Str(security.auth_token_jwks.clone()))],
            );
        }
        Some(Self { stop })
    }
}

impl Drop for AuthTokenJwksReload {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
    }
}
