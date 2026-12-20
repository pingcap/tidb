// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! client-go's batch connection per store address (`batchConn`). A pool
//! groups requests from the same callers. With a local reactor its thread
//! drives the connection. With a shared transport the embedder schedules
//! the batch loops and socket I/O, and callers still batch by worker.
//! [`set_homes`] divides a store's connections between a fixed number of
//! pools. [`set_pool_per_thread`] gives each calling worker its own pool.

use std::any::Any;
use std::future::{poll_fn, Future};
use std::sync::{atomic::AtomicBool, atomic::Ordering, Arc, OnceLock};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use tokio::runtime::Handle;

use super::{ConnectionInfo, KvClient, KvRpcClient, TikvConnect};
use crate::proto::kvrpcpb;
use crate::store::Request;
use crate::{Error, Result};

/// An embedder's per-thread reactor: an embedder that multiplexes
/// synchronous callers (stackful coroutines) over threads, each with its own
/// current-thread runtime, returns that thread's handle for a caller on such
/// a thread.
static LOCAL_REACTOR: OnceLock<fn() -> Option<Handle>> = OnceLock::new();

/// Installs the process's per-thread reactor hook; the first installation
/// wins.
pub fn set_local_reactor(reactor: fn() -> Option<Handle>) {
    let _ = LOCAL_REACTOR.set(reactor);
}

/// Called on the thread a pool was just homed on: an embedder that places
/// long-running coroutines on its threads keeps this one for the pool's
/// send and receive loops.
static ON_HOMED: OnceLock<fn()> = OnceLock::new();

/// Installs the process's homing hook ([`ON_HOMED`]); the first
/// installation wins.
pub fn set_on_homed(on_homed: fn()) {
    let _ = ON_HOMED.set(on_homed);
}

/// How many pools ([`homes`]) share each store's connections.
static HOMES: OnceLock<usize> = OnceLock::new();

/// Sets how many threads home each store's pools (the embedder knows its
/// thread count); the first setting wins, the default is one.
pub fn set_homes(homes: usize) {
    let _ = HOMES.set(homes.max(1));
}

fn homes() -> usize {
    HOMES.get().copied().unwrap_or(1)
}

/// The connections each thread's own pool dials ([`set_pool_per_thread`]).
static POOL_PER_THREAD: OnceLock<usize> = OnceLock::new();

/// Gives every calling thread its own pool of `connections` connections per
/// store, homed on it (the embedder places the callers that should batch
/// together on one thread); the first setting wins and overrides
/// [`set_homes`].
pub fn set_pool_per_thread(connections: usize) {
    let _ = POOL_PER_THREAD.set(connections.max(1));
}

/// The embedder's switch for per-worker pools without a local reactor
/// ([`set_worker_pools_gate`]).
static WORKER_POOLS_GATE: OnceLock<fn() -> bool> = OnceLock::new();

/// Installs a check that runs before a caller without a local reactor
/// selects (looks up or dials) its worker's pool. When it answers false, the
/// request takes the store's own client: neither a worker's pool nor the
/// saturation signal's homed shared pool ([`SHARED_HOME`]), so a gated store
/// keeps one batch queue whether or not the embedder is saturated. The first
/// installation wins.
///
/// TEMPORARY, since the 2026-12-17 sync of the multi-keyspace fork: TiDB
/// turns per-worker pools off in a multi-keyspace process, the policy it had
/// before this client chose worker pools without a local reactor.
/// [`homed_client`] keys a pool on the store identity (`Arc::ptr_eq`) and
/// the worker, so two keyspaces with separate store identities would open
/// two pools on one worker, even to the same address. Multi-keyspace step 3
/// revisits this; its check is that the connection count stays flat as
/// compatible keyspaces open and close.
pub fn set_worker_pools_gate(allowed: fn() -> bool) {
    let _ = WORKER_POOLS_GATE.set(allowed);
}

fn worker_pools_allowed() -> bool {
    WORKER_POOLS_GATE.get().map_or(true, |allowed| allowed())
}

/// The embedder's load signal ([`set_saturation_signal`]).
static SATURATED: OnceLock<fn() -> bool> = OnceLock::new();

/// With [`set_pool_per_thread`]: while `saturated()` holds, every thread
/// sends through the store's one shared pool (all of the store's
/// connections behind one batch queue, client-go's `batchConn`), so
/// requests of different threads share a message; otherwise each thread
/// uses its own pool, where its reply wakes it directly. The first
/// installation wins.
pub fn set_saturation_signal(saturated: fn() -> bool) {
    let _ = SATURATED.set(saturated);
}

/// The home of a store's shared pool ([`set_saturation_signal`]).
const SHARED_HOME: usize = usize::MAX;

/// The pool the calling thread uses: its own with [`set_pool_per_thread`]
/// (the shared one while the embedder reports saturation), else threads
/// take the homes in turn, so the callers split evenly.
fn home_of_current_thread() -> usize {
    use std::sync::atomic::AtomicUsize;
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static HOME: usize = NEXT.fetch_add(1, Ordering::Relaxed);
    }
    HOME.with(|home| match POOL_PER_THREAD.get() {
        Some(_) if SATURATED.get().is_some_and(|saturated| saturated()) => SHARED_HOME,
        Some(_) => *home,
        None => *home % homes(),
    })
}

/// The connections the pool of `home` dials of `count` per store.
fn pool_connections(count: usize, home: usize) -> usize {
    if home == SHARED_HOME {
        return count.max(1);
    }
    POOL_PER_THREAD.get().copied().unwrap_or_else(|| (count / homes()).max(1))
}

/// The embedder's reactor for the current thread ([`set_local_reactor`]).
pub(crate) fn local_reactor() -> Option<Handle> {
    LOCAL_REACTOR.get().and_then(|reactor| reactor())
}

// Enter the owner only while polling. An enter guard across a suspension
// would also redirect unrelated tasks serviced by the same OS thread.
async fn on_runtime<F: Future>(handle: &Handle, future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    poll_fn(|cx| {
        let _entered = handle.enter();
        future.as_mut().poll(cx)
    })
    .await
}

/// The homed pools: per store address (the identity of the shared pool they
/// serve), one per home.
type Homed = Vec<(Arc<ConnectionInfo>, usize, Arc<KvRpcClient>)>;

fn homed() -> &'static arc_swap::ArcSwap<Homed> {
    static HOMED: OnceLock<arc_swap::ArcSwap<Homed>> = OnceLock::new();
    HOMED.get_or_init(|| arc_swap::ArcSwap::from_pointee(Vec::new()))
}

/// client-go `connArray` lookup: the live pool of `identity`'s address; a
/// pool its batch loop retired as idle (or closed) is recycled by the next
/// dial. Each thread remembers the pools it found (keyed by the store's
/// identity and the home), so a request does not load and scan the list of
/// every thread's pools for every store.
fn homed_client(identity: &Arc<ConnectionInfo>, home: usize) -> Option<Arc<KvRpcClient>> {
    type Found = std::collections::HashMap<(usize, usize), (Arc<ConnectionInfo>, Arc<KvRpcClient>)>;
    thread_local! {
        static FOUND: std::cell::RefCell<Found> = std::cell::RefCell::default();
    }
    let live = |client: &KvRpcClient| !client.is_idle() && !client.is_closed();
    // The identity is kept with its entry, so its address stays its own.
    let key = (Arc::as_ptr(identity) as usize, home);
    let remembered = FOUND.with(|found| {
        let mut found = found.borrow_mut();
        match found.get(&key) {
            Some((_, client)) if live(client) => Some(Arc::clone(client)),
            Some(_) => {
                found.remove(&key);
                None
            }
            None => None,
        }
    });
    if remembered.is_some() {
        return remembered;
    }
    let client = homed()
        .load()
        .iter()
        .find(|(owner, k, client)| Arc::ptr_eq(owner, identity) && *k == home && live(client))
        .map(|(_, _, client)| Arc::clone(client))?;
    FOUND.with(|found| {
        let mut found = found.borrow_mut();
        found.retain(|_, (owner, client)| !owner.is_closed() && live(client));
        found.insert(key, (Arc::clone(identity), Arc::clone(&client)));
    });
    Some(client)
}

/// Where [`resolve_connection_read`] sends a request.
pub(super) enum HomedDispatch<'a> {
    /// Not a request for a homed pool: the caller's own client.
    Bypass,
    /// The calling thread's live pool, and the request's timeout: the
    /// caller dispatches on it, with no future boxed for the request.
    Hit(Arc<KvRpcClient>, Duration),
    /// No live pool yet: dial one, then dispatch.
    Dial(BoxFuture<'a, Result<Box<dyn Any>>>),
}

// Keep the dial future off the ordinary dispatch future. Other callers and
// clients pay no extra heap allocation, nor does a request whose pool is up.
pub(super) fn resolve_connection_read<'a>(
    shared: &'a KvRpcClient,
    request: &'a dyn Request,
    patch: Option<&'a super::ResourceControlPatch>,
    timeout: Option<Duration>,
    forwarded_host: &'a str,
) -> HomedDispatch<'a> {
    let reactor = local_reactor();
    // The gate comes first: a gated caller neither looks up nor dials a
    // worker pool (see `set_worker_pools_gate`, temporary).
    if reactor.is_none()
        && !(POOL_PER_THREAD.get().is_some()
            && crate::go::transport::shared().is_some()
            && crate::go::spawner().is_some()
            && worker_pools_allowed())
    {
        return HomedDispatch::Bypass;
    }
    let any = request.as_any();
    if !any.is::<kvrpcpb::GetRequest>()
        && !any.is::<kvrpcpb::BatchGetRequest>()
        && !any.is::<kvrpcpb::ScanRequest>()
        && !any.is::<kvrpcpb::PessimisticLockRequest>()
        && !any.is::<kvrpcpb::PessimisticRollbackRequest>()
        && !any.is::<kvrpcpb::PrewriteRequest>()
        && !any.is::<kvrpcpb::CommitRequest>()
        && !any.is::<kvrpcpb::BatchRollbackRequest>()
        && !any.is::<crate::proto::coprocessor::Request>()
    {
        return HomedDispatch::Bypass;
    }
    let Some(connector) = shared.read_connector.as_deref() else {
        return HomedDispatch::Bypass;
    };
    let identity = shared.connection.load();
    let Some(identity) = identity.as_ref().filter(|identity| !identity.is_closed()) else {
        return HomedDispatch::Bypass;
    };
    let timeout = timeout.unwrap_or(shared.timeout);
    // `dispatch_uncollapsed()` runs outside `on_runtime(&reactor, ...)`: its
    // per-RPC `timeout_at` timer stays on the caller's runtime wheel.
    let home = home_of_current_thread();
    if let Some(client) = homed_client(identity, home) {
        return HomedDispatch::Hit(client, timeout);
    }
    let identity = Arc::clone(identity);
    HomedDispatch::Dial(Box::pin(async move {
        let started = Instant::now();
        let connecting = dial(shared, connector, &identity, home, timeout);
        let client = match reactor {
            Some(handle) => on_runtime(&handle, connecting).await?,
            None => connecting.await?,
        };
        client
            .dispatch_uncollapsed(
                request,
                patch,
                Some(timeout.saturating_sub(started.elapsed())),
                forwarded_host,
            )
            .await
    }))
}

/// A pool being dialed: the callers that find it wait for its dialer.
#[derive(Default)]
struct Dialing {
    done: AtomicBool,
    ready: tokio::sync::Notify,
}

/// The pools being dialed, by the store's identity and the home.
static DIALING: std::sync::Mutex<Vec<((usize, usize), Arc<Dialing>)>> = std::sync::Mutex::new(Vec::new());

/// The caller's turn to dial: ends the wait of the callers behind it when
/// the dial ends, however it ends.
struct DialTurn {
    dialing: Arc<Dialing>,
}

impl Drop for DialTurn {
    fn drop(&mut self) {
        DIALING
            .lock()
            .unwrap()
            .retain(|(_, dialing)| !Arc::ptr_eq(dialing, &self.dialing));
        self.dialing.done.store(true, Ordering::Release);
        self.dialing.ready.notify_waiters();
    }
}

/// How many pools were dialed (the tests count them).
#[cfg(test)]
static DIALS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Dials `identity`'s pool for `home` on the caller's reactor, with its
/// share of the store's connections, and publishes it. client-go's
/// `RPCClient.createConnPool` makes a store's pool under the client's lock,
/// so the requests that arrive together make one; here the dial waits for
/// its handshakes, so the callers that arrive while one dials wait for that
/// dial and take its pool (at a server's start every session's first
/// request arrived at once, and each dialed a pool of its own: 1,100
/// connections to three stores, of which 66 were kept).
async fn dial(
    shared: &KvRpcClient,
    connector: &TikvConnect,
    identity: &Arc<ConnectionInfo>,
    home: usize,
    timeout: Duration,
) -> Result<Arc<KvRpcClient>> {
    // The identity outlives the turn (the caller holds it), so its address
    // names it for as long as the entry is listed.
    let key = (Arc::as_ptr(identity) as usize, home);
    let started = Instant::now();
    let _turn = loop {
        if let Some(client) = homed_client(identity, home) {
            return Ok(client);
        }
        let ahead = {
            let mut dialing = DIALING.lock().unwrap();
            match dialing.iter().find(|(k, _)| *k == key) {
                Some((_, ahead)) => Some(Arc::clone(ahead)),
                None => {
                    let turn = Arc::new(Dialing::default());
                    dialing.push((key, Arc::clone(&turn)));
                    break DialTurn { dialing: turn };
                }
            }
        };
        let ahead = ahead.expect("a caller with no dial ahead takes the turn");
        // A dial that failed leaves no pool: the next caller in line dials.
        let waited = crate::go::transport::timeout(timeout.saturating_sub(started.elapsed()), async {
            loop {
                let ready = ahead.ready.notified();
                if ahead.done.load(Ordering::Acquire) {
                    return;
                }
                ready.await;
            }
        })
        .await;
        if waited.is_err() {
            return Err(shared.wrap_connection_error(Error::GrpcAPI(tonic::Status::deadline_exceeded(
                "homed batch connection dial timed out",
            ))));
        }
    };
    #[cfg(test)]
    DIALS.fetch_add(1, Ordering::Relaxed);
    let connections = pool_connections(connector.grpc_connection_count, home);
    let mut client = crate::go::transport::timeout(
        timeout,
        connector.connect_channels_with_count(&identity.address, connections),
    )
    .await
    .map_err(|_| {
        shared.wrap_connection_error(Error::GrpcAPI(tonic::Status::deadline_exceeded(
            "homed batch connection dial timed out",
        )))
    })?
    .map_err(|error| shared.wrap_connection_error(error))?;
    client.event_listener = Arc::clone(&shared.event_listener);
    client.store_metrics = Arc::clone(&shared.store_metrics);
    // A shared pool's invalidation applies to its homed pool too via
    // `parent_closed`. An idle homed batch loop closing itself only sets its
    // own `closed` and `idle` flags and never poisons `identity.closed`.
    client.connection.store(Some(Arc::new(ConnectionInfo {
        address: identity.address.clone(),
        version: identity.version,
        closed: Arc::new(AtomicBool::new(false)),
        parent_closed: Some(Arc::clone(&identity.closed)),
        idle: AtomicBool::new(false),
    })));
    let client = Arc::new(
        client.with_local_batch_worker(&connector.batch_config, None),
    );
    let mut winner = None;
    homed().rcu(|current| {
        winner = current
            .iter()
            .find(|(owner, k, existing)| {
                Arc::ptr_eq(owner, identity)
                    && *k == home
                    && !existing.is_idle()
                    && !existing.is_closed()
            })
            .map(|(_, _, existing)| Arc::clone(existing));
        if winner.is_some() {
            return Arc::clone(current);
        }
        let mut next: Homed = current
            .iter()
            .filter(|(owner, _, existing)| {
                !owner.is_closed() && !existing.is_idle() && !existing.is_closed()
            })
            .cloned()
            .collect();
        next.push((Arc::clone(identity), home, Arc::clone(&client)));
        Arc::new(next)
    });
    match winner {
        Some(winner) => Ok(winner),
        None => {
            if let Some(on_homed) = ON_HOMED.get() {
                on_homed();
            }
            Ok(client)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::thread;
    use tokio::runtime::Builder;

    thread_local! {
        static LOCAL: RefCell<Option<Handle>> = const { RefCell::new(None) };
    }

    /// A thread with its own reactor, as an embedder's worker has.
    pub(super) fn with_reactor<T>(f: impl FnOnce(&tokio::runtime::Runtime) -> T) -> T {
        set_local_reactor(|| LOCAL.with(|local| local.borrow().clone()));
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        LOCAL.with(|local| *local.borrow_mut() = Some(runtime.handle().clone()));
        let result = f(&runtime);
        LOCAL.with(|local| *local.borrow_mut() = None);
        result
    }

    /// With a pool per thread, a saturated embedder's threads all send
    /// through the store's shared pool, which dials all of the store's
    /// connections; otherwise each thread keeps its own pool of one.
    #[test]
    fn a_saturated_embedder_sends_through_the_shared_pool() {
        use std::sync::atomic::AtomicBool;
        static SATURATED_NOW: AtomicBool = AtomicBool::new(false);
        set_pool_per_thread(1);
        set_saturation_signal(|| SATURATED_NOW.load(Ordering::Relaxed));
        let homes = || {
            let here = home_of_current_thread();
            let there = thread::scope(|scope| scope.spawn(home_of_current_thread).join().unwrap());
            (here, there)
        };
        let (here, there) = homes();
        assert_ne!(here, there);
        assert!(here != SHARED_HOME && there != SHARED_HOME);
        assert_eq!(pool_connections(4, here), 1);
        SATURATED_NOW.store(true, Ordering::Relaxed);
        assert_eq!(homes(), (SHARED_HOME, SHARED_HOME));
        assert_eq!(pool_connections(4, SHARED_HOME), 4);
        SATURATED_NOW.store(false, Ordering::Relaxed);
        assert_eq!(homes().0, here);
    }

    /// The hook names the reactor of the calling thread only.
    #[test]
    fn the_local_reactor_hook_names_the_threads_reactor() {
        set_local_reactor(|| LOCAL.with(|local| local.borrow().clone()));
        assert!(local_reactor().is_none());
        with_reactor(|_| {
            assert!(local_reactor().is_some());
            thread::scope(|scope| {
                scope.spawn(|| assert!(local_reactor().is_none()));
            });
        });
    }

    /// `homes` pools, or a pool per thread when zero.
    fn two_callers(homes: usize) -> CallerRun {
        if homes == 0 {
            set_pool_per_thread(1);
        } else {
            set_homes(homes);
        }
        use crate::proto::{kvrpcpb, tikvpb};
        use crate::store::{ClientEventListener, KvConnect};
        use std::sync::Mutex;

        #[derive(Default)]
        struct ReceiverThreads(Mutex<Vec<thread::ThreadId>>);
        impl ClientEventListener for ReceiverThreads {
            fn on_health_feedback(&self, _: &kvrpcpb::HealthFeedback) {
                self.0.lock().unwrap().push(thread::current().id());
            }
        }

        let shared = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (mut server, _) = shared
            .block_on(crate::store::mockserver::start_mock_tikv_service())
            .unwrap();
        server.set_batch_commands_handler(Some(Arc::new(|request| {
            Ok(tikvpb::BatchCommandsResponse {
                request_ids: request.request_ids,
                responses: request
                    .requests
                    .iter()
                    .map(|req| {
                        use tikvpb::batch_commands_request::request::Cmd as In;
                        use tikvpb::batch_commands_response::response::Cmd as Out;
                        let response = match req.cmd.as_ref().unwrap() {
                            In::Get(_) => Out::Get(kvrpcpb::GetResponse {
                                value: b"point-row".to_vec(),
                                ..Default::default()
                            }),
                            In::Coprocessor(_) => {
                                Out::Coprocessor(crate::proto::coprocessor::Response {
                                    data: b"cop-rows".to_vec().into(),
                                    ..Default::default()
                                })
                            }
                            _ => panic!("unexpected request"),
                        };
                        tikvpb::batch_commands_response::Response {
                            cmd: Some(response),
                        }
                    })
                    .collect(),
                health_feedback: Some(kvrpcpb::HealthFeedback::default()),
                ..Default::default()
            })
        })));
        let addr = server.addr().unwrap().to_string();
        let connector = TikvConnect::new(Arc::default(), Duration::from_secs(4), 1024 * 1024);
        let client = shared
            .block_on(connector.connect(&addr))
            .unwrap()
            .with_connection_info(addr, 1);
        let threads = Arc::new(ReceiverThreads::default());
        client.set_event_listener(threads.clone());
        static HOMED_ON: Mutex<Vec<thread::ThreadId>> = Mutex::new(Vec::new());
        set_on_homed(|| HOMED_ON.lock().unwrap().push(thread::current().id()));
        let get = || async {
            let response = client
                .dispatch(&kvrpcpb::GetRequest::default())
                .await
                .unwrap()
                .downcast::<kvrpcpb::GetResponse>()
                .unwrap();
            assert_eq!(response.value, b"point-row");
        };
        let cop = || async {
            let response = client
                .dispatch(&crate::proto::coprocessor::Request::default())
                .await
                .unwrap()
                .downcast::<crate::proto::coprocessor::Response>()
                .unwrap();
            assert_eq!(&response.data[..], b"cop-rows");
        };
        // The callers' futures run entered into the store runtime, as an
        // embedder's do.
        let store = shared.handle();
        let home = thread::current().id();
        let (served, serve) = tokio::sync::oneshot::channel::<()>();
        let caller_id = std::cell::OnceCell::new();
        thread::scope(|scope| {
            with_reactor(|runtime| {
                runtime.block_on(async {
                    on_runtime(store, get()).await;
                    on_runtime(store, cop()).await;
                    let caller = scope.spawn(|| {
                        with_reactor(|runtime| {
                            runtime.block_on(async {
                                on_runtime(store, get()).await;
                                on_runtime(store, cop()).await;
                            });
                        });
                        let _ = served.send(());
                        thread::current().id()
                    });
                    // The first thread keeps driving its reactor while the
                    // other caller's requests ride its pool (one home).
                    serve.await.unwrap();
                    let caller = caller.join().unwrap();
                    assert_ne!(caller, home);
                    caller_id.set(caller).unwrap();
                });
            });
        });
        let run = CallerRun {
            pools: homed().load().len(),
            receivers: threads.0.lock().unwrap().clone(),
            homed_on: HOMED_ON.lock().unwrap().clone(),
            first: home,
            second: caller_id.into_inner().unwrap(),
        };
        client.close();
        shared.block_on(server.stop()).unwrap();
        run
    }

    struct CallerRun {
        pools: usize,
        receivers: Vec<thread::ThreadId>,
        homed_on: Vec<thread::ThreadId>,
        first: thread::ThreadId,
        second: thread::ThreadId,
    }

    /// One home: a pool serves a store's reads from every thread. The first
    /// caller dials it on its own reactor, whose thread then receives every
    /// batch response, the other caller's included; no second pool is
    /// dialed (client-go's one `batchConn` per address).
    #[test]
    fn callers_on_every_thread_share_the_pool_homed_on_the_dialing_thread() {
        let run = two_callers(1);
        assert_eq!(run.pools, 1);
        assert_eq!(run.receivers, [run.first; 4]);
        // The embedder hears of the one homing, on the home thread.
        assert_eq!(run.homed_on, [run.first]);
    }

    /// Two homes: the callers' threads take a pool each and are told they
    /// home one; each pool has its own queue, so a caller's requests go out
    /// on its own pool and their responses arrive on its own thread.
    #[test]
    fn with_two_homes_each_callers_thread_homes_a_pool() {
        let run = two_callers(2);
        assert_eq!(run.pools, 2);
        assert_eq!(run.homed_on, [run.first, run.second]);
        assert_eq!(run.receivers, [run.first, run.first, run.second, run.second]);
    }

    /// A pool per thread: each caller's thread homes its own pool, and its
    /// responses arrive there.
    #[test]
    fn with_a_pool_per_thread_each_caller_is_served_on_its_own_thread() {
        let run = two_callers(0);
        assert_eq!(run.pools, 2);
        assert_eq!(run.homed_on, [run.first, run.second]);
        assert_eq!(run.receivers, [run.first, run.first, run.second, run.second]);
    }

    /// The first requests for a store that arrive together dial one pool
    /// (client-go's `createConnPool` under the client's lock): the others
    /// wait for that dial and are served by its pool.
    #[test]
    fn callers_that_arrive_together_dial_one_pool() {
        use crate::proto::{kvrpcpb, tikvpb};
        use crate::store::KvConnect;
        set_homes(1);
        let shared = Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let (mut server, _) = shared
            .block_on(crate::store::mockserver::start_mock_tikv_service())
            .unwrap();
        server.set_batch_commands_handler(Some(Arc::new(|request| {
            Ok(tikvpb::BatchCommandsResponse {
                request_ids: request.request_ids,
                responses: request
                    .requests
                    .iter()
                    .map(|_| tikvpb::batch_commands_response::Response {
                        cmd: Some(tikvpb::batch_commands_response::response::Cmd::Get(
                            kvrpcpb::GetResponse { value: b"point-row".to_vec(), ..Default::default() },
                        )),
                    })
                    .collect(),
                ..Default::default()
            })
        })));
        let addr = server.addr().unwrap().to_string();
        let connector = TikvConnect::new(Arc::default(), Duration::from_secs(4), 1024 * 1024);
        let client = shared
            .block_on(connector.connect(&addr))
            .unwrap()
            .with_connection_info(addr, 1);
        let store = shared.handle();
        with_reactor(|runtime| {
            runtime.block_on(async {
                let gets = (0..8).map(|_| {
                    on_runtime(store, async {
                        let response = client
                            .dispatch(&kvrpcpb::GetRequest::default())
                            .await
                            .unwrap()
                            .downcast::<kvrpcpb::GetResponse>()
                            .unwrap();
                        assert_eq!(response.value, b"point-row");
                    })
                });
                futures::future::join_all(gets).await;
            });
        });
        assert_eq!(DIALS.load(Ordering::Relaxed), 1, "eight first requests, one dial");
        // The batch loop encodes each frame once, at submit: the stream
        // writes those bytes, it does not decode them back for tonic.
        assert_eq!(
            crate::store::batch::DECODED_FRAMES.load(Ordering::Relaxed),
            0,
            "a pooled connection's frames are written as encoded"
        );
        assert_eq!(homed().load().len(), 1);
        client.close();
        shared.block_on(server.stop()).unwrap();
    }

    /// Retiring an idle homed pool closes only that homed pool and must never
    /// poison its shared parent pool's `closed` flag; closing the parent pool
    /// still invalidates every homed pool derived from it.
    #[test]
    fn idle_homed_pool_close_does_not_poison_shared_parent_pool() {
        let shared = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (mut server, _) = shared
            .block_on(crate::store::mockserver::start_mock_tikv_service())
            .unwrap();
        let addr = server.addr().unwrap().to_string();
        let connector = TikvConnect::new(Arc::default(), Duration::from_secs(5), 1024 * 1024);
        let parent = shared
            .block_on(crate::store::KvConnect::connect(&connector, &addr))
            .unwrap()
            .with_connection_info(addr.clone(), 1);
        let identity = parent.connection.load_full().unwrap();

        with_reactor(|runtime| {
            runtime.block_on(async {
                let homed_a = dial(&parent, &connector, &identity, 101, Duration::from_secs(5))
                    .await
                    .unwrap();
                let homed_b = dial(&parent, &connector, &identity, 102, Duration::from_secs(5))
                    .await
                    .unwrap();

                // Simulate homed_a's batch loop hitting BATCH_IDLE_TIMEOUT.
                homed_a.mark_idle();
                KvClient::close(&*homed_a);

                assert!(homed_a.is_idle());
                assert!(homed_a.is_closed());
                assert!(
                    !parent.is_closed(),
                    "closing an idle homed pool must not close its shared parent pool"
                );
                assert!(
                    !parent.is_idle(),
                    "idling a homed pool must not mark its shared parent pool idle"
                );
                assert!(
                    !homed_b.is_closed(),
                    "closing one homed pool must not close sibling homed pools"
                );
                assert!(homed_client(&identity, 101).is_none());
                assert!(homed_client(&identity, 102).is_some());

                // Closing the shared parent pool must propagate to surviving homed pools.
                KvClient::close(&parent);
                assert!(parent.is_closed());
                assert!(homed_b.is_closed());
                assert!(homed_client(&identity, 102).is_none());
            });
        });

        shared.block_on(server.stop()).unwrap();
    }
}

#[cfg(test)]
mod store_switch;
