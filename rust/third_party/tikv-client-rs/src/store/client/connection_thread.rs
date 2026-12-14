// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! client-go's one batch connection per store address (`batchConn`) for an
//! embedder that runs its callers on threads with a reactor each: the pool
//! is homed on the thread of the caller that dialed it. That thread's
//! reactor drives its connections and receive loops, and its batch send
//! loop is a goroutine there ([`crate::go::go_local`]), so callers on every
//! thread share one queue and their requests batch together, while a
//! request crosses threads only as goroutine wakes.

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

/// The homed pools, one per store address (the identity of the shared
/// pool they serve).
type Homed = Vec<(Arc<ConnectionInfo>, Arc<KvRpcClient>)>;

fn homed() -> &'static arc_swap::ArcSwap<Homed> {
    static HOMED: OnceLock<arc_swap::ArcSwap<Homed>> = OnceLock::new();
    HOMED.get_or_init(|| arc_swap::ArcSwap::from_pointee(Vec::new()))
}

/// client-go `connArray` lookup: the live pool of `identity`'s address; a
/// pool its batch loop retired as idle is recycled by the next dial.
fn homed_client(identity: &Arc<ConnectionInfo>) -> Option<Arc<KvRpcClient>> {
    homed()
        .load()
        .iter()
        .find(|(owner, client)| Arc::ptr_eq(owner, identity) && !client.is_idle())
        .map(|(_, client)| Arc::clone(client))
}

// Keep the dial and batch futures off the ordinary dispatch future. Other
// callers and clients pay no extra heap allocation.
pub(super) fn dispatch_connection_read<'a>(
    shared: &'a KvRpcClient,
    request: &'a dyn Request,
    timeout: Option<Duration>,
    forwarded_host: &'a str,
) -> Option<BoxFuture<'a, Result<Box<dyn Any>>>> {
    let reactor = local_reactor()?;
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
        return None;
    }
    let connector = shared.read_connector.as_deref()?;
    let identity = shared.connection.load_full()?;
    let timeout = timeout.unwrap_or(shared.timeout);
    // `dispatch_uncollapsed()` runs outside `on_runtime(&reactor, ...)`: its
    // per-RPC `timeout_at` timer stays on the caller's runtime wheel.
    if let Some(client) = homed_client(&identity) {
        return Some(Box::pin(async move {
            client
                .dispatch_uncollapsed(request, Some(timeout), forwarded_host)
                .await
        }));
    }
    Some(Box::pin(async move {
        let started = Instant::now();
        let client = on_runtime(&reactor, dial(shared, connector, &identity, timeout)).await?;
        client
            .dispatch_uncollapsed(
                request,
                Some(timeout.saturating_sub(started.elapsed())),
                forwarded_host,
            )
            .await
    }))
}

/// Dials `identity`'s pool on the caller's reactor and publishes it; a
/// caller that lost a concurrent dial takes the winner's pool and drops its
/// own.
async fn dial(
    shared: &KvRpcClient,
    connector: &TikvConnect,
    identity: &Arc<ConnectionInfo>,
    timeout: Duration,
) -> Result<Arc<KvRpcClient>> {
    let mut client = tokio::time::timeout(
        timeout,
        connector.connect_channels_with_count(&identity.address, connector.grpc_connection_count),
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
    // A shared pool's invalidation applies to its homed pool too. An idle
    // homed batch loop must only retire the homed pool itself.
    client.connection.store(Some(Arc::new(ConnectionInfo {
        address: identity.address.clone(),
        version: identity.version,
        closed: Arc::clone(&identity.closed),
        idle: AtomicBool::new(false),
    })));
    let client = Arc::new(client.with_local_batch_worker(&connector.batch_config));
    let mut winner = None;
    homed().rcu(|current| {
        winner = current
            .iter()
            .find(|(owner, existing)| Arc::ptr_eq(owner, identity) && !existing.is_idle())
            .map(|(_, existing)| Arc::clone(existing));
        if winner.is_some() {
            return Arc::clone(current);
        }
        let mut next: Homed = current
            .iter()
            .filter(|(owner, existing)| {
                !owner.closed.load(Ordering::Acquire) && !existing.is_idle()
            })
            .cloned()
            .collect();
        next.push((Arc::clone(identity), Arc::clone(&client)));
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
    fn with_reactor<T>(f: impl FnOnce(&tokio::runtime::Runtime) -> T) -> T {
        set_local_reactor(|| LOCAL.with(|local| local.borrow().clone()));
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        LOCAL.with(|local| *local.borrow_mut() = Some(runtime.handle().clone()));
        let result = f(&runtime);
        LOCAL.with(|local| *local.borrow_mut() = None);
        result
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

    /// One pool serves a store's reads from every thread: the first caller
    /// dials it on its own reactor, whose thread then receives every batch
    /// response, a caller's on another thread included; no second pool is
    /// dialed (client-go's one `batchConn` per address).
    #[test]
    fn callers_on_every_thread_share_the_pool_homed_on_the_dialing_thread() {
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
                    // The home thread keeps driving its reactor while the
                    // other caller's requests ride its pool.
                    serve.await.unwrap();
                    assert_ne!(caller.join().unwrap(), home);
                });
            });
        });
        assert_eq!(homed().load().len(), 1);
        assert_eq!(*threads.0.lock().unwrap(), [home; 4]);
        // The embedder hears of the one homing, on the home thread.
        assert_eq!(*HOMED_ON.lock().unwrap(), [home]);
        client.close();
        shared.block_on(server.stop()).unwrap();
    }
}
