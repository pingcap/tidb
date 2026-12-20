// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! client-go's goroutines on a request's path: the 2PC batch fan-out, the
//! asynchronous secondary commit. Without an embedder they are tokio tasks
//! on the current runtime. An embedder that runs its callers as stackful
//! goroutines installs a [`Spawner`]: they then start as goroutines beside
//! their caller, so a request, its fan-out and their responses stay on the
//! caller's thread (Go starts a goroutine on its creator's P), and the locks
//! the embedder's callbacks take park a goroutine, not a thread.

pub mod timer;
pub mod grpc_stream;
pub mod transport;

use std::future::Future;
use std::pin::Pin;
use std::sync::OnceLock;
use std::task::Poll;

use futures::future::{AbortHandle, Abortable};
use tokio::task::JoinSet;

use crate::{Error, Result};

/// A goroutine's body.
pub type Job = Pin<Box<dyn Future<Output = ()> + Send>>;

/// How an embedder starts client-go's goroutines.
#[derive(Clone, Copy)]
pub struct Spawner {
    /// Whether the current caller runs as one of the embedder's goroutines.
    pub applies: fn() -> bool,
    /// Starts `job` as a goroutine beside the caller.
    pub spawn: fn(Job),
    /// Starts `job` as a goroutine kept on the caller's thread, inside that
    /// thread's own runtime: a loop that drives a transport living there.
    pub spawn_local: fn(Job),
    /// Go `runtime.Gosched` for the calling goroutine: it goes behind the
    /// goroutines runnable on its thread and resumes after them.
    pub gosched: fn(),
    /// Go's `time.NewTimer(wait).C` for a short wait, on the calling
    /// goroutine's thread (Go keeps a goroutine's timers on its P).
    pub sleep: fn(std::time::Duration) -> Job,
}

static SPAWNER: OnceLock<Spawner> = OnceLock::new();

/// Installs the embedder's spawner; the first installation wins.
pub fn set_spawner(spawner: Spawner) {
    let _ = SPAWNER.set(spawner);
}

pub(crate) fn spawner() -> Option<&'static Spawner> {
    SPAWNER.get().filter(|spawner| (spawner.applies)())
}

static TASK_RUNTIME: OnceLock<tokio::runtime::Handle> = OnceLock::new();

/// Names the runtime that hosts what the client starts or drives for a
/// caller with no current runtime (an embedder's goroutine, which polls the
/// client's futures in place): its spawned tasks, and the few operations
/// that need tokio's reactor ([`in_task_runtime`]). The first call wins.
pub fn set_task_runtime(handle: tokio::runtime::Handle) {
    let _ = TASK_RUNTIME.set(handle);
}

/// Whether [`set_task_runtime`] named one: [`spawn`] works from anywhere.
pub(crate) fn has_task_runtime() -> bool {
    TASK_RUNTIME.get().is_some()
}

fn task_runtime() -> &'static tokio::runtime::Handle {
    TASK_RUNTIME
        .get()
        .expect("a client task outside a runtime needs go::set_task_runtime")
}

/// `tokio::spawn` that needs no current runtime: the caller's runtime when
/// it is in one, else the task runtime ([`set_task_runtime`]).
#[track_caller]
pub(crate) fn spawn<F>(future: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => handle.spawn(future),
        Err(_) => task_runtime().spawn(future),
    }
}

/// `future`, polled inside a runtime: the caller's when it is in one, else
/// the task runtime, entered for each poll. For the operations that need
/// tokio's reactor or its ambient spawner (sockets, `reqwest`, `JoinSet`,
/// intervals); everything else the client awaits needs no runtime.
pub(crate) fn in_task_runtime<F: Future>(future: F) -> InTaskRuntime<F> {
    InTaskRuntime(Box::pin(future))
}

/// See [`in_task_runtime`].
pub(crate) struct InTaskRuntime<F>(Pin<Box<F>>);

impl<F: Future> Future for InTaskRuntime<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<F::Output> {
        if tokio::runtime::Handle::try_current().is_ok() {
            return self.0.as_mut().poll(cx);
        }
        let _entered = task_runtime().enter();
        self.0.as_mut().poll(cx)
    }
}

/// Go `go f()` for a goroutine nobody waits for.
pub(crate) fn go_detached<F>(future: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    match spawner() {
        Some(spawner) => (spawner.spawn)(Box::pin(future)),
        None => drop(spawn(future)),
    }
}

/// Go `go f()` kept on the caller's thread ([`Spawner::spawn_local`]): the
/// returned handle aborts it and reports whether it ended. Without an
/// embedder's goroutines the future comes back, for a tokio task instead.
pub(crate) fn go_local<F>(future: F) -> std::result::Result<LocalGoroutine, F>
where
    F: Future<Output = ()> + Send + 'static,
{
    spawn_loop(future, spawner().map(|s| s.spawn_local))
}

/// A batch send or receive loop can move with the embedded transport.
/// PD and other local clients keep their own scheduling policy.
pub(crate) fn go_transport<F>(future: F) -> std::result::Result<LocalGoroutine, F>
where
    F: Future<Output = ()> + Send + 'static,
{
    match transport::shared() {
        Some(transport) => spawn_loop(future, Some(transport.spawn)),
        None => go_local(future),
    }
}

fn spawn_loop<F>(future: F, spawn: Option<fn(Job)>) -> std::result::Result<LocalGoroutine, F>
where
    F: Future<Output = ()> + Send + 'static,
{
    let Some(spawn) = spawn else { return Err(future) };
    let (abort, registration) = AbortHandle::new_pair();
    let finished = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done = std::sync::Arc::clone(&finished);
    spawn(Box::pin(async move {
        let _ = Abortable::new(future, registration).await;
        done.store(true, std::sync::atomic::Ordering::Release);
    }));
    Ok(LocalGoroutine { abort, finished })
}

/// Go `runtime.Gosched`: the embedder's goroutine yield for a caller on one
/// of its goroutines, else tokio's. Tokio's `yield_now` on a goroutine
/// defers the wake until the embedder's thread has run everything else and
/// polled its I/O (36 us on a batch pool's home worker, against Go's ~1 us),
/// so a loop yielding to let more requests arrive took in more than Go's.
pub(crate) async fn gosched() {
    match spawner() {
        Some(spawner) => (spawner.gosched)(),
        None => tokio::task::yield_now().await,
    }
}

/// Go's `time.NewTimer(wait).C` for a short wait: the embedder's timer on
/// the caller's goroutine thread, else a [`timer::sleep_until`] on the Go
/// timer thread (which fires through a thread wake, ~20 us late on a loaded
/// host).
pub(crate) fn sleep(wait: std::time::Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    if let Some(transport) = transport::shared() {
        return (transport.sleep)(wait);
    }
    match spawner() {
        Some(spawner) => (spawner.sleep)(wait),
        None => Box::pin(timer::sleep_until(crate::util::monotonic::Instant::now() + wait)),
    }
}

/// The executor of a store channel's gRPC tasks (its HTTP/2 connection,
/// its request buffer and request-body pipes): goroutines kept on the
/// dialing thread ([`go_local`]). client-go's transport goroutines run on
/// the P that readied them, so a response readies its caller there (Go's
/// `runnext`); a tokio task waking a goroutine waits until the thread has
/// run its other tasks and turned its I/O driver (16 us from a batch
/// response to its caller on one thread). Without an embedder's
/// goroutines, tokio tasks (tonic's own executor).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct LocalExecutor;

impl hyper::rt::Executor<Pin<Box<dyn Future<Output = ()> + Send>>> for LocalExecutor {
    fn execute(&self, future: Pin<Box<dyn Future<Output = ()> + Send>>) {
        if let Err(future) = go_local(future) {
            drop(crate::go::spawn(future));
        }
    }
}

/// A goroutine started by [`go_local`].
pub(crate) struct LocalGoroutine {
    abort: AbortHandle,
    finished: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl LocalGoroutine {
    pub(crate) fn abort(&self) {
        self.abort.abort();
    }

    pub(crate) fn is_finished(&self) -> bool {
        self.finished.load(std::sync::atomic::Ordering::Acquire)
    }
}

/// Goroutines whose results a caller collects, aborted when it drops them
/// (tokio's `JoinSet`, the shape client-go's `errgroup`-like fan-outs
/// take here).
pub(crate) enum GoSet<T> {
    Tokio(JoinSet<T>),
    Go(GoGroup<T>),
}

/// client-go `doActionOnBatches`' fan-out: goroutines that each send their
/// batch's result on one channel the caller reads. Every goroutine of the
/// set shares one completion queue, so starting one costs its job and a
/// queue slot (not a channel, an abort handle and a set entry of its own).
pub(crate) struct GoGroup<T> {
    shared: std::sync::Arc<GroupShared<T>>,
    /// Goroutines started and not yet collected.
    pending: usize,
}

struct GroupShared<T> {
    aborted: std::sync::atomic::AtomicBool,
    state: std::sync::Mutex<GroupState<T>>,
}

struct GroupState<T> {
    /// Results in completion order; `None` for a goroutine that panicked.
    done: std::collections::VecDeque<Option<T>>,
    /// The caller waiting in [`GoSet::join_next`].
    collector: Option<std::task::Waker>,
    /// Each running goroutine's waker, by its index, for an abort to wake it
    /// (it then ends at once, dropping its work, as `Abortable` did).
    running: Vec<Option<std::task::Waker>>,
}

impl<T> GroupShared<T> {
    fn lock(&self) -> std::sync::MutexGuard<'_, GroupState<T>> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn is_aborted(&self) -> bool {
        self.aborted.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Records goroutine `index`'s end: its result, or `None` when it
    /// panicked. An aborted set collects nothing.
    fn finish(&self, index: usize, result: Option<T>) {
        let collector = {
            let mut state = self.lock();
            if let Some(waker) = state.running.get_mut(index) {
                *waker = None;
            }
            if self.is_aborted() {
                return;
            }
            state.done.push_back(result);
            state.collector.take()
        };
        if let Some(collector) = collector {
            collector.wake();
        }
    }

    fn abort(&self) {
        let running = {
            let mut state = self.lock();
            self.aborted.store(true, std::sync::atomic::Ordering::Release);
            state.done.clear();
            state.running.iter_mut().filter_map(Option::take).collect::<Vec<_>>()
        };
        for waker in running {
            waker.wake();
        }
    }
}

/// Reports a goroutine that ended without a result (it panicked, or its
/// runtime dropped it) unless it delivered one or was aborted.
struct GroupMember<T> {
    shared: std::sync::Arc<GroupShared<T>>,
    index: usize,
    ended: bool,
}

impl<T> Drop for GroupMember<T> {
    fn drop(&mut self) {
        if !self.ended {
            self.shared.finish(self.index, None);
        }
    }
}

impl<T: Send + 'static> GoSet<T> {
    /// A set whose goroutines start the way the current caller's would.
    pub(crate) fn new() -> Self {
        match spawner() {
            Some(_) => GoSet::Go(GoGroup {
                shared: std::sync::Arc::new(GroupShared {
                    aborted: std::sync::atomic::AtomicBool::new(false),
                    state: std::sync::Mutex::new(GroupState {
                        done: std::collections::VecDeque::new(),
                        collector: None,
                        running: Vec::new(),
                    }),
                }),
                pending: 0,
            }),
            None => GoSet::Tokio(JoinSet::new()),
        }
    }

    pub(crate) fn spawn<F>(&mut self, future: F)
    where
        F: Future<Output = T> + Send + 'static,
    {
        match self {
            GoSet::Tokio(set) => drop(set.spawn(future)),
            GoSet::Go(group) => {
                let spawner = SPAWNER.get().expect("a Go set has a spawner");
                let index = {
                    let mut state = group.shared.lock();
                    state.running.push(None);
                    state.running.len() - 1
                };
                group.pending += 1;
                let mut member = GroupMember {
                    shared: std::sync::Arc::clone(&group.shared),
                    index,
                    ended: false,
                };
                (spawner.spawn)(Box::pin(async move {
                    let mut future = std::pin::pin!(future);
                    let mut registered: Option<std::task::Waker> = None;
                    let value = std::future::poll_fn(|cx| {
                        let shared = &member.shared;
                        if registered.as_ref().is_none_or(|waker| !waker.will_wake(cx.waker())) {
                            // Registered under the lock an abort takes, so an
                            // abort either sees this waker or is seen here.
                            let mut state = shared.lock();
                            if shared.is_aborted() {
                                return Poll::Ready(None);
                            }
                            state.running[member.index] = Some(cx.waker().clone());
                            registered = Some(cx.waker().clone());
                        } else if shared.is_aborted() {
                            return Poll::Ready(None);
                        }
                        future.as_mut().poll(cx).map(Some)
                    })
                    .await;
                    member.ended = true;
                    if let Some(value) = value {
                        member.shared.finish(member.index, Some(value));
                    }
                }));
            }
        }
    }

    /// The next goroutine's result; an error when one panicked.
    pub(crate) async fn join_next(&mut self) -> Option<Result<T>> {
        match self {
            GoSet::Tokio(set) => set.join_next().await.map(|joined| joined.map_err(Error::JoinError)),
            GoSet::Go(group) => {
                if group.pending == 0 {
                    return None;
                }
                let shared = &group.shared;
                let result = std::future::poll_fn(|cx| {
                    let mut state = shared.lock();
                    match state.done.pop_front() {
                        Some(result) => Poll::Ready(result),
                        None => {
                            if !state
                                .collector
                                .as_ref()
                                .is_some_and(|waker| waker.will_wake(cx.waker()))
                            {
                                state.collector = Some(cx.waker().clone());
                            }
                            Poll::Pending
                        }
                    }
                })
                .await;
                group.pending -= 1;
                Some(result.ok_or_else(|| Error::StringError("client goroutine panicked".to_owned())))
            }
        }
    }

    /// Aborts the goroutines still running and waits for the tokio ones.
    pub(crate) async fn shutdown(&mut self) {
        match self {
            GoSet::Tokio(set) => set.shutdown().await,
            GoSet::Go(group) => {
                group.shared.abort();
                group.pending = 0;
            }
        }
    }
}

impl<T> Drop for GoSet<T> {
    fn drop(&mut self) {
        if let GoSet::Go(group) = self {
            if group.pending > 0 {
                group.shared.abort();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use tokio::sync::oneshot;

    use super::*;

    static SPAWNED: AtomicUsize = AtomicUsize::new(0);

    fn install() {
        set_spawner(Spawner {
            applies: || true,
            spawn: |job| {
                SPAWNED.fetch_add(1, Ordering::SeqCst);
                drop(tokio::spawn(job));
            },
            spawn_local: |job| {
                LOCAL.fetch_add(1, Ordering::SeqCst);
                drop(tokio::spawn(job));
            },
            gosched: || {
                GOSCHED.fetch_add(1, Ordering::SeqCst);
            },
            sleep: |wait| {
                SLEPT.fetch_add(1, Ordering::SeqCst);
                Box::pin(tokio::time::sleep(wait))
            },
        });
    }

    static LOCAL: AtomicUsize = AtomicUsize::new(0);

    /// On the embedder's goroutines, a store channel's tasks (its HTTP/2
    /// connection, buffer and body pipes) start as goroutines on the
    /// dialing thread.
    #[tokio::test]
    async fn a_store_channel_task_is_a_local_goroutine() {
        install();
        let before = LOCAL.load(Ordering::SeqCst);
        let (done, ran) = oneshot::channel();
        hyper::rt::Executor::execute(
            &LocalExecutor,
            Box::pin(async move {
                let _ = done.send(());
            }) as Pin<Box<dyn Future<Output = ()> + Send>>,
        );
        ran.await.unwrap();
        assert_eq!(LOCAL.load(Ordering::SeqCst) - before, 1);
    }

    static SLEPT: AtomicUsize = AtomicUsize::new(0);

    /// On the embedder's goroutines, a short Go timer is the embedder's.
    #[tokio::test]
    async fn sleep_on_a_goroutine_is_the_embedders_timer() {
        install();
        let before = SLEPT.load(Ordering::SeqCst);
        sleep(Duration::from_micros(100)).await;
        assert_eq!(SLEPT.load(Ordering::SeqCst) - before, 1);
    }

    static GOSCHED: AtomicUsize = AtomicUsize::new(0);

    /// On the embedder's goroutines, Go's `Gosched` is the embedder's yield.
    #[tokio::test]
    async fn gosched_on_a_goroutine_is_the_embedders_yield() {
        install();
        let before = GOSCHED.load(Ordering::SeqCst);
        gosched().await;
        assert_eq!(GOSCHED.load(Ordering::SeqCst) - before, 1);
    }

    /// With a spawner, a fan-out's goroutines start through it and their
    /// results come back; dropping the set aborts the ones still running.
    /// (Installs the process-wide spawner: nextest runs it alone.)
    #[tokio::test]
    async fn a_go_set_starts_its_goroutines_through_the_spawner() {
        install();
        let before = SPAWNED.load(Ordering::SeqCst);
        let mut set = GoSet::new();
        for index in 0..3u64 {
            set.spawn(async move {
                tokio::time::sleep(Duration::from_millis(10 * (3 - index))).await;
                index
            });
        }
        let mut results = Vec::new();
        while let Some(result) = set.join_next().await {
            results.push(result.unwrap());
        }
        results.sort_unstable();
        assert_eq!(results, [0, 1, 2]);
        assert_eq!(SPAWNED.load(Ordering::SeqCst) - before, 3);

        let finished = std::sync::Arc::new(AtomicUsize::new(0));
        let mut set = GoSet::new();
        let marker = std::sync::Arc::clone(&finished);
        set.spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            marker.fetch_add(1, Ordering::SeqCst);
        });
        drop(set);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(finished.load(Ordering::SeqCst), 0, "a dropped set's goroutine ran on");

        let mut set = GoSet::<()>::new();
        set.spawn(async { panic!("boom") });
        assert!(set.join_next().await.unwrap().is_err());
    }
}
