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
use std::task::{Context, Poll};

use futures::future::{AbortHandle, Abortable};
use futures::stream::{FuturesUnordered, StreamExt};
use tokio::sync::oneshot;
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

/// Go `go f()` for a goroutine nobody waits for.
pub(crate) fn go_detached<F>(future: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    match spawner() {
        Some(spawner) => (spawner.spawn)(Box::pin(future)),
        None => drop(tokio::spawn(future)),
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
            drop(tokio::spawn(future));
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

/// A goroutine's result: the goroutine ended without one when it panicked.
pub(crate) struct Goroutine<T> {
    result: oneshot::Receiver<T>,
    abort: AbortHandle,
}

impl<T> Future for Goroutine<T> {
    type Output = Option<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        Pin::new(&mut self.result).poll(cx).map(std::result::Result::ok)
    }
}

/// Goroutines whose results a caller collects, aborted when it drops them
/// (tokio's `JoinSet`, the shape client-go's `errgroup`-like fan-outs
/// take here).
pub(crate) enum GoSet<T> {
    Tokio(JoinSet<T>),
    Go(FuturesUnordered<Goroutine<T>>),
}

impl<T: Send + 'static> GoSet<T> {
    /// A set whose goroutines start the way the current caller's would.
    pub(crate) fn new() -> Self {
        match spawner() {
            Some(_) => GoSet::Go(FuturesUnordered::new()),
            None => GoSet::Tokio(JoinSet::new()),
        }
    }

    pub(crate) fn spawn<F>(&mut self, future: F)
    where
        F: Future<Output = T> + Send + 'static,
    {
        match self {
            GoSet::Tokio(set) => drop(set.spawn(future)),
            GoSet::Go(set) => {
                let spawner = SPAWNER.get().expect("a Go set has a spawner");
                let (sender, result) = oneshot::channel();
                let (abort, registration) = AbortHandle::new_pair();
                (spawner.spawn)(Box::pin(async move {
                    if let Ok(value) = Abortable::new(future, registration).await {
                        let _ = sender.send(value);
                    }
                }));
                set.push(Goroutine { result, abort });
            }
        }
    }

    /// The next goroutine's result; an error when one panicked.
    pub(crate) async fn join_next(&mut self) -> Option<Result<T>> {
        match self {
            GoSet::Tokio(set) => set.join_next().await.map(|joined| joined.map_err(Error::JoinError)),
            GoSet::Go(set) => set.next().await.map(|joined| {
                joined.ok_or_else(|| Error::StringError("client goroutine panicked".to_owned()))
            }),
        }
    }

    /// Aborts the goroutines still running and waits for the tokio ones.
    pub(crate) async fn shutdown(&mut self) {
        match self {
            GoSet::Tokio(set) => set.shutdown().await,
            GoSet::Go(set) => {
                for goroutine in set.iter() {
                    goroutine.abort.abort();
                }
                set.clear();
            }
        }
    }
}

impl<T> Drop for GoSet<T> {
    fn drop(&mut self) {
        if let GoSet::Go(set) = self {
            for goroutine in set.iter() {
                goroutine.abort.abort();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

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
