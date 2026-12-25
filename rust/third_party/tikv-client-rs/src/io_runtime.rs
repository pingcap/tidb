// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The I/O runtime the clients of a process run their network work on.
//!
//! Go has one scheduler, and client-go, PD's client and etcd's client start
//! goroutines on it. Here a runtime is threads, so every client is given the
//! same [`IoRuntime`] when it is built and starts its tasks on it: the batch
//! send and receive loops of each store connection, PD and timestamp
//! streams, and the calls of synchronous callers. Its threads move bytes
//! only; work that grows with a query runs elsewhere.
//!
//! [`IoRuntime::block_on`] (and [`wait`] under it) is the one way a
//! synchronous caller waits: it parks, and the reply wakes it (client-go's
//! `sendBatchRequest` in internal/client/client_batch.go waits on its entry's
//! channel the same way). A caller on a goroutine suspends instead of parking
//! its worker thread ([`crate::BlockingBridge`]).

use std::future::Future;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread::Thread;

use tokio::runtime::{Handle, Runtime, RuntimeFlavor};
use tokio::task::JoinHandle;

/// Runs `body` as work of `tenant`: the keyspace a task or thread of the I/O
/// runtime works for while it runs `body` (empty for the process itself).
///
/// This is the one place where work on the I/O runtime enters a tenant: every
/// task started by [`IoRuntime::spawn_for_tenant`] enters it on each poll, and
/// a job a client runs for a tenant on the blocking pool enters it once, so a
/// per-tenant count and CPU clock read can be added here alone.
#[inline]
pub fn enter_tenant<R>(tenant: &str, body: impl FnOnce() -> R) -> R {
    let _ = tenant;
    body()
}

/// A task of one tenant: each poll enters it ([`enter_tenant`]).
struct TenantTask<F> {
    tenant: Arc<str>,
    future: Pin<Box<F>>,
}

impl<F: Future> Future for TenantTask<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
        let task = self.get_mut();
        enter_tenant(&task.tenant, || task.future.as_mut().poll(context))
    }
}

/// A handle on one I/O runtime, shared by every client of the process.
///
/// A client's background work stops with the client (its tasks hold it
/// weakly or watch its close), not with the runtime.
#[derive(Clone)]
pub struct IoRuntime {
    runtime: Arc<Runtime>,
}

impl std::fmt::Debug for IoRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IoRuntime")
            .field("workers", &self.runtime.metrics().num_workers())
            .finish()
    }
}

impl PartialEq for IoRuntime {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.runtime, &other.runtime)
    }
}

impl Eq for IoRuntime {}

impl IoRuntime {
    /// Builds a multi-thread runtime of `workers` threads named
    /// `thread_name`, with I/O and time drivers.
    pub fn new(workers: usize, thread_name: &str) -> std::io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers.max(1))
            .thread_name(thread_name)
            .enable_all()
            .build()?;
        Ok(Self::from_runtime(Arc::new(runtime)))
    }

    /// Wraps a runtime its owner built: a multi-thread runtime with I/O and
    /// time drivers. The owner keeps a reference for as long as any client
    /// uses it, so the last one is never dropped on one of its own threads
    /// (the process keeps its runtime in a static).
    pub fn from_runtime(runtime: Arc<Runtime>) -> Self {
        Self { runtime }
    }

    /// The runtime's handle, to spawn tasks on.
    pub fn handle(&self) -> &Handle {
        self.runtime.handle()
    }

    /// The runtime itself, for APIs that take one.
    pub fn runtime(&self) -> &Arc<Runtime> {
        &self.runtime
    }

    /// Starts `future` as a task of `tenant` on the runtime's workers.
    pub fn spawn_for_tenant<F>(&self, tenant: Arc<str>, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.handle().spawn(TenantTask {
            tenant,
            future: Box::pin(future),
        })
    }

    /// Runs `future` to completion from synchronous code with [`wait`]: the
    /// caller polls it, parks while it waits, and is woken by the task that
    /// completes it (a reply on the I/O runtime). A caller that is itself a
    /// worker of a multi-thread runtime hands its worker back while it waits;
    /// one on a current-thread runtime waits on a scoped thread.
    pub fn block_on<F>(&self, future: F) -> F::Output
    where
        F: Future + Send,
        F::Output: Send,
    {
        if self.handle().runtime_flavor() == RuntimeFlavor::CurrentThread {
            // Only `Runtime::block_on` drives a current-thread runtime's I/O
            // and timers, so the caller drives it while it waits. A worker of
            // a multi-thread runtime hands its worker back first
            // (`block_in_place`), so the caller's other tasks -- one the
            // future waits for, too -- keep running; a current-thread caller,
            // where `block_in_place` panics, drives it from a scoped thread.
            return match Handle::try_current() {
                Ok(caller) if caller.runtime_flavor() == RuntimeFlavor::MultiThread => {
                    tokio::task::block_in_place(|| self.runtime.block_on(future))
                }
                Ok(_) => std::thread::scope(|scope| {
                    scope
                        .spawn(|| self.runtime.block_on(future))
                        .join()
                        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
                }),
                Err(_) => self.runtime.block_on(future),
            };
        }
        block_on(self.handle(), future)
    }
}

/// [`IoRuntime::block_on`] for a client that holds the I/O runtime's handle
/// (the runtime it was built on), from any calling context.
pub fn block_on<F>(io: &Handle, future: F) -> F::Output
where
    F: Future + Send,
    F::Output: Send,
{
    // On a goroutine `wait` suspends; handing a worker back is for threads.
    let future = match bridged(io, future) {
        Ok(output) => return output,
        Err(future) => future,
    };
    match Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| wait(io, future))
        }
        Ok(_) => std::thread::scope(|scope| {
            scope
                .spawn(|| wait(io, future))
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
        }),
        Err(_) => wait(io, future),
    }
}

/// Waits through the embedder's bridge ([`crate::BlockingBridge`]) when the
/// caller is one of its user-space threads (a goroutine): parking the OS
/// thread would stop every other goroutine on it, and one of them may hold
/// what `future` waits for. A current-thread runtime is left to the caller,
/// which has to drive it.
fn bridged<F: Future>(handle: &Handle, future: F) -> Result<F::Output, F> {
    if handle.runtime_flavor() == RuntimeFlavor::CurrentThread {
        return Err(future);
    }
    crate::transaction::block_on_bridge(handle, future)
}

/// Polls `future` on the calling thread until it is ready, parking between
/// polls; the waker unparks the thread. The runtime's handle is current while
/// it polls, so the future's timers, I/O and spawned tasks use the runtime,
/// but the thread does not enter the runtime the way `Runtime::block_on`
/// does: that takes the runtime's seed-generator lock once per call, which
/// every connection thread contends on once per KV request.
///
/// The caller must not be a runtime worker ([`IoRuntime::block_on`] checks).
pub fn wait<F: Future>(handle: &Handle, future: F) -> F::Output {
    if handle.runtime_flavor() == RuntimeFlavor::CurrentThread {
        // A handle cannot drive a current-thread runtime: only its owner's
        // `Runtime::block_on` runs its I/O and timer drivers, and a caller
        // parked here would wait for a timer nobody fires. Run the future on
        // a current-thread runtime of its own, as these callers did before
        // the I/O runtime (a client built inside a current-thread runtime,
        // as tests build them).
        return tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a current-thread runtime for a wait")
            .block_on(future);
    }
    let future = match bridged(handle, future) {
        Ok(output) => return output,
        Err(future) => future,
    };
    let _current = handle.enter();
    // One waker per thread, reused; a wait nested in a poll gets its own, so
    // neither consumes the other's wake-up.
    let notify = PARKED_THREAD
        .with(|slot| slot.take())
        .unwrap_or_else(|| Arc::new(ParkedThread::current()));
    let waker = Waker::from(Arc::clone(&notify));
    let mut context = Context::from_waker(&waker);
    let mut future = pin!(future);
    let output = loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            break output;
        }
        // A wake-up before the park leaves the flag set; an unpark that is
        // not ours, or one some code in the poll took, only re-checks it.
        while !notify.woken.swap(false, Ordering::Acquire) {
            std::thread::park();
        }
    };
    PARKED_THREAD.with(|slot| slot.set(Some(notify)));
    output
}

thread_local! {
    static PARKED_THREAD: std::cell::Cell<Option<Arc<ParkedThread>>> = const { std::cell::Cell::new(None) };
}

struct ParkedThread {
    thread: Thread,
    woken: AtomicBool,
}

impl ParkedThread {
    fn current() -> Self {
        Self { thread: std::thread::current(), woken: AtomicBool::new(false) }
    }
}

impl Wake for ParkedThread {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.woken.swap(true, Ordering::Release) {
            self.thread.unpark();
        }
    }
}
