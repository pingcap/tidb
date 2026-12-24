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

static TASK_RUNTIME_SOURCE: OnceLock<fn() -> tokio::runtime::Handle> = OnceLock::new();
static TASK_RUNTIME: OnceLock<tokio::runtime::Handle> = OnceLock::new();

/// Names the runtime that hosts what the client starts or drives for a
/// caller with no current runtime and no goroutine (a plain thread): its
/// spawned tasks, and the few operations that need tokio's reactor
/// ([`in_task_runtime`]). `source` runs on the first such use, so an
/// embedder whose callers never need it never starts it. The first call
/// wins.
pub fn set_task_runtime(source: fn() -> tokio::runtime::Handle) {
    let _ = TASK_RUNTIME_SOURCE.set(source);
}

/// Whether [`set_task_runtime`] named one: [`spawn`] works from anywhere.
pub(crate) fn has_task_runtime() -> bool {
    TASK_RUNTIME_SOURCE.get().is_some()
}

fn task_runtime() -> &'static tokio::runtime::Handle {
    TASK_RUNTIME.get_or_init(|| {
        let source = TASK_RUNTIME_SOURCE.get().expect("a client task outside a runtime needs go::set_task_runtime");
        source()
    })
}

/// The embedder's per-goroutine slot for the client's synchronous scopes:
/// Go's `ctx` values travel with the call on its goroutine, so a value the
/// synchronous client-go stack installs must stay the goroutine's while it
/// parks, never become visible to the worker's other goroutines (as a
/// thread-local would). Outside a goroutine the slot is the thread's.
#[derive(Clone, Copy)]
pub struct GoroutineLocalSlot {
    /// Runs the closure on the calling goroutine's slot (initially `None`).
    pub with: fn(&mut dyn FnMut(&mut Option<Box<dyn std::any::Any>>)),
}

static GOROUTINE_LOCAL: OnceLock<GoroutineLocalSlot> = OnceLock::new();

/// Installs the process's [`GoroutineLocalSlot`]; the first installation wins.
pub fn set_goroutine_local_slot(slot: GoroutineLocalSlot) {
    let _ = GOROUTINE_LOCAL.set(slot);
}

/// Go `context.WithDeadline` around synchronous RPCs: every send `run` makes
/// on this goroutine (a batch reply, a bridged transport) ends with
/// [`Error::ContextDeadlineExceeded`] once `deadline` passes. Nested scopes
/// keep the earlier deadline.
pub fn with_rpc_deadline_blocking<R>(deadline: std::time::Instant, run: impl FnOnce() -> R) -> R {
    let deadline = rpc_deadline().map_or(deadline, |previous| previous.min(deadline));
    RPC_DEADLINE.sync_scope(deadline, run)
}

/// The goroutine's [`with_rpc_deadline_blocking`] deadline, if any.
pub fn rpc_deadline() -> Option<std::time::Instant> {
    RPC_DEADLINE.try_with(|deadline| *deadline).ok()
}

static RPC_DEADLINE: TaskLocal<std::time::Instant> = TaskLocal::new();

/// Waits for `future` on the goroutine, ending it with
/// [`Error::ContextDeadlineExceeded`] at the goroutine's RPC deadline.
pub(crate) fn block_on_within_deadline<T>(future: impl Future<Output = Result<T>>) -> Result<T> {
    let deadline = rpc_deadline();
    block_on(async move {
        tokio::select! {
            biased;
            result = future => result,
            () = until(deadline) => Err(Error::ContextDeadlineExceeded),
        }
    })
}

/// Ends at `deadline`; never, without one.
async fn until(deadline: Option<std::time::Instant>) {
    match deadline {
        Some(deadline) => transport::sleep_until(tokio::time::Instant::from_std(deadline)).await,
        None => std::future::pending().await,
    }
}

/// Go's `ctx` values as the client keeps them (its trace context, its
/// cancellations, its span scopes): `tokio::task_local!`'s API, with the
/// value stored where the code runs, on the calling goroutine
/// ([`GoroutineLocalSlot`]) or else on the thread. A tokio task-local lives
/// in a thread-local for the length of a poll or a `sync_scope`; a
/// goroutine that parks inside one (the synchronous client-go stack under a
/// scoped future) left its value to the next goroutine the worker ran, and
/// took that goroutine's back with it when it resumed, maybe on another
/// thread. A goroutine's values here park with it.
pub(crate) struct TaskLocal<T: 'static> {
    index: OnceLock<usize>,
    /// Whether any goroutine or thread ever scoped the value: until then a
    /// read finds nothing without looking (the client-span locals stay
    /// unset while tracing is off).
    scoped: std::sync::atomic::AtomicBool,
    _value: std::marker::PhantomData<fn() -> T>,
}

/// [`TaskLocal::try_with`] outside any scope of the value.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct AccessError;

static NEXT_TASK_LOCAL: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// The client's [`TaskLocal`] cells of one goroutine (or thread), each boxed
/// so it stays in place for the goroutine's life.
#[derive(Default)]
struct TaskLocalCells(Vec<Option<Box<dyn std::any::Any>>>);

std::thread_local! {
    static THREAD_CELLS: std::cell::RefCell<TaskLocalCells> = std::cell::RefCell::new(TaskLocalCells::default());
}

impl<T: 'static> TaskLocal<T> {
    pub(crate) const fn new() -> Self {
        Self { index: OnceLock::new(), scoped: std::sync::atomic::AtomicBool::new(false), _value: std::marker::PhantomData }
    }

    /// The calling goroutine's (else thread's) cell of this value, boxed in
    /// its cells, which only grow and live as long as it does: valid for
    /// the caller's call on that goroutine, also across a park (a goroutine
    /// keeps its cells). With `create` false a goroutine that never set the
    /// value gets null and allocates nothing (a read). Not inlined: the
    /// lookup stays out of its callers' frames.
    #[inline(never)]
    fn cell(&'static self, create: bool) -> *const std::cell::RefCell<Option<T>> {
        let index = *self
            .index
            .get_or_init(|| NEXT_TASK_LOCAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
        let mut cell: *const std::cell::RefCell<Option<T>> = std::ptr::null();
        let mut find = |cells: &mut TaskLocalCells| {
            if cells.0.len() <= index {
                if !create {
                    return;
                }
                // Room for every task-local at once: a goroutine's first
                // scope sizes the table for the ones after it.
                let locals = NEXT_TASK_LOCAL.load(std::sync::atomic::Ordering::Relaxed).max(index + 1);
                cells.0.resize_with(locals, || None);
            }
            let boxed = match &mut cells.0[index] {
                Some(boxed) => boxed,
                slot @ None if create => {
                    self.scoped.store(true, std::sync::atomic::Ordering::Relaxed);
                    slot.insert(Box::new(std::cell::RefCell::new(None::<T>)))
                }
                None => return,
            };
            // Index `index` belongs to this `TaskLocal<T>` alone, so the
            // cell is a `RefCell<Option<T>>`: no `type_id` call per lookup.
            debug_assert!(boxed.is::<std::cell::RefCell<Option<T>>>(), "a task-local's cell holds its type");
            // SAFETY: the cell at `index` was boxed by this `TaskLocal<T>`
            // as `RefCell<Option<T>>` (the debug assertion checks it).
            cell = unsafe { &*(&**boxed as *const dyn std::any::Any).cast::<std::cell::RefCell<Option<T>>>() };
        };
        match GOROUTINE_LOCAL.get() {
            Some(slot) => (slot.with)(&mut |boxed| match boxed {
                Some(cells) => {
                    // The slot holds only the client's cells (it is the
                    // client's alone): no `type_id` call per lookup.
                    debug_assert!(cells.is::<TaskLocalCells>(), "the client's goroutine slot holds its task-locals");
                    // SAFETY: only this function fills the slot, with a
                    // `TaskLocalCells` (the debug assertion checks it).
                    find(unsafe { &mut *(&mut **cells as *mut dyn std::any::Any).cast::<TaskLocalCells>() })
                }
                None if create => find(
                    boxed
                        .insert(Box::new(TaskLocalCells::default()))
                        .downcast_mut::<TaskLocalCells>()
                        .expect("the client's goroutine slot holds its task-locals"),
                ),
                None => {}
            }),
            None => THREAD_CELLS.with(|cells| find(&mut cells.borrow_mut())),
        }
        cell
    }

    /// `tokio::task::LocalKey::try_with`.
    pub(crate) fn try_with<R>(&'static self, f: impl FnOnce(&T) -> R) -> std::result::Result<R, AccessError> {
        // SAFETY: see `cell`; the slot's borrow ended there, so `f` may
        // reach other task-locals.
        if !self.scoped.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(AccessError);
        }
        let cell = self.cell(false);
        if cell.is_null() {
            return Err(AccessError);
        }
        let cell = unsafe { &*cell };
        match cell.try_borrow() {
            Ok(value) => value.as_ref().map(f).ok_or(AccessError),
            Err(_) => Err(AccessError),
        }
    }

    /// `tokio::task::LocalKey::sync_scope`: `run` sees `value`, also while
    /// its goroutine parks.
    pub(crate) fn sync_scope<R>(&'static self, value: T, run: impl FnOnce() -> R) -> R {
        // SAFETY: see `cell`.
        let cell = unsafe { &*self.cell(true) };
        let previous = enter(cell, Some(value));
        let _restore = Restore { cell, previous };
        run()
    }

    /// `tokio::task::LocalKey::scope`: `future` sees `value` on each poll.
    pub(crate) fn scope<F: Future>(&'static self, value: T, future: F) -> TaskLocalFuture<T, F> {
        TaskLocalFuture { key: self, slot: Some(value), future: Some(future) }
    }
}

fn enter<T>(cell: &std::cell::RefCell<Option<T>>, value: Option<T>) -> Option<T> {
    std::mem::replace(
        &mut *cell
            .try_borrow_mut()
            .expect("cannot enter a task-local scope while the task-local storage is borrowed"),
        value,
    )
}

/// Puts a scope's previous value back, also when the scoped code panics.
struct Restore<'a, T> {
    cell: &'a std::cell::RefCell<Option<T>>,
    previous: Option<T>,
}

impl<T> Drop for Restore<'_, T> {
    fn drop(&mut self) {
        *self.cell.borrow_mut() = self.previous.take();
    }
}

/// [`TaskLocal::scope`]'s future: the value is the goroutine's (or
/// thread's) while `future` is polled, and while it is dropped.
#[pin_project::pin_project(PinnedDrop)]
pub(crate) struct TaskLocalFuture<T: 'static, F> {
    key: &'static TaskLocal<T>,
    slot: Option<T>,
    #[pin]
    future: Option<F>,
}

impl<T: 'static, F: Future> Future for TaskLocalFuture<T, F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<F::Output> {
        let this = self.project();
        let (key, slot, future) = (*this.key, this.slot, this.future);
        // SAFETY: see `TaskLocal::cell`.
        let cell = unsafe { &*key.cell(true) };
        let previous = enter(cell, slot.take());
        let mut restore = Restore { cell, previous };
        let poll = poll_scoped(future, cx);
        // Leave the scope: the value goes back to the future.
        *slot = std::mem::replace(&mut *cell.borrow_mut(), restore.previous.take());
        std::mem::forget(restore);
        poll
    }
}

/// The scoped future's poll, dropping it in place once it completes. Its own
/// frame: inlined into [`TaskLocalFuture::poll`], a large future's poll
/// (a rollback's, ~30 KB) and the scope's frame did not share their slots,
/// and the pair took ~54 KB of a goroutine's stack.
#[inline(never)]
fn poll_scoped<F: Future>(mut future: Pin<&mut Option<F>>, cx: &mut std::task::Context<'_>) -> Poll<F::Output> {
    let poll = future
        .as_mut()
        .as_pin_mut()
        .expect("`TaskLocalFuture` polled after completion")
        .poll(cx);
    if poll.is_ready() {
        future.set(None);
    }
    poll
}

#[pin_project::pinned_drop]
impl<T: 'static, F> PinnedDrop for TaskLocalFuture<T, F> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if this.future.is_none() {
            return;
        }
        let (key, slot, mut future) = (*this.key, this.slot, this.future);
        // tokio drops an unfinished future inside its scope.
        // SAFETY: see `TaskLocal::cell`.
        let cell = unsafe { &*key.cell(true) };
        let Ok(mut current) = cell.try_borrow_mut() else {
            future.set(None);
            return;
        };
        let previous = std::mem::replace(&mut *current, slot.take());
        drop(current);
        let _restore = Restore { cell, previous };
        future.set(None);
    }
}

/// Go's blocking wait on a leaf future (a batch reply, a timer, a PD load)
/// from the synchronous client-go stack: the calling goroutine parks.
pub(crate) fn block_on<F: Future>(future: F) -> F::Output {
    crate::transaction::block_on_bridged(future)
}

/// The client's async transaction API running Go's synchronous call
/// ([`crate::transaction::run_sync`]).
pub(crate) fn run_sync<R>(run: impl FnOnce() -> R) -> R {
    crate::transaction::run_sync(run)
}

/// Go `go f()` for a task the client may stop or wait for: a goroutine of
/// the embedder's when the caller is one (work a statement starts), else a
/// tokio task on the caller's runtime or the task runtime
/// ([`set_task_runtime`]). Dropping the [`Task`] detaches it, as dropping a
/// `JoinHandle` does.
#[inline(never)]
pub(crate) fn spawn<F>(future: F) -> Task<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    spawn_on(future, spawner())
}

/// [`spawn`] for a long-lived background loop (PD discovery, TSO and router
/// loops, region-cache refresh, the oracle's updater, resource-group
/// control): a goroutine of the embedder's whenever it installed a spawner,
/// whoever starts it, so these loops share the embedder's workers instead of
/// waking tokio's threads.
#[inline(never)]
pub(crate) fn spawn_background<F>(future: F) -> Task<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    spawn_on(future, SPAWNER.get())
}

fn spawn_on<F>(future: F, spawner: Option<&'static Spawner>) -> Task<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let state = std::sync::Arc::new(TaskState::<F::Output>::default());
    // The future goes straight from the argument into its heap slot.
    let mut slot = Box::<TaskBody<F>>::new_uninit();
    let body = slot.as_mut_ptr();
    // SAFETY: `body` points at the uninitialized allocation; each field is
    // written once, through a raw pointer, before anything reads it.
    unsafe {
        std::ptr::addr_of_mut!((*body).future).write(Some(future));
        std::ptr::addr_of_mut!((*body).state).write(std::sync::Arc::clone(&state));
    }
    // SAFETY: both fields were written above.
    start(Box::into_pin(unsafe { slot.assume_init() }), spawner);
    Task(state)
}

/// Runs `job` on `spawner`'s goroutines, or, without them, as a tokio task
/// on the caller's runtime or the task runtime.
#[inline(never)]
fn start(job: Job, spawner: Option<&'static Spawner>) {
    match spawner {
        Some(spawner) => (spawner.spawn)(job),
        None => match tokio::runtime::Handle::try_current() {
            Ok(handle) => drop(handle.spawn(job)),
            Err(_) => drop(task_runtime().spawn(job)),
        },
    }
}

/// What a [`Task`] and its body share: one allocation per task, as a tokio
/// task is one.
struct TaskState<T> {
    finished: std::sync::atomic::AtomicBool,
    aborted: std::sync::atomic::AtomicBool,
    /// The body's waker, so `abort` stops it at once.
    body: futures::task::AtomicWaker,
    /// The awaiting handle's waker.
    handle: futures::task::AtomicWaker,
    outcome: std::sync::Mutex<Option<std::thread::Result<T>>>,
}

impl<T> Default for TaskState<T> {
    fn default() -> Self {
        Self {
            finished: std::sync::atomic::AtomicBool::new(false),
            aborted: std::sync::atomic::AtomicBool::new(false),
            body: futures::task::AtomicWaker::new(),
            handle: futures::task::AtomicWaker::new(),
            outcome: std::sync::Mutex::new(None),
        }
    }
}

impl<T> TaskState<T> {
    fn finish(&self, outcome: Option<std::thread::Result<T>>) {
        *self.outcome.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = outcome;
        self.finished.store(true, std::sync::atomic::Ordering::Release);
        self.handle.wake();
    }
}

/// A spawned task's body: the future, stopped when aborted, its output or
/// panic handed to the [`Task`]. The future is gone before the task ends,
/// and a body dropped unfinished (its runtime shut down) ends as cancelled.
#[pin_project::pin_project(PinnedDrop)]
struct TaskBody<F: Future> {
    #[pin]
    future: Option<F>,
    state: std::sync::Arc<TaskState<F::Output>>,
}

impl<F: Future> Future for TaskBody<F> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<()> {
        let mut this = self.project();
        let state = &**this.state;
        let Some(future) = this.future.as_mut().as_pin_mut() else {
            return Poll::Ready(());
        };
        state.body.register(cx.waker());
        let outcome = if state.aborted.load(std::sync::atomic::Ordering::Acquire) {
            None
        } else {
            match poll_catching(future, cx) {
                Ok(Poll::Pending) => return Poll::Pending,
                Ok(Poll::Ready(output)) => Some(Ok(output)),
                Err(panic) => Some(Err(panic)),
            }
        };
        this.future.set(None);
        state.finish(outcome);
        Poll::Ready(())
    }
}

#[pin_project::pinned_drop]
impl<F: Future> PinnedDrop for TaskBody<F> {
    fn drop(self: Pin<&mut Self>) {
        let mut this = self.project();
        if this.future.is_some() {
            this.future.set(None);
            this.state.finish(None);
        }
    }
}

/// Polls `future`, catching a panic. Its own frame: inlined into the task's
/// poll, the future's poll locals stayed in that frame (on top of the
/// runtime's) and deepened every poll.
#[inline(never)]
fn poll_catching<F: Future>(
    future: Pin<&mut F>,
    cx: &mut std::task::Context<'_>,
) -> std::thread::Result<Poll<F::Output>> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| future.poll(cx)))
}

/// A task [`spawn`] started (tokio's `JoinHandle`): awaiting it gives its
/// output, or why it has none.
pub(crate) struct Task<T>(std::sync::Arc<TaskState<T>>);

impl<T> Task<T> {
    /// Stops the task at its next suspension point.
    pub(crate) fn abort(&self) {
        self.0.aborted.store(true, std::sync::atomic::Ordering::Release);
        self.0.body.wake();
    }

    /// Whether the task has ended (returned, panicked or been aborted).
    pub(crate) fn is_finished(&self) -> bool {
        self.0.finished.load(std::sync::atomic::Ordering::Acquire)
    }
}

impl<T> Future for Task<T> {
    type Output = std::result::Result<T, TaskError>;

    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let state = &*self.0;
        if !state.finished.load(std::sync::atomic::Ordering::Acquire) {
            state.handle.register(cx.waker());
            if !state.finished.load(std::sync::atomic::Ordering::Acquire) {
                return Poll::Pending;
            }
        }
        let outcome = state.outcome.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        Poll::Ready(match outcome {
            Some(Ok(output)) => Ok(output),
            Some(Err(panic)) => Err(TaskError::Panicked(panic)),
            None => Err(TaskError::Cancelled),
        })
    }
}

/// Why a [`Task`] gave no output (tokio's `JoinError`).
pub(crate) enum TaskError {
    /// It was aborted.
    Cancelled,
    /// It panicked with this payload.
    Panicked(Box<dyn std::any::Any + Send>),
}

impl TaskError {
    pub(crate) fn is_panic(&self) -> bool {
        matches!(self, Self::Panicked(_))
    }

    /// The panic's payload; a cancelled task's is a message saying so.
    pub(crate) fn into_panic(self) -> Box<dyn std::any::Any + Send> {
        match self {
            Self::Panicked(panic) => panic,
            Self::Cancelled => Box::new("task cancelled"),
        }
    }
}

impl std::fmt::Debug for TaskError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cancelled => formatter.write_str("task cancelled"),
            Self::Panicked(_) => formatter.write_str("task panicked"),
        }
    }
}

impl std::fmt::Display for TaskError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self, formatter)
    }
}

impl From<TaskError> for Error {
    #[cold]
    fn from(error: TaskError) -> Self {
        Error::StringError(error.to_string())
    }
}

/// How an [`Interval`] treats ticks it missed (tokio's `MissedTickBehavior`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MissedTick {
    /// Fire the missed ticks at once, keeping the original schedule.
    Burst,
    /// Restart the schedule a period after the late tick.
    Delay,
    /// Drop the missed ticks; the next one keeps the original phase.
    Skip,
}

/// Go's `time.Ticker` (tokio's `Interval`) on the embedder's goroutine
/// timers ([`transport::sleep_until`]): a loop that ticks needs no tokio
/// runtime. `tick` is cancel-safe: a tick abandoned in a `select!` fires on
/// the next call.
pub(crate) struct Interval {
    period: std::time::Duration,
    next: tokio::time::Instant,
    missed: MissedTick,
}

/// An [`Interval`] whose first tick fires at once.
pub(crate) fn interval(period: std::time::Duration) -> Interval {
    interval_at(tokio::time::Instant::now(), period)
}

/// An [`Interval`] whose first tick fires at `start`.
pub(crate) fn interval_at(start: tokio::time::Instant, period: std::time::Duration) -> Interval {
    assert!(!period.is_zero(), "`period` must be non-zero.");
    Interval { period, next: start, missed: MissedTick::Burst }
}

impl Interval {
    pub(crate) fn set_missed_tick_behavior(&mut self, missed: MissedTick) {
        self.missed = missed;
    }

    #[cfg(test)]
    /// Restarts the schedule a period from now.
    pub(crate) fn reset(&mut self) {
        self.next = tokio::time::Instant::now() + self.period;
    }

    /// Waits for the next tick and returns when it was due.
    pub(crate) async fn tick(&mut self) -> tokio::time::Instant {
        if self.next > tokio::time::Instant::now() {
            transport::sleep_until(self.next).await;
        }
        let due = self.next;
        let now = tokio::time::Instant::now();
        self.next = match self.missed {
            MissedTick::Burst => due + self.period,
            MissedTick::Delay => now + self.period,
            MissedTick::Skip => {
                let late = now.saturating_duration_since(due);
                let periods = late.as_nanos() / self.period.as_nanos() + 1;
                due + self.period * u32::try_from(periods).unwrap_or(u32::MAX)
            }
        };
        due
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

/// `future` as a [`Job`], written from the argument straight into its heap
/// slot: `Box::pin(future)` kept a copy of it in the caller's frame (a
/// commit's detached secondaries are kilobytes, and the caller is deep in a
/// statement).
fn boxed_in_place<F>(future: F) -> Job
where
    F: Future<Output = ()> + Send + 'static,
{
    let mut slot = Box::<F>::new_uninit();
    slot.write(future);
    // SAFETY: written just above.
    Box::into_pin(unsafe { slot.assume_init() })
}

/// Go `go f()` for a goroutine nobody waits for.
#[inline(never)]
pub(crate) fn go_detached<F>(future: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    start(boxed_in_place(future), spawner());
}

/// Go `go f()` for synchronous client-go work started in the background (a
/// cleanup, a lock resolution): a goroutine of the embedder's, or, without
/// its goroutines, a detached thread in the caller's runtime context. A
/// runtime shutdown does not wait for that thread, as a Go goroutine left
/// running ends with its process.
pub(crate) fn go_sync<F>(run: F)
where
    F: FnOnce() + Send + 'static,
{
    match spawner() {
        Some(spawner) => (spawner.spawn)(boxed_in_place(async move { run() })),
        None => {
            let handle = tokio::runtime::Handle::try_current().unwrap_or_else(|_| task_runtime().clone());
            std::thread::Builder::new()
                .name("client-go".to_owned())
                .stack_size(16 * 1024 * 1024)
                .spawn(move || {
                    let _runtime = handle.enter();
                    run();
                })
                .expect("start a client-go background goroutine");
        }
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
    Ok(LocalGoroutine {
        abort,
        #[cfg(test)]
        finished,
    })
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
    #[cfg(test)]
    finished: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl LocalGoroutine {
    pub(crate) fn abort(&self) {
        self.abort.abort();
    }

    #[cfg(test)]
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
    /// A task whose job is dropped unfinished (its runtime shut down, its
    /// embedder's worker gone) ends as cancelled, its future already dropped:
    /// whoever awaits it is woken.
    #[test]
    fn a_task_dropped_unfinished_ends_as_cancelled() {
        struct Dropped(std::sync::Arc<AtomicUsize>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        static KEPT: std::sync::Mutex<Option<Job>> = std::sync::Mutex::new(None);
        static KEEPING: Spawner = Spawner {
            applies: || true,
            spawn: |job| *KEPT.lock().unwrap() = Some(job),
            spawn_local: |_| {},
            gosched: || {},
            sleep: |_| Box::pin(std::future::pending()),
        };
        let drops = std::sync::Arc::new(AtomicUsize::new(0));
        let held = Dropped(std::sync::Arc::clone(&drops));
        let task = spawn_on(
            async move {
                let _held = held;
                std::future::pending::<()>().await;
            },
            Some(&KEEPING),
        );
        assert!(!task.is_finished());
        drop(KEPT.lock().unwrap().take());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(task.is_finished());
        assert!(matches!(futures::executor::block_on(task), Err(TaskError::Cancelled)));
    }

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
