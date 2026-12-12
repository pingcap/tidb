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

//! Go's scheduler (`runtime/proc.go`): goroutines multiplexed over
//! `GOMAXPROCS` worker threads, so a hand-off between two goroutines is a
//! user-space switch instead of a kernel park and wake.
//!
//! A goroutine is a stackful coroutine run on a worker. Code in it is
//! ordinary synchronous Rust, outside any tokio runtime context, exactly as
//! on an OS thread; [`block_on`] polls a future in place and, while the
//! future is pending, suspends the goroutine so the worker runs others. Each
//! worker owns a tokio current-thread runtime used as its netpoller and
//! timer wheel only: it is entered while a goroutine polls a descriptor or a
//! timer ([`Fd`], [`sleep`]) and driven when the worker idles, and every 61
//! goroutine runs (Go's `schedule` polls the network as often).
//!
//! Unlike Go, a goroutine stays on the worker it started on. Rust code holds
//! `!Send` state across blocking calls (lock guards, thread-local borrows,
//! thread-local addresses the compiler keeps across a call); moving a
//! suspended stack to another thread would break all of it. Pinning keeps
//! every such value on its thread. The cost is that a goroutine blocking its
//! worker in a call that is not goroutine-aware (a std lock held by a
//! suspended goroutine on the same worker, a std channel fed by one) stalls
//! that worker; waits between goroutines go through [`block_on`].

// The scheduler's own queues are std locks, held briefly and never across a
// suspend: a goroutine-aware lock here would wait on the scheduler itself.
#![allow(clippy::disallowed_types)]

use std::any::Any;
use std::cell::Cell;
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll, Wake, Waker};

use corosensei::stack::DefaultStack;
use corosensei::{Coroutine, CoroutineResult, Yielder};

/// A started goroutine's job.
type Job = Box<dyn FnOnce() + Send>;

/// What a running goroutine needs to suspend itself: its task's context and
/// its coroutine's yielder. Both are valid only while the worker is inside
/// the goroutine's `resume`.
struct Running {
    cx: Cell<*mut Context<'static>>,
    yielder: Cell<*const Yielder<(), ()>>,
    /// The goroutine's [`GoroutineLocal`] values, by local index; boxed so a
    /// value's address is stable while the vector grows.
    locals: std::cell::RefCell<Vec<Option<Box<dyn Any>>>>,
    /// When the worker last resumed the goroutine ([`preempt_point`]).
    resumed_at: Cell<std::time::Instant>,
    /// The goroutine stack's lowest and highest usable addresses
    /// ([`maybe_grow`]).
    stack: (usize, usize),
    /// The runtimes the goroutine has entered ([`block_on_in`]), innermost
    /// last. Their guards live only while the goroutine runs: [`suspend`]
    /// exits them before switching away and enters them again on resume, so
    /// no guard spans a switch to another goroutine on the thread.
    entered: std::cell::RefCell<Vec<Entered>>,
}

/// One runtime a goroutine entered, with its guard while it runs.
struct Entered {
    // Borrows `handle` (boxed, so it never moves); declared first, so it is
    // dropped first.
    guard: Option<tokio::runtime::EnterGuard<'static>>,
    handle: Box<tokio::runtime::Handle>,
}

impl Entered {
    fn enter(&mut self) {
        let handle: *const tokio::runtime::Handle = &*self.handle;
        // SAFETY: the guard borrows the boxed handle, which outlives it: the
        // guard is always dropped (exit, or `Drop` order) before the box.
        self.guard = Some(unsafe { (*handle).enter() });
    }
}

thread_local! {
    static RUNNING: Cell<*const Running> = const { Cell::new(std::ptr::null()) };
}

/// The goroutine running on this thread, read afresh on every call (never
/// inlined, so no caller keeps a thread-local address across a suspend).
#[inline(never)]
fn running() -> *const Running {
    RUNNING.with(Cell::get)
}

/// Whether the caller runs on a goroutine.
#[must_use]
pub fn is_goroutine() -> bool {
    !running().is_null()
}

/// A thread-local whose value belongs to the goroutine using it: on a
/// goroutine each one has its own (Go code keeps such state in the
/// goroutine's call chain or `ctx`); on a plain thread it is the thread's.
/// Goroutines sharing a worker thread never see each other's values. Declare
/// with [`crate::goroutine_local!`]; the API is `LocalKey`'s.
pub struct GoroutineLocal<T: 'static> {
    thread: &'static std::thread::LocalKey<T>,
    init: fn() -> T,
    index: OnceLock<usize>,
}

static GOROUTINE_LOCALS: AtomicUsize = AtomicUsize::new(0);

impl<T: 'static> GoroutineLocal<T> {
    #[doc(hidden)]
    pub const fn new(thread: &'static std::thread::LocalKey<T>, init: fn() -> T) -> Self {
        Self { thread, init, index: OnceLock::new() }
    }

    /// `LocalKey::with`.
    pub fn with<R>(&'static self, f: impl FnOnce(&T) -> R) -> R {
        let running = running();
        if running.is_null() {
            return self.thread.with(f);
        }
        let index = *self.index.get_or_init(|| GOROUTINE_LOCALS.fetch_add(1, Ordering::Relaxed));
        // SAFETY: the running goroutine's state outlives this call.
        let locals = unsafe { &(*running).locals };
        let value: *const T = {
            let mut locals = locals.borrow_mut();
            if locals.len() <= index {
                locals.resize_with(index + 1, || None);
            }
            let slot = locals[index].get_or_insert_with(|| Box::new((self.init)()));
            slot.downcast_ref::<T>().expect("goroutine local type")
        };
        // SAFETY: the boxed value lives until the goroutine ends and is never
        // replaced; the vector borrow is released so `f` may use other locals.
        f(unsafe { &*value })
    }
}

impl<T: Copy + 'static> GoroutineLocal<Cell<T>> {
    /// `LocalKey<Cell<T>>::get`.
    pub fn get(&'static self) -> T {
        self.with(Cell::get)
    }

    /// `LocalKey<Cell<T>>::set`.
    pub fn set(&'static self, value: T) {
        self.with(|cell| cell.set(value));
    }
}

/// Declares [`GoroutineLocal`]s as `thread_local!` declares thread-locals.
#[macro_export]
macro_rules! goroutine_local {
    ($(#[$attr:meta])* $vis:vis static $name:ident: $ty:ty = const { $init:expr }; $($rest:tt)*) => {
        $crate::goroutine_local!($(#[$attr])* $vis static $name: $ty = $init; $($rest)*);
    };
    ($(#[$attr:meta])* $vis:vis static $name:ident: $ty:ty = $init:expr; $($rest:tt)*) => {
        $(#[$attr])*
        $vis static $name: $crate::proc::GoroutineLocal<$ty> = {
            fn init() -> $ty {
                $init
            }
            ::std::thread_local! {
                static THREAD: $ty = init();
            }
            $crate::proc::GoroutineLocal::new(&THREAD, init)
        };
        $crate::goroutine_local!($($rest)*);
    };
    () => {};
}

/// One goroutine as a worker task: each poll resumes the coroutine until it
/// suspends (pending) or returns.
struct Task {
    coroutine: Coroutine<(), (), (), DefaultStack>,
    running: Box<Running>,
}

impl Future for Task {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let task = &mut *self;
        task.running.cx.set(std::ptr::from_mut(cx).cast());
        task.running.resumed_at.set(std::time::Instant::now());
        let previous = RUNNING.with(|running| running.replace(&*task.running));
        let resumed = task.coroutine.resume(());
        RUNNING.with(|running| running.set(previous));
        task.running.cx.set(std::ptr::null_mut());
        match resumed {
            CoroutineResult::Yield(()) => Poll::Pending,
            CoroutineResult::Return(()) => Poll::Ready(()),
        }
    }
}

fn task(job: impl FnOnce() + 'static, stack_bytes: usize) -> std::io::Result<Task> {
    use corosensei::stack::Stack;
    let stack = DefaultStack::new(stack_bytes)?;
    let bounds = (stack.limit().get(), stack.base().get());
    let running = Box::new(Running {
        cx: Cell::new(std::ptr::null_mut()),
        yielder: Cell::new(std::ptr::null()),
        locals: std::cell::RefCell::new(Vec::new()),
        resumed_at: Cell::new(std::time::Instant::now()),
        stack: bounds,
        entered: std::cell::RefCell::new(Vec::new()),
    });
    let slot: *const Running = &*running;
    let coroutine = Coroutine::with_stack(stack, move |yielder: &Yielder<(), ()>, ()| {
        // SAFETY: `slot` points into the box the task owns for as long as
        // the coroutine exists; the box never moves.
        unsafe { (*slot).yielder.set(yielder) };
        job();
    });
    Ok(Task { coroutine, running })
}

/// Go `runtime.Gosched`'s blocking half: suspends the running goroutine
/// until its task is woken. The caller registered the waker first.
fn suspend() {
    let running = running();
    debug_assert!(!running.is_null());
    // SAFETY: a goroutine is running on this thread, so its state is live.
    let entered = unsafe { &(*running).entered };
    // Exit the runtimes this goroutine entered, innermost first, so the
    // goroutine that runs next starts from the thread's own context.
    for runtime in entered.borrow_mut().iter_mut().rev() {
        runtime.guard = None;
    }
    // SAFETY: a goroutine is running on this thread, so its yielder is live.
    unsafe { (*(*running).yielder.get()).suspend(()) };
    // Resumed (on the same thread): enter them again, outermost first.
    let running = self::running();
    // SAFETY: as above.
    for runtime in unsafe { &(*running).entered }.borrow_mut().iter_mut() {
        runtime.enter();
    }
}

/// Waits for `future`: on a goroutine it is polled in place and the
/// goroutine suspends while it is pending; on a plain thread the thread
/// parks.
pub fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    if !is_goroutine() {
        return park_on(future);
    }
    loop {
        let running = running();
        // SAFETY: the context is valid while this goroutine is resumed.
        let cx = unsafe { &mut *(*running).cx.get() };
        if let Poll::Ready(output) = future.as_mut().poll(cx) {
            return output;
        }
        suspend();
    }
}

struct ThreadWake(std::thread::Thread);

impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

fn park_on<F: Future>(mut future: Pin<&mut F>) -> F::Output {
    thread_local! {
        static WAKER: Waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
    }
    WAKER.with(|waker| {
        let mut cx = Context::from_waker(waker);
        loop {
            if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                return output;
            }
            // unpark keeps a permit if the wake raced the poll.
            std::thread::park();
        }
    })
}

/// Waits for `future` as [`block_on`] does, giving up at `deadline`: `None`
/// when it passed first.
pub fn block_on_until<F: Future>(future: F, deadline: std::time::Instant) -> Option<F::Output> {
    let mut future = std::pin::pin!(future);
    if is_goroutine() {
        let sleep = tokio::time::Instant::from_std(deadline);
        return block_on_in(&worker_handle(), async {
            tokio::select! {
                biased;
                output = future => Some(output),
                () = tokio::time::sleep_until(sleep) => None,
            }
        });
    }
    thread_local! {
        static WAKER: Waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
    }
    WAKER.with(|waker| {
        let mut cx = Context::from_waker(waker);
        loop {
            if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                return Some(output);
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return None;
            }
            std::thread::park_timeout(deadline - now);
        }
    })
}

/// Go `runtime.Gosched`: lets the worker run other goroutines.
pub fn yield_now() {
    if !is_goroutine() {
        std::thread::yield_now();
        return;
    }
    let mut yielded = false;
    block_on(std::future::poll_fn(|cx| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }));
}

/// Go's preemption of a goroutine that runs past its time slice (10 ms,
/// `forcePreemptNS`): a goroutine that has run that long since it was last
/// resumed yields, so the others on its worker (and the worker's netpoller)
/// run. Called at operator boundaries; free off a goroutine.
pub fn preempt_point() {
    const TIME_SLICE: std::time::Duration = std::time::Duration::from_millis(10);
    let running = running();
    if running.is_null() {
        return;
    }
    // SAFETY: the running goroutine's state outlives this call.
    if unsafe { (*running).resumed_at.get() }.elapsed() >= TIME_SLICE {
        yield_now();
    }
}

/// `stacker::maybe_grow` that knows goroutine stacks: stacker measures the
/// remaining stack against the OS thread's bounds, which a goroutine's stack
/// is not within, so on a goroutine it would allocate a fresh segment on
/// every call. Here a goroutine measures against its own stack; anywhere
/// else (a plain thread, a segment stacker grew) stacker decides.
pub fn maybe_grow<R>(red_zone: usize, stack_size: usize, callback: impl FnOnce() -> R) -> R {
    let running = running();
    if !running.is_null() {
        // SAFETY: the running goroutine's state outlives this call.
        let (limit, base) = unsafe { (*running).stack };
        let marker = 0_u8;
        let sp = std::ptr::addr_of!(marker) as usize;
        if sp > limit && sp <= base {
            return if sp - limit >= red_zone { callback() } else { stacker::grow(stack_size, callback) };
        }
    }
    stacker::maybe_grow(red_zone, stack_size, callback)
}

/// Go `time.Sleep`.
pub fn sleep(duration: std::time::Duration) {
    if is_goroutine() {
        let deadline = tokio::time::Instant::now() + duration;
        block_on_in(&worker_handle(), async move { tokio::time::sleep_until(deadline).await });
    } else {
        std::thread::sleep(duration);
    }
}

/// Waits for `future` as [`block_on`] does, entering `handle`'s runtime
/// while it is polled: the tasks and timers it creates belong to that
/// (shared) runtime, not to the goroutine's worker. The guard never spans a
/// suspend, so other goroutines on the worker are unaffected.
pub fn block_on_in<F: Future>(handle: &tokio::runtime::Handle, future: F) -> F::Output {
    let running = running();
    if running.is_null() {
        let mut future = std::pin::pin!(future);
        return block_on(std::future::poll_fn(|cx| {
            let _entered = handle.enter();
            future.as_mut().poll(cx)
        }));
    }
    /// Leaves the runtime when the wait ends, unwinding included.
    struct Leave(*const Running);
    impl Drop for Leave {
        fn drop(&mut self) {
            // SAFETY: the goroutine that entered is the one running.
            let entered = unsafe { (*self.0).entered.borrow_mut().pop() };
            drop(entered);
        }
    }
    let mut runtime = Entered { guard: None, handle: Box::new(handle.clone()) };
    runtime.enter();
    // SAFETY: a goroutine is running on this thread.
    unsafe { (*running).entered.borrow_mut().push(runtime) };
    let _leave = Leave(running);
    block_on(future)
}

/// What a goroutine waits for on a descriptor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interest {
    /// Readable, or the peer's end.
    Read,
    /// Writable.
    Write,
}

/// The reactor of the worker the calling goroutine runs on; `None` off a
/// goroutine. What a client that keeps per-thread transports uses to keep a
/// goroutine's requests on its worker.
#[must_use]
pub fn worker_reactor() -> Option<tokio::runtime::Handle> {
    is_goroutine().then(worker_handle)
}

/// Go's netpoller entry for one descriptor (`runtime.pollDesc`): registered
/// with the reactor of the worker that first waits on it, deregistered on
/// drop, which must come before the descriptor closes.
pub struct Fd {
    raw: std::os::fd::RawFd,
    registration: OnceLock<tokio::io::unix::AsyncFd<std::os::fd::RawFd>>,
}

impl Fd {
    /// An entry for `raw`, registered on first wait.
    #[must_use]
    pub fn new(raw: std::os::fd::RawFd) -> Self {
        Self { raw, registration: OnceLock::new() }
    }

    fn registration(&self) -> std::io::Result<&tokio::io::unix::AsyncFd<std::os::fd::RawFd>> {
        if let Some(registration) = self.registration.get() {
            return Ok(registration);
        }
        let registration = tokio::io::unix::AsyncFd::with_interest(
            self.raw,
            tokio::io::Interest::READABLE | tokio::io::Interest::WRITABLE,
        )?;
        // A racing first wait registered it already: keep that one.
        Ok(self.registration.get_or_init(|| registration))
    }

    /// Go `pollDesc.waitRead`/`waitWrite` around a non-blocking `io`: runs
    /// `io` whenever the descriptor is ready until it returns anything but
    /// `WouldBlock`. Ends with `TimedOut` once `deadline` passes and with
    /// `Interrupted` when `interrupt` is notified; the caller decides
    /// whether to wait again.
    ///
    /// # Errors
    ///
    /// `io`'s error, the registration's, `TimedOut` or `Interrupted`.
    ///
    /// # Panics
    ///
    /// Called off a goroutine.
    pub fn wait_io<R>(
        &self,
        interest: Interest,
        deadline: Option<std::time::Instant>,
        interrupt: Option<&tokio::sync::Notify>,
        mut io: impl FnMut() -> std::io::Result<R>,
    ) -> std::io::Result<R> {
        assert!(is_goroutine(), "Fd::wait_io outside a goroutine");
        let handle = worker_handle();
        let registration = {
            let _entered = handle.enter();
            self.registration()?
        };
        let interest = match interest {
            Interest::Read => tokio::io::Interest::READABLE,
            Interest::Write => tokio::io::Interest::WRITABLE,
        };
        block_on_in(&handle, async {
            let ready = async {
                loop {
                    let mut guard = registration.ready(interest).await?;
                    // `try_io` clears the readiness when `io` would block.
                    if let Ok(result) = guard.try_io(|_| io()) {
                        return result;
                    }
                }
            };
            let expired = async {
                match deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                    None => std::future::pending().await,
                }
            };
            let interrupted = async {
                match interrupt {
                    Some(interrupt) => interrupt.notified().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                result = ready => result,
                () = interrupted => Err(std::io::ErrorKind::Interrupted.into()),
                () = expired => Err(std::io::ErrorKind::TimedOut.into()),
            }
        })
    }
}

/// A started goroutine: [`JoinHandle::join`] waits for it (suspending a
/// goroutine caller). Dropping it detaches the goroutine, as Go's `go` does.
pub struct JoinHandle<T> {
    result: tokio::sync::oneshot::Receiver<std::thread::Result<T>>,
    finished: Arc<AtomicBool>,
}

impl<T> JoinHandle<T> {
    /// Whether the goroutine has ended (`std::thread::JoinHandle::is_finished`).
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.finished.load(Ordering::Acquire)
    }

    /// Waits for the goroutine and returns its result, or the payload it
    /// panicked with.
    ///
    /// # Errors
    ///
    /// The goroutine panicked.
    pub fn join(self) -> std::thread::Result<T> {
        block_on(self.result)
            .unwrap_or_else(|_| Err(Box::new("goroutine ended without a result") as Box<dyn Any + Send>))
    }
}

fn with_result<F, T>(f: F) -> (impl FnOnce() + 'static, JoinHandle<T>)
where
    F: FnOnce() -> T + 'static,
    T: 'static,
{
    let (sender, result) = tokio::sync::oneshot::channel();
    let finished = Arc::new(AtomicBool::new(false));
    let done = Arc::clone(&finished);
    let job = move || {
        // A panic ends the goroutine, not its worker: the payload goes to
        // whoever joins it; the panic hook has already reported it.
        let result = catch_unwind(AssertUnwindSafe(f));
        done.store(true, Ordering::Release);
        let _ = sender.send(result);
    };
    (job, JoinHandle { result, finished })
}

/// One worker's state that wakers and spawners on other threads reach.
struct Shared {
    /// Goroutines woken since the worker last looked (task ids).
    ready: Mutex<Vec<usize>>,
    /// Goroutines started from other threads.
    jobs: Mutex<Vec<(Job, usize)>>,
    /// The worker waits in its netpoller for `notify`.
    parked: AtomicBool,
    notify: tokio::sync::Notify,
    /// Live goroutines [`spawn`] placed here.
    placed: AtomicUsize,
    /// The share of the last ~10 ms the worker spent running goroutines, in
    /// thousandths.
    busy_permille: std::sync::atomic::AtomicU32,
}

impl Shared {
    fn signal(&self) {
        if self.parked.load(Ordering::SeqCst) {
            self.notify.notify_one();
        }
    }
}

/// A goroutine's waker: queues it on its worker once until it runs again.
struct TaskWaker {
    shared: Arc<Shared>,
    id: usize,
    queued: AtomicBool,
}

impl Wake for TaskWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.queued.swap(true, Ordering::AcqRel) {
            lock(&self.shared.ready).push(self.id);
            self.shared.signal();
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The worker thread's own state, for goroutines running on it.
struct Local {
    handle: tokio::runtime::Handle,
    /// Goroutines started by goroutines on this worker ([`spawn_local`]).
    jobs: std::cell::RefCell<Vec<(Box<dyn FnOnce()>, usize)>>,
}

thread_local! {
    static WORKER: std::cell::OnceCell<Local> = const { std::cell::OnceCell::new() };
}

/// The netpoller of the worker the calling goroutine runs on.
fn worker_handle() -> tokio::runtime::Handle {
    WORKER.with(|worker| worker.get().expect("goroutine worker").handle.clone())
}

/// Go's `schedule` loop for one worker.
fn run_worker(shared: Arc<Shared>) {
    /// Goroutine runs between netpoller turns while the worker is busy.
    const NETPOLL_EVERY: u32 = 61;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("goroutine worker runtime");
    WORKER.with(|worker| {
        let _ = worker.set(Local {
            handle: runtime.handle().clone(),
            jobs: std::cell::RefCell::new(Vec::new()),
        });
    });
    let mut tasks: Vec<Option<(Task, Arc<TaskWaker>, Waker)>> = Vec::new();
    let mut free: Vec<usize> = Vec::new();
    let mut runnable: Vec<usize> = Vec::new();
    let mut ticks = 0_u32;
    // The worker's load, for placement.
    const BUSY_WINDOW: std::time::Duration = std::time::Duration::from_millis(10);
    let mut busy = std::time::Duration::ZERO;
    let mut window_from = std::time::Instant::now();
    loop {
        let mut started: Vec<(Box<dyn FnOnce()>, usize)> = WORKER.with(|worker| {
            std::mem::take(&mut *worker.get().expect("goroutine worker").jobs.borrow_mut())
        });
        started.extend(
            std::mem::take(&mut *lock(&shared.jobs))
                .into_iter()
                .map(|(job, stack)| (job as Box<dyn FnOnce()>, stack)),
        );
        for (job, stack_bytes) in started {
            match task(job, stack_bytes) {
                Ok(task) => {
                    let id = free.pop().unwrap_or_else(|| {
                        tasks.push(None);
                        tasks.len() - 1
                    });
                    let waker =
                        Arc::new(TaskWaker { shared: Arc::clone(&shared), id, queued: AtomicBool::new(true) });
                    tasks[id] = Some((task, Arc::clone(&waker), Waker::from(waker)));
                    runnable.push(id);
                }
                Err(error) => eprintln!("goroutine stack: {error}"),
            }
        }
        runnable.append(&mut lock(&shared.ready));
        if runnable.is_empty() {
            shared.parked.store(true, Ordering::SeqCst);
            let idle = lock(&shared.ready).is_empty()
                && lock(&shared.jobs).is_empty()
                && WORKER.with(|worker| worker.get().is_some_and(|local| local.jobs.borrow().is_empty()));
            if idle {
                runtime.block_on(shared.notify.notified());
            }
            shared.parked.store(false, Ordering::SeqCst);
            continue;
        }
        let ran_from = std::time::Instant::now();
        for id in runnable.drain(..) {
            let Some(Some((task, waker, task_waker))) = tasks.get_mut(id) else {
                continue;
            };
            waker.queued.store(false, Ordering::Release);
            let mut cx = Context::from_waker(task_waker);
            if Pin::new(task).poll(&mut cx).is_ready() {
                tasks[id] = None;
                free.push(id);
            }
            ticks = ticks.wrapping_add(1);
            if ticks % NETPOLL_EVERY == 0 {
                // A busy worker still delivers I/O and timers.
                runtime.block_on(tokio::task::yield_now());
            }
        }
        let now = std::time::Instant::now();
        busy += now.duration_since(ran_from);
        let window = now.duration_since(window_from);
        if window >= BUSY_WINDOW {
            let permille = busy.as_micros().saturating_mul(1000) / window.as_micros().max(1);
            shared.busy_permille.store(u32::try_from(permille.min(1000)).unwrap_or(1000), Ordering::Relaxed);
            busy = std::time::Duration::ZERO;
            window_from = now;
        }
    }
}

/// The workers (Go's Ps), started on first use.
struct Workers {
    shared: Vec<Arc<Shared>>,
}

/// Go `runtime.GOMAXPROCS(0)`: the `GOMAXPROCS` environment variable when it
/// is a positive integer, else the available parallelism; read once, as Go
/// reads it at startup.
#[must_use]
pub fn gomaxprocs() -> usize {
    static PROCS: OnceLock<usize> = OnceLock::new();
    *PROCS.get_or_init(|| {
        std::env::var("GOMAXPROCS")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|procs| *procs > 0)
            .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get))
    })
}

fn workers() -> &'static Workers {
    static WORKERS: OnceLock<Workers> = OnceLock::new();
    WORKERS.get_or_init(|| {
        let shared = (0..gomaxprocs())
            .map(|index| {
                let shared = Arc::new(Shared {
                    ready: Mutex::new(Vec::new()),
                    jobs: Mutex::new(Vec::new()),
                    parked: AtomicBool::new(false),
                    notify: tokio::sync::Notify::new(),
                    placed: AtomicUsize::new(0),
                    busy_permille: std::sync::atomic::AtomicU32::new(0),
                });
                let worker = Arc::clone(&shared);
                std::thread::Builder::new()
                    .name(format!("goroutine-worker-{index}"))
                    .spawn(move || run_worker(worker))
                    .expect("goroutine worker thread");
                shared
            })
            .collect();
        Workers { shared }
    })
}

/// Where [`spawn`] places a goroutine. Go keeps idle Ps parked and wakes
/// another only when the running ones have more work than they can take
/// (`wakep`); a goroutine here stays on its worker, so placement does the
/// same: the first worker with room ([`PACKED_GOROUTINES`] placed, under
/// [`BUSY_PERMILLE`] busy), else the least busy one. Goroutines that share a
/// busy worker hand off as queue pushes; spread one per worker, every
/// hand-off would wake a parked thread.
fn place(workers: &Workers) -> &Arc<Shared> {
    let load = |shared: &Shared| {
        if shared.parked.load(Ordering::Relaxed) {
            0
        } else {
            shared.busy_permille.load(Ordering::Relaxed)
        }
    };
    workers
        .shared
        .iter()
        .find(|shared| shared.placed.load(Ordering::Relaxed) < PACKED_GOROUTINES && load(shared) < BUSY_PERMILLE)
        .unwrap_or_else(|| {
            workers
                .shared
                .iter()
                .min_by_key(|shared| (load(shared), shared.placed.load(Ordering::Relaxed)))
                .expect("at least one worker")
        })
}

/// Placed goroutines a worker takes before the next one is used.
const PACKED_GOROUTINES: usize = 4;
/// A worker this busy (thousandths) takes no more placed goroutines.
const BUSY_PERMILLE: u32 = 700;

/// Go `go f()` for a goroutine that runs for a while (a connection): it is
/// placed on a worker ([`place`]) and stays there, on a stack of
/// `stack_bytes` (reserved address space, committed as touched).
///
/// # Errors
///
/// None today; kept for the stack reservation's failure, reported when the
/// goroutine starts.
pub fn spawn<F, T>(stack_bytes: usize, f: F) -> std::io::Result<JoinHandle<T>>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let shared = Arc::clone(place(workers()));
    let (job, handle) = with_result(f);
    shared.placed.fetch_add(1, Ordering::Relaxed);
    let home = Arc::clone(&shared);
    let job = move || {
        job();
        home.placed.fetch_sub(1, Ordering::Relaxed);
    };
    lock(&shared.jobs).push((Box::new(job), stack_bytes));
    shared.signal();
    Ok(handle)
}

/// Go `go f()` from a goroutine, for a helper that works with it (a
/// connection's read loop): it runs on the caller's worker, so their
/// hand-offs never cross threads.
///
/// # Errors
///
/// None today (see [`spawn`]).
///
/// # Panics
///
/// Called off a goroutine.
pub fn spawn_local<F, T>(stack_bytes: usize, f: F) -> std::io::Result<JoinHandle<T>>
where
    F: FnOnce() -> T + 'static,
    T: 'static,
{
    assert!(is_goroutine(), "spawn_local outside a goroutine");
    let (job, handle) = with_result(f);
    WORKER.with(|worker| {
        worker.get().expect("goroutine worker").jobs.borrow_mut().push((Box::new(job), stack_bytes));
    });
    Ok(handle)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    const STACK: usize = 256 * 1024;

    #[test]
    fn a_goroutine_returns_its_value_and_its_panic() {
        assert_eq!(spawn(STACK, || 7).unwrap().join().unwrap(), 7);
        let panicked = spawn(STACK, || -> u8 { panic!("boom") }).unwrap().join().unwrap_err();
        assert_eq!(panicked.downcast_ref::<&str>(), Some(&"boom"));
    }

    /// Two goroutines on one worker hand a value back and forth through
    /// channels: each wait suspends one and runs the other.
    #[test]
    fn goroutines_on_one_worker_ping_pong_without_blocking_it() {
        const ROUNDS: u64 = 100_000;
        let total = spawn(STACK, || {
            let (ping, mut pings) = tokio::sync::mpsc::channel::<u64>(1);
            let (pong, mut pongs) = tokio::sync::mpsc::channel::<u64>(1);
            let echo = spawn_local(STACK, move || {
                while let Some(value) = block_on(pings.recv()) {
                    block_on(pong.send(value + 1)).unwrap();
                }
            })
            .unwrap();
            let mut total = 0;
            for round in 0..ROUNDS {
                block_on(ping.send(round)).unwrap();
                total += block_on(pongs.recv()).unwrap();
            }
            drop(ping);
            echo.join().unwrap();
            total
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(total, (0..ROUNDS).map(|round| round + 1).sum::<u64>());
    }

    /// A plain thread wakes a suspended goroutine.
    #[test]
    fn a_thread_wakes_a_suspended_goroutine() {
        let (sender, receiver) = tokio::sync::oneshot::channel::<u32>();
        let waiter = spawn(STACK, move || block_on(receiver).unwrap()).unwrap();
        std::thread::sleep(Duration::from_millis(20));
        sender.send(9).unwrap();
        assert_eq!(waiter.join().unwrap(), 9);
    }

    /// A suspended goroutine leaves its worker free: a goroutine started
    /// on the same worker later runs while the first one waits.
    #[test]
    fn a_waiting_goroutine_does_not_hold_its_worker() {
        let finished = spawn(STACK, || {
            let (sender, receiver) = tokio::sync::oneshot::channel::<()>();
            let waiter = spawn_local(STACK, move || block_on(receiver).unwrap()).unwrap();
            let releaser = spawn_local(STACK, move || sender.send(()).unwrap()).unwrap();
            releaser.join().unwrap();
            waiter.join().unwrap();
            true
        })
        .unwrap();
        assert!(finished.join().unwrap());
    }

    #[test]
    fn sleep_and_yield_suspend_a_goroutine() {
        let elapsed = spawn(STACK, || {
            let start = Instant::now();
            sleep(Duration::from_millis(30));
            yield_now();
            start.elapsed()
        })
        .unwrap()
        .join()
        .unwrap();
        assert!(elapsed >= Duration::from_millis(30));
    }

    #[test]
    fn block_on_parks_a_plain_thread() {
        assert!(!is_goroutine());
        let (sender, receiver) = tokio::sync::oneshot::channel::<u8>();
        let thread = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(10));
            sender.send(3).unwrap();
        });
        assert_eq!(block_on(receiver).unwrap(), 3);
        thread.join().unwrap();
    }

    /// A goroutine waits on a socket through its worker's reactor: data
    /// ends the wait, a notify interrupts it, a deadline times it out.
    #[test]
    fn a_goroutine_waits_on_a_descriptor() {
        use std::io::{Read, Write};
        use std::os::fd::AsRawFd;
        let (mut client, server) = std::os::unix::net::UnixStream::pair().unwrap();
        server.set_nonblocking(true).unwrap();
        let interrupt = Arc::new(tokio::sync::Notify::new());
        let notify = Arc::clone(&interrupt);
        let waiter = spawn(STACK, move || {
            let fd = Fd::new(server.as_raw_fd());
            let mut buffer = [0_u8; 8];
            let timed_out = fd
                .wait_io(Interest::Read, Some(Instant::now() + Duration::from_millis(20)), None, || {
                    (&server).read(&mut buffer)
                })
                .unwrap_err()
                .kind();
            let interrupted = fd
                .wait_io(Interest::Read, None, Some(&notify), || (&server).read(&mut buffer))
                .unwrap_err()
                .kind();
            let read = fd.wait_io(Interest::Read, None, None, || (&server).read(&mut buffer)).unwrap();
            drop(fd);
            (timed_out, interrupted, buffer[..read].to_vec())
        })
        .unwrap();
        std::thread::sleep(Duration::from_millis(60));
        interrupt.notify_one();
        std::thread::sleep(Duration::from_millis(20));
        client.write_all(b"hi").unwrap();
        let (timed_out, interrupted, read) = waiter.join().unwrap();
        assert_eq!(timed_out, std::io::ErrorKind::TimedOut);
        assert_eq!(interrupted, std::io::ErrorKind::Interrupted);
        assert_eq!(read, b"hi");
    }

    /// Goroutine code runs outside any tokio runtime, as on an OS thread:
    /// synchronous clients that refuse a nested runtime work there.
    #[test]
    fn a_goroutine_runs_outside_any_runtime_context() {
        let outside = spawn(STACK, || {
            let before = tokio::runtime::Handle::try_current().is_err();
            sleep(Duration::from_millis(1));
            before && tokio::runtime::Handle::try_current().is_err()
        })
        .unwrap();
        assert!(outside.join().unwrap());
    }

    /// Two goroutines on one worker each see their own goroutine-local
    /// value across a suspend; a plain thread sees its own.
    #[test]
    fn goroutine_locals_belong_to_their_goroutine() {
        crate::goroutine_local! {
            static NAME: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
            static DEPTH: Cell<u32> = const { Cell::new(0) };
        }
        let seen = spawn(STACK, || {
            let (go, mut gone) = tokio::sync::mpsc::channel::<()>(1);
            let other = spawn_local(STACK, move || {
                NAME.with(|name| *name.borrow_mut() = "other".to_owned());
                DEPTH.set(7);
                block_on(gone.recv());
                (NAME.with(|name| name.borrow().clone()), DEPTH.get())
            })
            .unwrap();
            NAME.with(|name| *name.borrow_mut() = "first".to_owned());
            yield_now();
            let mine = NAME.with(|name| name.borrow().clone());
            let depth = DEPTH.get();
            block_on(go.send(())).unwrap();
            (mine, depth, other.join().unwrap())
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(seen, ("first".to_owned(), 0, ("other".to_owned(), 7)));
        NAME.with(|name| assert!(name.borrow().is_empty()));
    }

    /// A goroutine that keeps computing lets a sibling on its worker run once
    /// its slice is spent.
    #[test]
    fn a_long_running_goroutine_is_preempted_at_its_preempt_points() {
        let sibling_ran_early = spawn(STACK, || {
            let ran = std::rc::Rc::new(Cell::new(false));
            let flag = std::rc::Rc::clone(&ran);
            let sibling = spawn_local(STACK, move || flag.set(true)).unwrap();
            let start = Instant::now();
            while !ran.get() && start.elapsed() < Duration::from_secs(2) {
                std::hint::black_box((0..1000).sum::<u64>());
                preempt_point();
            }
            sibling.join().unwrap();
            start.elapsed() < Duration::from_secs(1)
        })
        .unwrap()
        .join()
        .unwrap();
        assert!(sibling_ran_early);
    }

    /// On a goroutine, `maybe_grow` runs the callback in place while the
    /// goroutine's own stack has room (stacker alone would see the OS
    /// thread's bounds and grow a segment every time).
    #[test]
    fn maybe_grow_measures_a_goroutines_own_stack() {
        let (in_place, sp_ok) = spawn(1 << 20, || {
            let outer = 0_u8;
            let outer_sp = std::ptr::addr_of!(outer) as usize;
            let inner_sp = maybe_grow(64 * 1024, 1 << 20, || {
                let inner = 0_u8;
                std::ptr::addr_of!(inner) as usize
            });
            // In place: the callback's frame sits just below the caller's.
            (outer_sp.abs_diff(inner_sp) < 64 * 1024, inner_sp != 0)
        })
        .unwrap()
        .join()
        .unwrap();
        assert!(in_place && sp_ok);
    }

    /// Placement packs: eight goroutines waiting at once fill two workers of
    /// four, instead of waking eight.
    #[test]
    fn placement_packs_goroutines_onto_few_workers() {
        if gomaxprocs() < 2 {
            return;
        }
        let (release, released) = tokio::sync::watch::channel(false);
        let goroutines: Vec<_> = (0..8)
            .map(|_| {
                let mut released = released.clone();
                spawn(STACK, move || {
                    let worker = std::thread::current().name().map(str::to_owned);
                    block_on(released.wait_for(|go| *go)).unwrap();
                    worker
                })
                .unwrap()
            })
            .collect();
        std::thread::sleep(Duration::from_millis(50));
        release.send(true).unwrap();
        let workers: std::collections::BTreeSet<_> =
            goroutines.into_iter().map(|goroutine| goroutine.join().unwrap()).collect();
        assert_eq!(workers.len(), 2, "{workers:?}");
    }

    /// A goroutine that suspends inside a runtime it entered (a contended
    /// lock in a polled future) leaves that runtime while others run: guards
    /// never interleave across goroutines on one thread.
    #[test]
    fn entered_runtimes_follow_their_goroutine_across_suspends() {
        let store = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let other = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let (store, other) = (store.handle().clone(), other.handle().clone());
        let seen = spawn(STACK, move || {
            let (release, released) = tokio::sync::oneshot::channel::<()>();
            let inner = {
                let store = store.clone();
                spawn_local(STACK, move || {
                    block_on_in(&store, async {
                        // Suspends the goroutine while `store` is entered.
                        block_on(released).unwrap();
                        tokio::runtime::Handle::current().id()
                    })
                })
                .unwrap()
            };
            yield_now();
            // Another goroutine on the thread enters and leaves its own.
            let mine = block_on_in(&other, async { tokio::runtime::Handle::current().id() });
            let outside = tokio::runtime::Handle::try_current().is_err();
            release.send(()).unwrap();
            (inner.join().unwrap() == store.id(), mine == other.id(), outside)
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(seen, (true, true, true));
    }

    /// A goroutine's stack is its own: deep recursion within the reserved
    /// size works.
    #[test]
    fn a_goroutine_recurses_on_its_own_stack() {
        #[inline(never)]
        fn depth(n: u32) -> u32 {
            let pad = std::hint::black_box([0_u8; 512]);
            if n == 0 {
                u32::from(pad[0])
            } else {
                depth(n - 1) + 1
            }
        }
        assert_eq!(spawn(16 << 20, || depth(10_000)).unwrap().join().unwrap(), 10_000);
    }
}
