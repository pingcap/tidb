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
//! A goroutine is a stackful coroutine run as a task of its worker's tokio
//! current-thread runtime. Code in it is ordinary synchronous Rust;
//! [`block_on`] polls a future in place and, while the future is pending,
//! suspends the goroutine (the task returns pending) so the worker runs
//! others. Goroutines, their TiKV transports, timers and sockets are tasks
//! of one runtime, so waking one from another is a local queue push. Code
//! that would block the thread on a runtime (`Runtime::block_on`) goes
//! through [`GoBlockOn`] or [`block_on_in`] instead.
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
    resumed_at: Cell<u64>,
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
        task.running.resumed_at.set(nanotime());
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
        resumed_at: Cell::new(nanotime()),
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
    const TIME_SLICE_NS: u64 = 10_000_000;
    let running = running();
    if running.is_null() {
        return;
    }
    // SAFETY: the running goroutine's state outlives this call.
    if nanotime().saturating_sub(unsafe { (*running).resumed_at.get() }) >= TIME_SLICE_NS {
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

/// `Runtime::block_on` / `Handle::block_on` that a goroutine may call: on a
/// goroutine a multi-thread runtime's future is polled in place
/// ([`block_on_in`]), so the goroutine suspends instead of blocking its
/// worker; a current-thread runtime is driven by tokio's `block_on`, as off
/// a goroutine.
pub trait GoBlockOn {
    /// See the trait.
    fn go_block_on<F: Future>(&self, future: F) -> F::Output;
}

impl GoBlockOn for tokio::runtime::Runtime {
    fn go_block_on<F: Future>(&self, future: F) -> F::Output {
        if is_goroutine() && self.handle().runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
            block_on_in(self.handle(), future)
        } else {
            self.block_on(future)
        }
    }
}

impl GoBlockOn for tokio::runtime::Handle {
    fn go_block_on<F: Future>(&self, future: F) -> F::Output {
        if is_goroutine() && self.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
            block_on_in(self, future)
        } else {
            self.block_on(future)
        }
    }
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

/// One worker's state that spawners on other threads reach.
struct Shared {
    /// Goroutines started from other threads ([`spawn`]).
    jobs: tokio::sync::mpsc::UnboundedSender<(Job, usize)>,
    /// Live goroutines [`spawn`] placed here.
    placed: AtomicUsize,
    /// The share of the last ~10 ms the worker spent running goroutines, in
    /// thousandths.
    busy_permille: std::sync::atomic::AtomicU32,
    /// When `busy_permille` was last measured ([`clock_ms`]); an older
    /// measurement means the worker has been idle since.
    measured_at: std::sync::atomic::AtomicU64,
}

/// Go `nanotime`: a monotonic clock in nanoseconds, cheap enough to read on
/// every goroutine resume. On aarch64 it reads the generic timer's virtual
/// counter directly (~1 ns): `Instant::now` on macOS goes through
/// `clock_gettime_nsec_np` (~22 ns) and `mach_absolute_time` serializes the
/// pipeline first (`isb`, ~30 ns), which scheduler accounting does not need.
#[cfg(target_arch = "aarch64")]
pub fn nanotime() -> u64 {
    static FREQUENCY: OnceLock<u64> = OnceLock::new();
    let frequency = *FREQUENCY.get_or_init(|| {
        let frequency: u64;
        // SAFETY: CNTFRQ_EL0 is readable at EL0 on every aarch64 OS we run on.
        unsafe { std::arch::asm!("mrs {}, cntfrq_el0", out(reg) frequency, options(nomem, nostack)) };
        assert!(frequency != 0, "the generic timer reports no frequency");
        frequency
    });
    let ticks: u64;
    // SAFETY: CNTVCT_EL0 is readable at EL0 (macOS and Linux enable it).
    unsafe { std::arch::asm!("mrs {}, cntvct_el0", out(reg) ticks, options(nomem, nostack)) };
    // 128-bit so the product never overflows; the division is by a constant
    // the branch predictor and divider handle in a few cycles.
    u64::try_from(u128::from(ticks) * 1_000_000_000 / u128::from(frequency)).unwrap_or(u64::MAX)
}

/// Go `nanotime` ([`std::time::Instant`]-based off aarch64).
#[cfg(not(target_arch = "aarch64"))]
pub fn nanotime() -> u64 {
    static START: OnceLock<std::time::Instant> = OnceLock::new();
    u64::try_from(START.get_or_init(std::time::Instant::now).elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// Milliseconds since the workers started.
fn clock_ms() -> u64 {
    static START: OnceLock<std::time::Instant> = OnceLock::new();
    u64::try_from(START.get_or_init(std::time::Instant::now).elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// The worker thread's own state, for goroutines running on it.
struct Local {
    handle: tokio::runtime::Handle,
    shared: Arc<Shared>,
    /// Running time in the current measurement window, and its start.
    busy: Cell<(u64, u64)>,
}

thread_local! {
    static WORKER: std::cell::OnceCell<Local> = const { std::cell::OnceCell::new() };
}

/// The netpoller of the worker the calling goroutine runs on.
fn worker_handle() -> tokio::runtime::Handle {
    WORKER.with(|worker| worker.get().expect("goroutine worker").handle.clone())
}

/// A goroutine as a task of its worker's runtime: every poll counts toward
/// the worker's load.
struct Measured(Task);

impl Future for Measured {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        /// The load measurement window, in nanoseconds.
        const WINDOW_NS: u64 = 10_000_000;
        let polled = Pin::new(&mut self.0).poll(cx);
        // The poll stamped its start as the goroutine's resume time: one
        // clock read for each end of the poll.
        let started = self.0.running.resumed_at.get();
        let now = nanotime();
        WORKER.with(|worker| {
            let Some(local) = worker.get() else {
                return;
            };
            let (busy, from) = local.busy.get();
            let busy = busy + now.saturating_sub(started);
            let window = now.saturating_sub(from);
            if window >= WINDOW_NS {
                let permille = u128::from(busy) * 1000 / u128::from(window.max(1));
                local.shared.busy_permille.store(u32::try_from(permille.min(1000)).unwrap_or(1000), Ordering::Relaxed);
                local.shared.measured_at.store(clock_ms(), Ordering::Relaxed);
                local.busy.set((0, now));
            } else {
                local.busy.set((busy, from));
            }
        });
        polled
    }
}

/// Go's `schedule` loop for one worker: its goroutines are tasks of the
/// worker's current-thread runtime, so a hand-off between a goroutine and
/// the tasks it waits on (its TiKV transport, a timer, its socket) is a
/// local queue push, never a kernel wake.
/// Go `wakep`'s rule for one worker: a goroutine woken from another thread
/// costs that thread a kernel wake only when it has parked (Go wakes an idle
/// P, never a running one). tokio's current-thread runtime unparks its
/// driver on every remote wake of its root future, a kqueue/eventfd syscall
/// even while the thread is busy running goroutines; the worker's root
/// future is polled under this waker instead, which records the wake and
/// passes it to the runtime only while the worker is parked.
///
/// The worker publishes `parked` from its `before_park` hook and then
/// re-checks `pending`; a waker publishes `pending` and then checks
/// `parked`. Both are sequentially consistent, so at least one side sees
/// the other: the worker does not sleep through a wake (Go's `spinning`
/// and `npidle` handshake).
#[derive(Default)]
struct Parking {
    /// From the worker's `before_park` hook until its `after_unpark` hook.
    parked: AtomicBool,
    /// A goroutine was woken since the worker last polled them.
    pending: AtomicBool,
    /// The runtime's latest waker of the worker's root future.
    root: Mutex<Option<Waker>>,
}

impl Parking {
    /// The `before_park` hook, on the worker: a wake that arrived while the
    /// worker was running is passed on now, which on the worker's own
    /// thread only marks the root future woken, so the runtime polls it
    /// again instead of parking.
    fn before_park(&self) {
        self.parked.store(true, Ordering::SeqCst);
        if self.pending.load(Ordering::SeqCst) {
            self.wake_root();
        }
    }

    fn wake_root(&self) {
        if let Some(root) = self.root.lock().unwrap_or_else(std::sync::PoisonError::into_inner).as_ref() {
            root.wake_by_ref();
        }
    }

    /// The `after_unpark` hook.
    fn after_unpark(&self) {
        self.parked.store(false, Ordering::SeqCst);
    }
}

impl Wake for Parking {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if self.pending.swap(true, Ordering::SeqCst) {
            return;
        }
        if self.parked.load(Ordering::SeqCst) {
            self.wake_root();
        }
    }
}

/// A worker's root future under its [`Parking`] waker.
struct Parked<F> {
    future: Pin<Box<F>>,
    parking: Arc<Parking>,
    waker: Waker,
    /// The root waker last published to [`Parking::root`]: the worker
    /// compares against its own copy, so the shared slot, which wakers on
    /// other threads lock, is locked only when the waker changes.
    published: Option<Waker>,
}

impl<F: Future> Future for Parked<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        if !self.published.as_ref().is_some_and(|published| published.will_wake(cx.waker())) {
            let waker = cx.waker().clone();
            *self.parking.root.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(waker.clone());
            self.published = Some(waker);
        }
        // Cleared before polling: a wake from here on is seen by the next
        // `before_park`.
        self.parking.pending.store(false, Ordering::SeqCst);
        let this = &mut *self;
        this.future.as_mut().poll(&mut Context::from_waker(&this.waker))
    }
}

/// A current-thread runtime that wakes by [`Parking`]'s rule.
fn parked_runtime() -> (tokio::runtime::Runtime, Arc<Parking>) {
    let parking = Arc::new(Parking::default());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_park({
            let parking = Arc::clone(&parking);
            move || parking.before_park()
        })
        .on_thread_unpark({
            let parking = Arc::clone(&parking);
            move || parking.after_unpark()
        })
        .build()
        .expect("goroutine worker runtime");
    (runtime, parking)
}

/// Runs `future` with its spawned local tasks on `runtime`, under `parking`.
fn run_parked<F: Future>(runtime: &tokio::runtime::Runtime, parking: Arc<Parking>, future: F) -> F::Output {
    let local = tokio::task::LocalSet::new();
    let waker = Waker::from(Arc::clone(&parking));
    runtime.block_on(Parked { future: Box::pin(local.run_until(future)), parking, waker, published: None })
}

fn run_worker(shared: Arc<Shared>, mut jobs: tokio::sync::mpsc::UnboundedReceiver<(Job, usize)>) {
    let (runtime, parking) = parked_runtime();
    WORKER.with(|worker| {
        let _ = worker.set(Local {
            handle: runtime.handle().clone(),
            shared,
            busy: Cell::new((0, nanotime())),
        });
    });
    run_parked(&runtime, parking, async move {
        while let Some((job, stack_bytes)) = jobs.recv().await {
            match task(job, stack_bytes) {
                Ok(task) => drop(tokio::task::spawn_local(Measured(task))),
                Err(error) => eprintln!("goroutine stack: {error}"),
            }
        }
    });
}

/// A future a [`Dedicated`] thread runs.
pub type DedicatedJob = Pin<Box<dyn Future<Output = ()> + Send>>;

/// A thread of its own that runs futures as local tasks of a current-thread
/// runtime, woken by Go's `wakep` rule as a worker is ([`Parking`]). It
/// hosts a client's long-lived goroutines that hand work to each other
/// (a dispatcher and its connections): one thread keeps every hand-off a
/// local queue push, and keeping them off the goroutine workers means a
/// running goroutine never delays them.
pub struct Dedicated {
    jobs: tokio::sync::mpsc::UnboundedSender<DedicatedJob>,
}

impl Dedicated {
    /// Starts the thread, named `name`.
    pub fn start(name: &str) -> std::io::Result<Self> {
        let (jobs, mut receiver) = tokio::sync::mpsc::unbounded_channel::<DedicatedJob>();
        std::thread::Builder::new().name(name.to_owned()).spawn(move || {
            let (runtime, parking) = parked_runtime();
            run_parked(&runtime, parking, async move {
                while let Some(job) = receiver.recv().await {
                    drop(tokio::task::spawn_local(job));
                }
            });
        })?;
        Ok(Self { jobs })
    }

    /// Go `go f()` onto this thread.
    pub fn spawn(&self, job: DedicatedJob) {
        // The thread runs as long as the process: a send cannot fail.
        let _ = self.jobs.send(job);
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
                let (jobs, receiver) = tokio::sync::mpsc::unbounded_channel();
                let shared = Arc::new(Shared {
                    jobs,
                    placed: AtomicUsize::new(0),
                    busy_permille: std::sync::atomic::AtomicU32::new(0),
                    measured_at: std::sync::atomic::AtomicU64::new(0),
                });
                let worker = Arc::clone(&shared);
                std::thread::Builder::new()
                    .name(format!("goroutine-worker-{index}"))
                    .spawn(move || run_worker(worker, receiver))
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
    let now = clock_ms();
    let load = |shared: &Shared| {
        // No measurement for two windows: the worker ran nothing since.
        if now.saturating_sub(shared.measured_at.load(Ordering::Relaxed)) > 20 {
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
    shared
        .jobs
        .send((Box::new(job), stack_bytes))
        .map_err(|_| std::io::Error::other("goroutine worker stopped"))?;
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
    drop(tokio::task::spawn_local(Measured(task(job, stack_bytes)?)));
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

    /// Goroutine code runs inside its worker's runtime: what it wakes there
    /// (its transport, its timers) is a local hand-off.
    #[test]
    fn a_goroutine_runs_inside_its_workers_runtime() {
        let inside = spawn(STACK, || {
            let before = tokio::runtime::Handle::try_current().ok().map(|handle| handle.id());
            sleep(Duration::from_millis(1));
            let after = tokio::runtime::Handle::try_current().ok().map(|handle| handle.id());
            before.is_some() && before == after && before == Some(worker_handle().id())
        })
        .unwrap();
        assert!(inside.join().unwrap());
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
            let outside = tokio::runtime::Handle::current().id() == worker_handle().id();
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

    /// Go `wakep`: a wake from another thread reaches the worker's runtime
    /// (its driver unpark, a syscall) only while the worker is parked; a
    /// wake that lands while it runs is picked up when it next parks.
    #[test]
    fn a_worker_is_woken_through_its_runtime_only_while_parked() {
        struct Count(AtomicUsize);
        impl Wake for Count {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let root = Arc::new(Count(AtomicUsize::new(0)));
        let parking = Arc::new(Parking::default());
        *parking.root.lock().unwrap() = Some(Waker::from(Arc::clone(&root)));
        let waker = Waker::from(Arc::clone(&parking));
        let roots = || root.0.load(Ordering::SeqCst);

        // Running: recorded, not passed on, once however many wakes.
        waker.wake_by_ref();
        waker.wake_by_ref();
        assert_eq!(roots(), 0);
        // About to park with a wake pending: passed on, so it does not sleep.
        parking.before_park();
        assert_eq!(roots(), 1);
        parking.after_unpark();

        // Polled (pending cleared), then parked: the next wake goes through.
        parking.pending.store(false, Ordering::SeqCst);
        parking.before_park();
        assert_eq!(roots(), 1);
        waker.wake_by_ref();
        assert_eq!(roots(), 2);
        parking.after_unpark();
    }

    /// No wake is lost between a goroutine and a thread outside the
    /// runtime, which wakes it while its worker is running, parking or
    /// parked.
    #[test]
    fn cross_thread_wakes_of_a_goroutine_are_never_lost() {
        const ROUNDS: u64 = 100_000;
        let (ping, mut pings) = tokio::sync::mpsc::channel::<u64>(1);
        let (pong, pongs) = std::sync::mpsc::sync_channel::<u64>(1);
        let echo = spawn(STACK, move || {
            while let Some(value) = block_on(pings.recv()) {
                pong.send(value + 1).unwrap();
            }
        })
        .unwrap();
        let started = Instant::now();
        for round in 0..ROUNDS {
            ping.blocking_send(round).unwrap();
            assert_eq!(pongs.recv_timeout(Duration::from_secs(10)).unwrap(), round + 1);
        }
        drop(ping);
        echo.join().unwrap();
        eprintln!("{ROUNDS} round trips in {:?}", started.elapsed());
    }
}
