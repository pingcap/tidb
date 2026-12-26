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
//! A goroutine is a stackful coroutine. [`block_on`] polls a future on its
//! stack, suspending the goroutine while pending. Workers run those stacks
//! and stealable Send futures directly. Any idle worker can wait in the
//! shared netpoller. Tokio is available for background clients through
//! [`background_runtime`] and [`GoBlockOn`].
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
use std::cell::{Cell, RefCell};
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::panic::Location;
use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU16, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering};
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
    /// The worker it runs on ([`preempt_point`] reads its preempt flag).
    shared: Arc<Shared>,
    /// Test builds: the goroutine's allocation counts, swapped in while it
    /// runs ([`Task::resume`]).
    #[cfg(feature = "count-allocations")]
    allocation_counts: Cell<(u64, u64)>,
    /// Test builds: the goroutine's lock count, swapped in while it runs.
    #[cfg(feature = "lock-count")]
    lock_count: Cell<u64>,
    /// Its scheduler entry ([`set_priority`]); set once the entry exists.
    g: Cell<*const G>,
    /// [`yield_now`] asked to run again after the others (Go `Gosched`).
    yielded: Cell<bool>,
    /// The goroutine stack's lowest and highest usable addresses
    /// ([`maybe_grow`]).
    stack: (usize, usize),
    /// The runtimes the goroutine has entered ([`block_on_in`]), innermost
    /// last. The thread is in exactly these whenever the goroutine runs
    /// ([`reconcile_entered`] before each resume), and stays in them after
    /// it suspends: the next goroutine in the same runtimes (most of a
    /// worker's: statements wait in the store runtime) resumes with no exit
    /// and re-entry, and one in other runtimes adjusts the thread first.
    entered: std::cell::RefCell<Vec<Entered>>,
    /// The goroutine's channel waiter between its waits (Go's `sudog` that a
    /// `g` reuses), already holding the goroutine's waker. Emptied when the
    /// goroutine ends (the waker holds its scheduler entry).
    waiter: Cell<Option<Arc<crate::chan::Waiter>>>,
}

/// One runtime a goroutine entered.
struct Entered {
    handle: &'static tokio::runtime::Handle,
    id: tokio::runtime::Id,
}

/// `handle`'s runtime's handle, kept for the process (one per runtime): the
/// goroutine and thread records of the runtimes they are in borrow it, where
/// a clone per wait counted the runtime's handle, which every worker shares.
fn static_handle(handle: &tokio::runtime::Handle) -> &'static tokio::runtime::Handle {
    thread_local! {
        static SEEN: std::cell::RefCell<Vec<(tokio::runtime::Id, &'static tokio::runtime::Handle)>> =
            const { std::cell::RefCell::new(Vec::new()) };
    }
    static KEPT: std::sync::Mutex<Vec<(tokio::runtime::Id, &'static tokio::runtime::Handle)>> =
        std::sync::Mutex::new(Vec::new());
    let id = handle.id();
    let seen = SEEN.try_with(|seen| seen.borrow().iter().find(|(seen, _)| *seen == id).map(|(_, kept)| *kept));
    if let Ok(Some(kept)) = seen {
        return kept;
    }
    let kept = {
        let mut kept = KEPT.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        match kept.iter().find(|(kept, _)| *kept == id) {
            Some((_, handle)) => *handle,
            None => {
                let leaked: &'static tokio::runtime::Handle = Box::leak(Box::new(handle.clone()));
                kept.push((id, leaked));
                leaked
            }
        }
    };
    let _ = SEEN.try_with(|seen| seen.borrow_mut().push((id, kept)));
    kept
}

/// One runtime the thread is in on a goroutine's behalf.
struct ThreadEntered {
    /// Borrows the runtime's kept handle ([`static_handle`]).
    _guard: tokio::runtime::EnterGuard<'static>,
    id: tokio::runtime::Id,
}

/// The runtimes a worker thread is in for its goroutines, innermost last.
/// Tokio's guards nest, so they leave innermost first, at thread exit too.
///
#[derive(Default)]
struct ThreadEnteredStack {
    entered: Vec<ThreadEntered>,
}

impl ThreadEnteredStack {
    fn leave_innermost(&mut self) {
        drop(self.entered.pop());
    }
}

impl Drop for ThreadEnteredStack {
    fn drop(&mut self) {
        while !self.entered.is_empty() {
            self.leave_innermost();
        }
    }
}

/// Runtime entries made for goroutines (tests count the re-entries saved).
#[cfg(test)]
static RUNTIME_ENTERS: AtomicU64 = AtomicU64::new(0);

thread_local! {
    static THREAD_ENTERED: std::cell::RefCell<ThreadEnteredStack> = std::cell::RefCell::new(ThreadEnteredStack::default());
    /// `THREAD_ENTERED`'s length as [`reconcile_entered`] last left it (the
    /// stack changes nowhere else until the thread exits).
    static THREAD_ENTERED_LEN: Cell<usize> = const { Cell::new(0) };
    /// `THREAD_ENTERED`'s bottom runtime id when length is non-zero, so a
    /// steady-state single-runtime resume skips borrowing the stack `RefCell`.
    static THREAD_ENTERED_FIRST_ID: Cell<Option<tokio::runtime::Id>> = const { Cell::new(None) };
}

/// Puts the thread in exactly the runtimes `wanted` names, outermost first:
/// it leaves those past their common prefix, innermost first, and enters the
/// rest.
fn reconcile_entered(wanted: &[Entered]) {
    let len = THREAD_ENTERED_LEN.get();
    // The common resumes: neither the goroutine nor the thread is in any
    // runtime, or both are already in the same single runtime. One `const`
    // thread-local read skips the stack's lazily initialized `RefCell`.
    if wanted.is_empty() && len == 0 {
        return;
    }
    if wanted.len() == 1 && len == 1 && THREAD_ENTERED_FIRST_ID.get() == Some(wanted[0].id) {
        return;
    }
    reconcile_entered_slow(wanted);
}

fn reconcile_entered_slow(wanted: &[Entered]) {
    THREAD_ENTERED.with(|thread| {
        let thread = &mut *thread.borrow_mut();
        let common =
            thread.entered.iter().zip(wanted).take_while(|(entered, wanted)| entered.id == wanted.id).count();
        while thread.entered.len() > common {
            thread.leave_innermost();
        }
        for runtime in &wanted[common..] {
            let guard = runtime.handle.enter();
            #[cfg(test)]
            RUNTIME_ENTERS.fetch_add(1, Ordering::Relaxed);
            thread.entered.push(ThreadEntered { _guard: guard, id: runtime.id });
        }
        THREAD_ENTERED_LEN.set(thread.entered.len());
        THREAD_ENTERED_FIRST_ID.set(thread.entered.first().map(|e| e.id));
    });
}

fn leave_single_entered() {
    THREAD_ENTERED.with(|thread| {
        let thread = &mut *thread.borrow_mut();
        thread.leave_innermost();
        THREAD_ENTERED_LEN.set(thread.entered.len());
        THREAD_ENTERED_FIRST_ID.set(thread.entered.first().map(|e| e.id));
    });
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
            // Index `index` belongs to this `GoroutineLocal<T>` alone, so the
            // slot holds a `T`: no `type_id` call per lookup.
            debug_assert!(slot.is::<T>(), "goroutine local type");
            // SAFETY: only this `GoroutineLocal<T>` fills the slot at
            // `index`, with a `T` (the debug assertion checks it).
            unsafe { &*(&**slot as *const dyn std::any::Any).cast::<T>() }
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
    /// The size the stack was asked for, its [`STACK_CACHE`] class.
    stack_bytes: usize,
    running: Box<Running>,
    /// Where the goroutine was started, for sysmon's reports.
    spawned_at: &'static Location<'static>,
}

impl Task {
    /// One poll of the goroutine (Go `execute`) for tenant `tenant`, which
    /// the caller started at `started` ([`crate::tenant::Ledger::mark`]);
    /// answers when it ended too. `current` is the worker's [`RUNNING`]
    /// cell, read once by the caller for many polls.
    fn resume(
        &mut self,
        cx: &mut Context<'_>,
        current: &Cell<*const Running>,
        tenant: u16,
        started: u64,
    ) -> (Poll<()>, u64) {
        let task = self;
        task.running.cx.set(std::ptr::from_mut(cx).cast());
        // Go `p.schedtick`: odd while this poll runs (Go `execute` /
        // `sysmon` / `retake`). It also brackets the poll's start and tenant
        // for sysmon's read of the tenant ledger (a sequence lock).
        let shared = &*task.running.shared;
        let tick = shared.schedtick.load(Ordering::Relaxed);
        shared.preempt.store(false, Ordering::Relaxed);
        shared.running_at.store(std::ptr::from_ref(task.spawned_at).cast_mut(), Ordering::Relaxed);
        shared.ledger.poll_started.store(started, Ordering::Relaxed);
        shared.ledger.poll_tenant.store(tenant, Ordering::Relaxed);
        #[cfg(test)]
        reference::start();
        shared.schedtick.store(tick + 1, Ordering::Release);
        let previous = current.replace(&*task.running);
        reconcile_entered(&task.running.entered.borrow());
        #[cfg(feature = "count-allocations")]
        let worker_counts = tidb_jemalloc::exchange_thread_counts(task.running.allocation_counts.get());
        #[cfg(feature = "lock-count")]
        let worker_locks = crate::golock::count::exchange_thread_locks(task.running.lock_count.get());
        let resumed = task.coroutine.resume(());
        #[cfg(feature = "lock-count")]
        task.running.lock_count.set(crate::golock::count::exchange_thread_locks(worker_locks));
        #[cfg(feature = "count-allocations")]
        task.running.allocation_counts.set(tidb_jemalloc::exchange_thread_counts(worker_counts));
        current.set(previous);
        task.running.cx.set(std::ptr::null_mut());
        // The poll's time to its tenant ([`set_tenant`] may have moved both
        // within the poll, and stepped the tick). The tick is even first: a
        // ledger value that includes this poll is never read as still
        // running.
        let ended = nanotime();
        let tenant = shared.ledger.poll_tenant.load(Ordering::Relaxed);
        #[cfg(test)]
        reference::end(crate::tenant::index(tenant));
        let used = shared.ledger.poll_cost(ended, || shared.thread_cpu());
        shared.schedtick.store(shared.schedtick.load(Ordering::Relaxed) + 1, Ordering::Release);
        shared.ledger.add(tenant, used);
        let polled = match resumed {
            CoroutineResult::Yield(()) => Poll::Pending,
            CoroutineResult::Return(()) => Poll::Ready(()),
        };
        (polled, ended)
    }
}

/// Finished goroutines' stacks a worker keeps for its next ones, at most
/// this many.
const STACK_CACHE_MAX: usize = 32;

thread_local! {
    /// Go's per-P stack cache (`mcache.stackcache`): a finished goroutine's
    /// stack goes back to its worker, and the next goroutine of the same
    /// size started there takes it instead of mapping, protecting and later
    /// unmapping a new one (three system calls and the faults on its pages).
    ///
    /// Each stack keeps the goroutine state box that ran on it (Go's `gfree`
    /// list reuses the `g` with its stack), emptied, so a start reuses both.
    static STACK_CACHE: std::cell::RefCell<Vec<(usize, DefaultStack, Box<Running>)>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Stacks mapped so far (the misses of the stack cache and the pool).
static STACKS_MAPPED: AtomicU64 = AtomicU64::new(0);

/// How many stacks move between a worker's cache and [`STACK_POOL`] at once
/// (Go `stackcacherefill` / `stackcacherelease` move half a cache).
const STACK_POOL_BATCH: usize = STACK_CACHE_MAX / 2;

/// Go's global stack pool (`stackpool`): the stacks a worker's full cache
/// gave up, for any worker whose cache has none of a size. Goroutines end in
/// bursts (one batch response completes a dozen requests' helpers) and start
/// in bursts; without the pool each burst unmapped the stacks the next one
/// mapped again, and every new stack faults in each page its goroutine
/// touches (18 page faults per sysbench write transaction, 88% of them in
/// client helper goroutines).
///
/// Go frees pooled stacks at a GC cycle; here sysmon unmaps the ones that
/// went unused for a whole [`STACK_POOL_TRIM_TICKS`] period.
struct StackPool {
    /// Per stack size: the pooled stacks, and the fewest there were since
    /// the last trim (that many were never needed in the period).
    classes: Vec<(usize, Vec<(DefaultStack, Box<Running>)>, usize)>,
}

// SAFETY: a pooled stack is unused memory, and the state box with it was
// emptied when its goroutine ended (no context, yielder, goroutine, locals,
// runtime entries or waiter: `cache_stack`); the worker that takes the pair
// makes the box its own (`Running::shared`) before a goroutine uses it.
unsafe impl Send for StackPool {}

static STACK_POOL: Mutex<StackPool> = Mutex::new(StackPool { classes: Vec::new() });

/// Sysmon trims [`STACK_POOL`] every this many of its periods (10 s).
const STACK_POOL_TRIM_TICKS: u64 = 1000;

/// A stack for a goroutine of `stack_bytes`, with the emptied state box of
/// the goroutine that last ran on it: a cached pair, else pooled ones (which
/// refill the cache), else a new map.
fn take_stack(stack_bytes: usize) -> std::io::Result<(DefaultStack, Option<Box<Running>>)> {
    let cached = STACK_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        let position = cache.iter().rposition(|(size, ..)| *size == stack_bytes)?;
        let (_, stack, running) = cache.swap_remove(position);
        Some((stack, running))
    });
    if let Some((stack, running)) = cached {
        return Ok((stack, Some(running)));
    }
    let mut pooled = {
        let mut pool = STACK_POOL.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        match pool.classes.iter_mut().find(|(size, ..)| *size == stack_bytes) {
            Some((_, stacks, low)) => {
                let keep = stacks.len().saturating_sub(STACK_POOL_BATCH);
                let taken = stacks.split_off(keep);
                *low = (*low).min(keep);
                taken
            }
            None => Vec::new(),
        }
    };
    let Some((stack, mut running)) = pooled.pop() else {
        STACKS_MAPPED.fetch_add(1, Ordering::Relaxed);
        return Ok((DefaultStack::new(stack_bytes)?, None));
    };
    // The boxes are this worker's from here on.
    WORKER.with(|worker| {
        let shared = &worker.get().expect("a goroutine starts on its worker").shared;
        running.shared = Arc::clone(shared);
        STACK_CACHE.with(|cache| {
            cache.borrow_mut().extend(pooled.into_iter().map(|(stack, mut running)| {
                running.shared = Arc::clone(shared);
                (stack_bytes, stack, running)
            }));
        });
    });
    Ok((stack, Some(running)))
}

/// Go's stack freeing at a GC cycle: unmaps the pooled stacks that went
/// unused since the last call. Returns how many.
fn trim_stack_pool() -> usize {
    let unused: Vec<_> = {
        let mut pool = STACK_POOL.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        pool.classes
            .iter_mut()
            .flat_map(|(_, stacks, low)| {
                let unused: Vec<_> = stacks.drain(..(*low).min(stacks.len())).collect();
                *low = stacks.len();
                unused
            })
            .collect()
    };
    // Unmapped outside the lock.
    unused.len()
}

/// Keeps a finished goroutine's stack, and its emptied state box, for the
/// next one on this worker.
fn cache_stack(task: Task) {
    let Task { coroutine, stack_bytes, running, .. } = task;
    if !coroutine.done() {
        return;
    }
    let stack = coroutine.into_stack();
    // The goroutine's locals and runtime entries end with it, as when the
    // box itself was dropped here; the vectors keep their capacity.
    let locals = std::mem::take(&mut *running.locals.borrow_mut());
    drop(locals);
    let entered = std::mem::take(&mut *running.entered.borrow_mut());
    drop(entered);
    drop(running.waiter.take());
    // Full, the oldest stacks go to the pool: the cache follows the sizes in
    // use now (a burst of one size must not leave the next size mapping
    // afresh), and the next burst of theirs finds them there.
    let released: Vec<_> = STACK_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        let released =
            if cache.len() >= STACK_CACHE_MAX { cache.drain(..STACK_POOL_BATCH).collect() } else { Vec::new() };
        cache.push((stack_bytes, stack, running));
        released
    });
    if released.is_empty() {
        return;
    }
    let mut pool = STACK_POOL.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    for (size, stack, running) in released {
        match pool.classes.iter_mut().find(|(class, ..)| *class == size) {
            Some((_, stacks, _)) => stacks.push((stack, running)),
            None => pool.classes.push((size, vec![(stack, running)], 0)),
        }
    }
}

fn task(job: impl FnOnce() + 'static, stack_bytes: usize, spawned_at: &'static Location<'static>) -> std::io::Result<Task> {
    use corosensei::stack::Stack;
    let (stack, cached) = take_stack(stack_bytes)?;
    let bounds = (stack.limit().get(), stack.base().get());
    let running = match cached {
        // A cached box is this worker's (the cache is per thread), emptied
        // when its goroutine ended.
        Some(mut running) => {
            running.cx.set(std::ptr::null_mut());
            running.yielder.set(std::ptr::null());
            running.g.set(std::ptr::null());
            running.yielded.set(false);
            running.stack = bounds;
            debug_assert!(running.locals.borrow().is_empty() && running.entered.borrow().is_empty());
            debug_assert!({
                let waiter = running.waiter.take();
                let empty = waiter.is_none();
                running.waiter.set(waiter);
                empty
            });
            running
        }
        None => Box::new(Running {
            cx: Cell::new(std::ptr::null_mut()),
            yielder: Cell::new(std::ptr::null()),
            locals: std::cell::RefCell::new(Vec::new()),
            shared: WORKER.with(|worker| Arc::clone(&worker.get().expect("a goroutine starts on its worker").shared)),
            #[cfg(feature = "count-allocations")]
            allocation_counts: Cell::new((0, 0)),
            #[cfg(feature = "lock-count")]
            lock_count: Cell::new(0),
            g: Cell::new(std::ptr::null()),
            yielded: Cell::new(false),
            stack: bounds,
            entered: std::cell::RefCell::new(Vec::new()),
            waiter: Cell::new(None),
        }),
    };
    let slot: *const Running = &*running;
    let coroutine = Coroutine::with_stack(stack, move |yielder: &Yielder<(), ()>, ()| {
        // SAFETY: `slot` points into the box the task owns for as long as
        // the coroutine exists; the box never moves.
        unsafe { (*slot).yielder.set(yielder) };
        job();
    });
    Ok(Task { coroutine, stack_bytes, running, spawned_at })
}

/// A `Handle::enter` guard belongs to the thread: held across a suspend, it
/// puts the worker's other goroutines in its runtime, and the first of them to
/// enter one of its own makes the guards leave out of order, which ends the
/// worker thread and strands every goroutine pinned to it. The suspending
/// goroutine is the one to blame, so test builds stop it here;
/// [`enter`]'s guard is the one a goroutine may keep.
#[cfg(debug_assertions)]
fn assert_no_runtime_guard_held() {
    let own = THREAD_ENTERED.with(|thread| thread.borrow().entered.last().map(|entered| entered.id));
    let current = tokio::runtime::Handle::try_current().ok().map(|handle| handle.id());
    assert!(
        current == own || std::thread::panicking(),
        "a goroutine suspends holding a tokio runtime guard (runtime {current:?}, its own {own:?})\n{}",
        std::backtrace::Backtrace::force_capture()
    );
}

/// [`suspend`] for the goroutine whose state is `running`: a goroutine never
/// leaves its worker thread, so its state pointer stays valid across the
/// switch and the caller need not read the thread-local again (a function
/// call per read on macOS).
fn suspend_running(running: *const Running) {
    #[cfg(debug_assertions)]
    assert_no_runtime_guard_held();
    debug_assert!(!running.is_null());
    // The runtimes it entered stay entered (see `Running::entered`).
    // SAFETY: a goroutine is running on this thread, so its yielder is live.
    unsafe { (*(*running).yielder.get()).suspend(()) };
}

/// Waits for `future`: on a goroutine it is polled in place and the
/// goroutine suspends while it is pending; on a plain thread the thread
/// parks.
#[track_caller]
pub fn block_on<F: Future>(future: F) -> F::Output {
    block_on_at(Location::caller(), future)
}

/// [`block_on`] whose suspended time the block profile charges to `site`.
pub(crate) fn block_on_at<F: Future>(site: &'static Location<'static>, future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let running = running();
    if running.is_null() {
        return park_on(future);
    }
    let mut suspended_at = None;
    loop {
        // SAFETY: the context is valid while this goroutine is resumed (each
        // poll of its task sets it afresh).
        let cx = unsafe { &mut *(*running).cx.get() };
        if let Poll::Ready(output) = future.as_mut().poll(cx) {
            if let Some(started) = suspended_at {
                crate::block_profile::record(site, started);
            }
            return output;
        }
        if suspended_at.is_none() && crate::block_profile::on() {
            suspended_at = Some(nanotime());
        }
        suspend_running(running);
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
        return block_on(async {
            tokio::select! {
                biased;
                output = future => Some(output),
                () = WorkerSleep::until(deadline) => None,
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

/// Go's `time.NewTimer(wait).C`. The first poll picks a worker's timer
/// queue. A transport future may subsequently move or be cancelled elsewhere.
pub fn sleep_on_worker(wait: std::time::Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(WorkerSleep::new(wait))
}

use timer_heap::{TimerHeap, TimerKey};

#[derive(Default)]
struct Timers {
    queue: parking_lot::Mutex<TimerHeap>,
    // Zero for the empty queue. A scheduler turn usually needs just this load.
    first: AtomicU64,
    /// Tells apart timers of one queue that share a deadline. Per queue, not
    /// global: every request's timeout registers a timer, and one counter
    /// for all workers was a line they all wrote.
    next: AtomicU64,
}

impl Timers {
    fn update(&self, queue: &TimerHeap) {
        self.first.store(queue.first_deadline().unwrap_or(0), Ordering::Release);
    }

    fn remaining(&self) -> Option<std::time::Duration> {
        let first = self.first.load(Ordering::Acquire);
        (first != 0).then(|| std::time::Duration::from_nanos(first.saturating_sub(nanotime())))
    }

    /// Wakes the due timers. `recent` is a clock reading taken just now
    /// (0 for none): a worker turn passes the one it read after the
    /// goroutine it ran, instead of reading the clock again (Go's
    /// `checkTimers` takes one `now` for the turn too).
    fn fire(&self, recent: u64) {
        if self.first.load(Ordering::Acquire) == 0 {
            return;
        }
        let now = if recent != 0 { recent } else { nanotime() };
        loop {
            let first = self.first.load(Ordering::Acquire);
            if first == 0 || first > now {
                return;
            }
            let mut queue = self.queue.lock();
            let Some(waker) = queue.pop_due(now) else {
                return;
            };
            self.update(&queue);
            drop(queue);
            waker.wake();
        }
    }
}

/// A cancellable scheduler timer for I/O drivers.
pub struct WorkerSleep {
    deadline: u64,
    /// The queue holding this timer. The workers' timer queues live for the
    /// process (`workers()` is never torn down), so a registration borrows
    /// one: no reference count to write and drop per timer.
    registration: Option<(&'static Timers, TimerKey)>,
}

impl WorkerSleep {
    /// Expire after the given duration.
    pub fn new(wait: std::time::Duration) -> Self {
        let nanos = u64::try_from(wait.as_nanos()).unwrap_or(u64::MAX);
        Self { deadline: nanotime().saturating_add(nanos), registration: None }
    }

    /// Expire at `at` (at once when it has passed).
    pub fn until(at: std::time::Instant) -> Self {
        Self::new(at.saturating_duration_since(std::time::Instant::now()))
    }
}

impl Future for WorkerSleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if nanotime() >= self.deadline {
            return Poll::Ready(());
        }
        if let Some((timers, key)) = &self.registration {
            let mut queue = timers.queue.lock();
            let Some(waker) = queue.get_mut(*key) else { return Poll::Ready(()) };
            if !waker.will_wake(cx.waker()) {
                let old = std::mem::replace(waker, cx.waker().clone());
                drop(queue);
                drop(old);
            }
        } else {
            let index = WORKER.with(|w| w.get().map(|w| w.shared.index));
            let owner: &'static Arc<Shared> = &workers().shared[index.unwrap_or(0)];
            let timers: &'static Timers = &owner.timers;
            let seq = timers.next.fetch_add(1, Ordering::Relaxed);
            let mut queue = timers.queue.lock();
            let key = queue.insert(self.deadline, seq, cx.waker().clone());
            timers.update(&queue);
            drop(queue);
            self.registration = Some((timers, key));
            if index.is_none() {
                owner.wake_worker();
            }
        }
        Poll::Pending
    }
}

impl Drop for WorkerSleep {
    fn drop(&mut self) {
        if let Some((timers, key)) = self.registration.take() {
            let mut queue = timers.queue.lock();
            let removed = queue.remove(key);
            timers.update(&queue);
            drop(queue);
            drop(removed);
        }
    }
}

/// Go `runtime.Gosched`: lets the worker run other goroutines.
pub fn yield_now() {
    let running = running();
    if running.is_null() {
        std::thread::yield_now();
        return;
    }
    // Go `goschedImpl`: back on the run queue behind the others, with no
    // wake (the scheduler sees the flag).
    // SAFETY: the running goroutine's state outlives this call.
    unsafe { (*running).yielded.set(true) };
    suspend_running(running);
}

/// Go's preemption of a goroutine that runs past its time slice (10 ms,
/// `forcePreemptNS`): a goroutine that has run that long since it was last
/// resumed yields, so the others on its worker (and the netpoller)
/// run. Called at operator boundaries; free off a goroutine.
pub fn preempt_point() {
    let running = running();
    if running.is_null() {
        return;
    }
    // SAFETY: the running goroutine's state outlives this call. Sysmon set
    // the flag: this poll has run past its slice.
    let shared = unsafe { &(*running).shared };
    if shared.preempt.load(Ordering::Relaxed) {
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

/// The deepest stack `f` used, in bytes below this call: the measurement
/// behind the per-statement stack budgets (`tidb-session`'s
/// `statements_stay_within_their_budgets`).
///
/// Go passes pointers and its frames are small; here a function's frame
/// holds every by-value temporary of every branch the compiler inlined into
/// it (128-byte errors, 600-byte requests, whole inner futures), and one KV
/// request once walked ~145 KB of stack. Nothing else shows that: the
/// allocation budgets pass, and a profile spreads the cost over copies,
/// cache misses and page faults.
///
/// The unused stack below the caller is painted, `f` runs, and the lowest
/// repainted word is where it reached. On a goroutine the bounds are its own
/// stack's; elsewhere the thread's. At most `STACK_PAINT_MAX` bytes are
/// painted, so a deeper use reports that much.
pub fn stack_used_by<R>(f: impl FnOnce() -> R) -> (R, usize) {
    let (result, used, _) = stack_reached_by(f);
    (result, used)
}

/// [`stack_used_by`] with the lowest address `f` wrote: a debugger that
/// watches it stops at the deepest point, where it reads the frames of that
/// chain (`rust/scripts/stack-chain.sh`).
#[inline(never)]
pub fn stack_reached_by<R>(f: impl FnOnce() -> R) -> (R, usize, usize) {
    const PATTERN: u64 = 0xA5C3_5A3C_A5C3_5A3C;
    const WORD: usize = std::mem::size_of::<u64>();
    // Below this frame and the red zone, and clear of the guard page.
    const SKIP: usize = 1024;
    const GUARD: usize = 64 * 1024;
    const STACK_PAINT_MAX: usize = 16 << 20;
    let marker = 0_u8;
    let sp = std::ptr::addr_of!(marker) as usize;
    let running = running();
    let remaining = if running.is_null() {
        stacker::remaining_stack().unwrap_or(0)
    } else {
        // SAFETY: the running goroutine's state outlives this call.
        let (limit, base) = unsafe { (*running).stack };
        if sp > limit && sp <= base { sp - limit } else { stacker::remaining_stack().unwrap_or(0) }
    };
    let top = (sp - SKIP) & !(WORD - 1);
    let window = remaining.saturating_sub(SKIP + GUARD).min(STACK_PAINT_MAX) & !(WORD - 1);
    if window == 0 {
        return (f(), 0, top);
    }
    let low = top - window;
    // Downwards, as the stack grows: a thread stack the OS extends on demand
    // is extended page by page.
    let mut at = top;
    while at > low {
        at -= WORD;
        // SAFETY: [low, top) is this stack's unused part: below this frame,
        // above its guard; nothing live is there, and whatever runs later
        // writes before it reads.
        unsafe { std::ptr::write_volatile(at as *mut u64, PATTERN) };
    }
    let result = std::hint::black_box(f());
    let mut reached = low;
    // SAFETY: as above; `f` returned, so the range is unused again.
    while reached < top && unsafe { std::ptr::read_volatile(reached as *const u64) } == PATTERN {
        reached += WORD;
    }
    (result, top - reached, reached)
}

/// Go `time.Sleep`.
#[track_caller]
pub fn sleep(duration: std::time::Duration) {
    if is_goroutine() {
        block_on(WorkerSleep::new(duration));
    } else {
        std::thread::sleep(duration);
    }
}

/// A runtime the running goroutine is in until this drops (unwinding
/// included). The thread is in it only while the goroutine runs.
struct Entry(*const Running);

impl Entry {
    fn new(running: *const Running, handle: &tokio::runtime::Handle) -> Self {
        // SAFETY: `running` is the goroutine running on this thread.
        let entered = unsafe { &(*running).entered };
        entered.borrow_mut().push(Entered { handle: static_handle(handle), id: handle.id() });
        reconcile_entered(&entered.borrow());
        Self(running)
    }
}

impl Drop for Entry {
    fn drop(&mut self) {
        // SAFETY: the goroutine that entered is the one running.
        let entered = unsafe { &(*self.0).entered };
        let remaining = {
            let mut guard = entered.borrow_mut();
            drop(guard.pop());
            guard.len()
        };
        if remaining == 0 && THREAD_ENTERED_LEN.get() == 1 {
            leave_single_entered();
        } else {
            reconcile_entered(&entered.borrow());
        }
    }
}

/// See [`enter`].
#[must_use]
pub struct EnterGuard<'a>(#[expect(dead_code, reason = "held for its drop")] EnterGuardKind<'a>);

#[expect(dead_code, reason = "held for its drop")]
enum EnterGuardKind<'a> {
    Goroutine(Entry),
    Thread(tokio::runtime::EnterGuard<'a>),
}

/// `Handle::enter` that a goroutine may call. Tokio's guard belongs to the
/// thread, so a goroutine that parked under one (on a contended lock, say)
/// would leave its worker's other goroutines in the runtime; this one belongs
/// to the goroutine and is out of the way while another runs.
pub fn enter(handle: &tokio::runtime::Handle) -> EnterGuard<'_> {
    let running = running();
    EnterGuard(if running.is_null() {
        EnterGuardKind::Thread(handle.enter())
    } else {
        EnterGuardKind::Goroutine(Entry::new(running, handle))
    })
}

/// Waits for `future` as [`block_on`] does, entering `handle`'s runtime
/// while it is polled: the tasks and timers it creates belong to that
/// (shared) runtime, not to the goroutine's worker. The guard never spans a
/// suspend, so other goroutines on the worker are unaffected.
#[track_caller]
pub fn block_on_in<F: Future>(handle: &tokio::runtime::Handle, future: F) -> F::Output {
    let site = Location::caller();
    let running = running();
    if running.is_null() {
        let mut future = std::pin::pin!(future);
        return block_on(std::future::poll_fn(|cx| {
            let _entered = handle.enter();
            future.as_mut().poll(cx)
        }));
    }
    // Already inside this runtime (the innermost one this goroutine entered,
    // and the thread's current one): a nested wait, such as a client's
    // blocking bridge under a caller that entered the store runtime, needs
    // no second entry, which every resume would enter again.
    let id = handle.id();
    // SAFETY: a goroutine is running on this thread.
    let innermost = unsafe { (*running).entered.borrow().last().map(|runtime| runtime.id) };
    if innermost == Some(id) && tokio::runtime::Handle::try_current().is_ok_and(|current| current.id() == id) {
        return block_on_at(site, future);
    }
    let _entry = Entry::new(running, handle);
    block_on_at(site, future)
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

mod config;
mod netpoll;
mod timer_heap;

pub use netpoll::{Fd, TcpStream};

/// One caller's wait for a name's addresses.
type LookupSlot = Arc<(crate::sync::Mutex<Option<std::io::Result<Vec<std::net::SocketAddr>>>>, crate::notify::Notify)>;

/// Go `net.Resolver.lookupGroup`: the names being resolved, each with the
/// callers that wait for it.
static LOOKUPS: crate::sync::Mutex<Vec<(String, Vec<LookupSlot>)>> = crate::sync::Mutex::new(Vec::new());

/// Resolves `host:port` (Go's `net.DefaultResolver.LookupHost` as a dial
/// uses it): an IP literal at once, a name with the system resolver on a
/// thread of its own (Go's cgo resolver runs on OS threads too), so the
/// waiting goroutine or task is suspended, not its worker. Callers that ask
/// for a name being resolved share its answer, as Go's `lookupGroup` merges
/// them: a new server's workers all dial the same stores at once. No host is
/// the local machine, as in Go's dial of `:10080`; Linux's resolver has no
/// answer for it.
pub async fn lookup_host(host: &str, port: u16) -> std::io::Result<Vec<std::net::SocketAddr>> {
    let host = if host.is_empty() { "localhost" } else { host };
    if let Ok(ip) = host.trim_matches(['[', ']']).parse::<std::net::IpAddr>() {
        return Ok(vec![std::net::SocketAddr::new(ip, port)]);
    }
    let mut addrs = lookup_name(host, |name| {
        use std::net::ToSocketAddrs;
        (name, 0).to_socket_addrs().map(Iterator::collect)
    })
    .await?;
    for addr in &mut addrs {
        addr.set_port(port);
    }
    Ok(addrs)
}

/// Go `net.LookupAddr`: the name of an IP address, from the system resolver
/// on a thread of its own as [`lookup_host`] asks it. A name with a dot ends
/// in one, as every name that Go's resolver answers (`absDomainName`).
pub async fn lookup_addr(addr: &str) -> std::io::Result<Vec<String>> {
    let ip: std::net::IpAddr = addr
        .parse()
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "unrecognized address"))?;
    let (send, receive) = tokio::sync::oneshot::channel();
    std::thread::Builder::new().name("dns-lookup".to_owned()).spawn(move || {
        let _ = send.send(name_of(ip));
    })?;
    let mut name = receive.await.map_err(std::io::Error::other)??;
    if name.contains('.') && !name.ends_with('.') {
        name.push('.');
    }
    Ok(vec![name])
}

/// `getnameinfo` with `NI_NAMEREQD`: the name of `ip`, or that it has none.
fn name_of(ip: std::net::IpAddr) -> std::io::Result<String> {
    // SAFETY: both address structures are plain data, valid when zeroed.
    let (mut v4, mut v6): (libc::sockaddr_in, libc::sockaddr_in6) = unsafe { (std::mem::zeroed(), std::mem::zeroed()) };
    let (address, len) = match ip {
        std::net::IpAddr::V4(ip) => {
            v4.sin_family = libc::AF_INET as libc::sa_family_t;
            v4.sin_addr.s_addr = u32::from_ne_bytes(ip.octets());
            (std::ptr::from_ref(&v4).cast::<libc::sockaddr>(), std::mem::size_of_val(&v4))
        }
        std::net::IpAddr::V6(ip) => {
            v6.sin6_family = libc::AF_INET6 as libc::sa_family_t;
            v6.sin6_addr.s6_addr = ip.octets();
            (std::ptr::from_ref(&v6).cast::<libc::sockaddr>(), std::mem::size_of_val(&v6))
        }
    };
    // `NI_MAXHOST`.
    let mut name = [0_u8; 1025];
    // SAFETY: `address` points at `len` bytes of an initialized address that
    // outlives the call, and `name` is writable for the length given.
    let failed = unsafe {
        libc::getnameinfo(
            address,
            len as libc::socklen_t,
            name.as_mut_ptr().cast(),
            name.len() as libc::socklen_t,
            std::ptr::null_mut(),
            0,
            libc::NI_NAMEREQD,
        )
    };
    match failed {
        0 => {
            let end = name.iter().position(|byte| *byte == 0).unwrap_or(name.len());
            Ok(String::from_utf8_lossy(&name[..end]).into_owned())
        }
        libc::EAI_SYSTEM => Err(std::io::Error::last_os_error()),
        libc::EAI_NONAME => Err(std::io::Error::new(std::io::ErrorKind::NotFound, "no such host")),
        // SAFETY: `gai_strerror` answers a static string for every code.
        code => Err(std::io::Error::other(
            unsafe { std::ffi::CStr::from_ptr(libc::gai_strerror(code)) }.to_string_lossy().into_owned(),
        )),
    }
}

/// `resolve`'s answer for `name`, one call at a time per name.
async fn lookup_name(
    name: &str,
    resolve: fn(&str) -> std::io::Result<Vec<std::net::SocketAddr>>,
) -> std::io::Result<Vec<std::net::SocketAddr>> {
    let lookups = || LOOKUPS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let slot = LookupSlot::new((crate::sync::Mutex::new(None), crate::notify::Notify::new()));
    let first = {
        let mut lookups = lookups();
        match lookups.iter_mut().find(|(looked_up, _)| looked_up == name) {
            Some((_, waiting)) => {
                waiting.push(Arc::clone(&slot));
                false
            }
            None => {
                lookups.push((name.to_owned(), vec![Arc::clone(&slot)]));
                true
            }
        }
    };
    if first {
        let name = name.to_owned();
        let answer = move |name: &str, result: std::io::Result<Vec<std::net::SocketAddr>>| {
            let waiting = {
                let mut lookups = lookups();
                let at = lookups.iter().position(|(looked_up, _)| looked_up == name).expect("a lookup stays listed until answered");
                lookups.swap_remove(at).1
            };
            for slot in waiting {
                let result = match &result {
                    Ok(addrs) => Ok(addrs.clone()),
                    Err(error) => Err(std::io::Error::new(error.kind(), error.to_string())),
                };
                *slot.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(result);
                slot.1.notify_one();
            }
        };
        let resolved = name.clone();
        let spawned = std::thread::Builder::new()
            .name("dns-lookup".to_owned())
            .spawn(move || answer(&resolved, resolve(&resolved)));
        if let Err(error) = spawned {
            answer(&name, Err(error));
        }
    }
    loop {
        if let Some(result) = slot.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
            return result;
        }
        slot.1.notified().await;
    }
}

/// A started goroutine: [`JoinHandle::join`] waits for it (suspending a
/// goroutine caller). Dropping it detaches the goroutine, as Go's `go` does.
pub struct JoinHandle<T> {
    inner: Arc<JoinInner<T>>,
}

impl<T> std::fmt::Debug for JoinHandle<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("JoinHandle").finish_non_exhaustive()
    }
}

/// What a goroutine and its [`JoinHandle`] share: one allocation holding
/// the result and the joiner's waker (a oneshot channel and a separate
/// finished flag were two, and the oneshot's own waker bookkeeping). Each
/// side writes it once, so a state word orders them with no lock: the
/// joiner stores its waker before publishing `JOIN_WAITING`, the goroutine
/// its result before publishing `JOIN_DONE`.
struct JoinInner<T> {
    /// The job returned or panicked (`is_finished` reads it).
    finished: AtomicBool,
    state: AtomicU8,
    /// Written by the goroutine before `JOIN_DONE`, then the joiner's.
    result: UnsafeCell<Option<std::thread::Result<T>>>,
    /// Written by the joiner before `JOIN_WAITING`, then read by the
    /// goroutine once it sees that state.
    waker: UnsafeCell<Option<Waker>>,
}

/// Neither side has written.
const JOIN_EMPTY: u8 = 0;
/// The joiner waits, its waker stored.
const JOIN_WAITING: u8 = 1;
/// The result is stored.
const JOIN_DONE: u8 = 2;

// SAFETY: each cell has one writer, published through `state` (see the
// struct); the result crosses threads, hence `T: Send`.
unsafe impl<T: Send> Send for JoinInner<T> {}
// SAFETY: as above.
unsafe impl<T: Send> Sync for JoinInner<T> {}

/// The goroutine's end of a [`JoinInner`]: dropped without a result (the
/// job never ran), the joiner sees an error instead of waiting forever.
struct JoinSender<T>(Option<Arc<JoinInner<T>>>);

impl<T> JoinSender<T> {
    fn send(mut self, result: std::thread::Result<T>, finished: bool) {
        let Some(inner) = self.0.take() else { return };
        // SAFETY: only this end writes the result, before publishing it.
        unsafe { *inner.result.get() = Some(result) };
        if finished {
            inner.finished.store(true, Ordering::Release);
        }
        if inner.state.swap(JOIN_DONE, Ordering::AcqRel) == JOIN_WAITING {
            // SAFETY: the joiner stored its waker before `JOIN_WAITING` (the
            // swap acquired it) and does not touch it again.
            if let Some(waker) = unsafe { (*inner.waker.get()).take() } {
                waker.wake();
            }
        }
    }
}

impl<T> Drop for JoinSender<T> {
    fn drop(&mut self) {
        if self.0.is_some() {
            let unsent = JoinSender(self.0.take());
            unsent.send(Err(Box::new("goroutine ended without a result") as Box<dyn Any + Send>), false);
        }
    }
}

impl<T> JoinHandle<T> {
    /// Whether the goroutine has ended (`std::thread::JoinHandle::is_finished`).
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.inner.finished.load(Ordering::Acquire)
    }

    /// Waits for the goroutine and returns its result, or the payload it
    /// panicked with.
    ///
    /// # Errors
    ///
    /// The goroutine panicked.
    pub fn join(self) -> std::thread::Result<T> {
        let inner = &*self.inner;
        // SAFETY (both takes): `JOIN_DONE` was acquired, so the result is
        // written and the goroutine is done with it.
        let take = || unsafe { (*inner.result.get()).take() }.expect("a joined goroutine's result");
        if inner.state.load(Ordering::Acquire) == JOIN_DONE {
            return take();
        }
        block_on(std::future::poll_fn(|cx| match inner.state.load(Ordering::Acquire) {
            JOIN_DONE => Poll::Ready(take()),
            // The waker stored once: `block_on` polls with one waker (the
            // goroutine's, or the thread's), and the goroutine wakes it.
            JOIN_WAITING => Poll::Pending,
            _ => {
                // SAFETY: before `JOIN_WAITING` only this side touches it.
                unsafe { *inner.waker.get() = Some(cx.waker().clone()) };
                match inner.state.compare_exchange(JOIN_EMPTY, JOIN_WAITING, Ordering::AcqRel, Ordering::Acquire) {
                    Ok(_) => Poll::Pending,
                    // Done meanwhile: the goroutine never saw the waker.
                    Err(_) => Poll::Ready(take()),
                }
            }
        }))
    }
}

fn with_result<F, T>(f: F) -> (impl FnOnce() + 'static, JoinHandle<T>)
where
    F: FnOnce() -> T + 'static,
    T: 'static,
{
    let inner = Arc::new(JoinInner {
        finished: AtomicBool::new(false),
        state: AtomicU8::new(JOIN_EMPTY),
        result: UnsafeCell::new(None),
        waker: UnsafeCell::new(None),
    });
    let sender = JoinSender(Some(Arc::clone(&inner)));
    let job = move || {
        // A panic ends the goroutine, not its worker: the payload goes to
        // whoever joins it; the panic hook has already reported it.
        let result = catch_unwind(AssertUnwindSafe(f));
        sender.send(result, true);
    };
    (job, JoinHandle { inner })
}

/// One worker's state that spawners on other threads reach.
struct Shared {
    /// The worker's position among [`Workers::shared`].
    index: usize,
    /// The worker's socket selector: it blocks here while idle with a
    /// socket to wait for (see [`netpoll`]).
    net: netpoll::Netpoll,
    /// Send futures prefer this worker, even when woken by another poller.
    io: IoQueue,
    timers: Arc<Timers>,
    /// Go's global run queue for this worker: goroutines started ([`spawn`])
    /// or woken from other threads.
    inject: Mutex<VecDeque<Inject>>,
    /// Whether `inject` may hold entries (read without its lock).
    injected: AtomicBool,
    /// Go's `runq` push from another P, lock-free: goroutines woken from
    /// other threads, as an intrusive stack of `Arc<G>`s (through
    /// `G::next_wake`) that the owner takes whole. A remote wake is one CAS
    /// here; through `inject` it was a lock, a deque push into a buffer and
    /// a flag, each a cache line the owner then pulled back.
    wakes: AtomicPtr<G>,
    /// Live goroutines [`spawn`] placed here.
    placed: AtomicUsize,
    /// Live client connections [`spawn_connection`] placed here.
    connections: AtomicUsize,
    /// The share of the last ~10 ms the worker spent running goroutines, in
    /// thousandths.
    busy_permille: std::sync::atomic::AtomicU32,
    /// Nanoseconds the worker spent spinning for work while idle
    /// ([`LocalSched::spin_for_work`]); sysmon leaves them out of
    /// `busy_permille`, which measures goroutine work.
    spun_ns: AtomicU64,
    /// When `busy_permille` was last measured ([`clock_ms`]); an older
    /// measurement means the worker has been idle since.
    measured_at: std::sync::atomic::AtomicU64,
    /// Goroutines the worker picked, and how many others were runnable
    /// behind each ([`LocalSched::note_pick`], for [`saturated`]).
    picks: AtomicU64,
    picks_waiting: AtomicU64,
    /// Go `p.schedtick`: bumped as a goroutine poll starts (odd) and ends
    /// (even).
    schedtick: AtomicU64,
    /// Go `preemptone`: sysmon saw one poll outlast its period; the
    /// goroutine yields at its next [`preempt_point`].
    preempt: AtomicBool,
    /// Where the goroutine of the current (or last) poll was started.
    running_at: AtomicPtr<Location<'static>>,
    /// The worker thread's CPU clock and wake state, once it started.
    thread: OnceLock<WorkerThread>,
    /// Go `p.runq`'s stealable entries: goroutines [`go`] started here that
    /// have not run yet. The worker runs them when it has nothing else; an
    /// idle worker takes those that waited [`STEAL_AFTER_NS`] (Go
    /// `runqsteal`), so a short statement's helpers stay on its thread and a
    /// long one's spread over idle workers.
    runq: Mutex<VecDeque<Unstarted>>,
    /// `runq`'s length (read without its lock).
    runq_len: AtomicUsize,
    /// The worker's last turn found nothing to run (Go `pidle`).
    idle: AtomicBool,
    /// When this worker last woke an idle one to steal from it.
    thief_woken_at: AtomicU64,
    /// The worker hosts client connections ([`spawn_connection`]) or runs
    /// network loops ([`reserve_worker_for_netpoll`]): [`place`] puts other
    /// goroutines elsewhere.
    netpoll: AtomicBool,
    /// The tenant ledger ([`crate::tenant`]), written by the worker alone.
    ledger: crate::tenant::Ledger,
}

impl Shared {
    /// The worker thread's CPU clock.
    fn thread_cpu(&self) -> Option<u64> {
        self.thread.get().and_then(|thread| thread.cpu.nanos())
    }
}

/// A goroutine [`go`] started that has not run yet: its job, so any worker
/// may start it (on its own stack).
struct Unstarted {
    job: Box<dyn FnOnce() + Send>,
    stack_bytes: usize,
    spawned_at: &'static Location<'static>,
    priority: u8,
    tenant: u16,
    /// [`nanotime`] as it was queued.
    queued_at: u64,
}

/// How long an unstarted goroutine waits on its worker before an idle
/// worker may take it. Go steals any queued goroutine and protects only
/// `runnext` for ~3 us; a goroutine here cannot move once it runs, so the
/// window is longer: a short statement's helpers start on its worker within
/// it, and only work that queues behind a busy worker moves.
const STEAL_AFTER_NS: u64 = 100_000;

/// [`STEAL_AFTER_NS`], raised by tests that check where a helper runs (an
/// OS scheduling delay of the caller's thread would otherwise let an idle
/// worker take it, as designed).
static STEAL_AFTER: AtomicU64 = AtomicU64::new(STEAL_AFTER_NS);

fn steal_after_ns() -> u64 {
    STEAL_AFTER.load(Ordering::Relaxed)
}

/// What sysmon reads of a worker thread.
struct WorkerThread {
    cpu: ThreadCpu,
    parking: Parking,
}

/// Non-zero epoch bias (10 years in nanoseconds) added to [`nanotime`] so
/// `Instant::now() - duration` never underflows during early process or VM
/// startup (off aarch64 `Instant::elapsed` starts at 0, and freshly booted
/// aarch64 VMs can have small `CNTVCT_EL0`), and `nanotime()` never returns 0.
const NANOTIME_EPOCH_BIAS: u64 = 10 * 365 * 86_400 * 1_000_000_000;

/// Go `nanotime`: a monotonic clock in nanoseconds, cheap enough to read on
/// every goroutine resume. On aarch64 it reads the generic timer's virtual
/// counter directly (~1 ns): `Instant::now` on macOS goes through
/// `clock_gettime_nsec_np` (~22 ns) and `mach_absolute_time` serializes the
/// pipeline first (`isb`, ~30 ns), which scheduler accounting does not need.
#[cfg(target_arch = "aarch64")]
pub fn nanotime() -> u64 {
    // Nanoseconds per tick as 32.32 fixed point: a multiply, not a 128-bit
    // division (a library call) per read.
    static SCALE: OnceLock<u128> = OnceLock::new();
    let scale = *SCALE.get_or_init(|| {
        let frequency: u64;
        // SAFETY: CNTFRQ_EL0 is readable at EL0 on every aarch64 OS we run on.
        unsafe { std::arch::asm!("mrs {}, cntfrq_el0", out(reg) frequency, options(nomem, nostack)) };
        assert!(frequency != 0, "the generic timer reports no frequency");
        (1_000_000_000u128 << 32) / u128::from(frequency)
    });
    let ticks: u64;
    // SAFETY: CNTVCT_EL0 is readable at EL0 (macOS and Linux enable it).
    unsafe { std::arch::asm!("mrs {}, cntvct_el0", out(reg) ticks, options(nomem, nostack)) };
    NANOTIME_EPOCH_BIAS
        .saturating_add(u64::try_from((u128::from(ticks) * scale) >> 32).unwrap_or(u64::MAX))
}

/// Go `nanotime` on x86-64 Linux: the time-stamp counter read directly
/// (`rdtsc`), where the kernel itself keeps time by it, scaled by a rate
/// measured against [`std::time::Instant`] once: 17 ns a read on a 2-vCPU
/// KVM guest, where `Instant::now` (the vDSO's `clock_gettime`, on every
/// resume, spawn and spin check) took 31. The kernel's own choice is the
/// test: it runs on the `tsc` clocksource only when the counter is
/// invariant and in step across CPUs, which a monotonic clock read on any
/// worker needs. Elsewhere (another clocksource, no invariant TSC, `rdtsc`
/// disabled for the process, `TIDB_GOROUTINE_NO_TSC` set) it is
/// `Instant`-based. The rate is measured once, so a guest live-migrated to
/// a host of another TSC rate without TSC scaling would drift; the kernel
/// leaves the `tsc` clocksource there too.
#[cfg(all(target_arch = "x86_64", target_os = "linux"))]
pub fn nanotime() -> u64 {
    match tsc::clock() {
        Some(clock) => clock.now(),
        None => instant_nanotime(),
    }
}

#[cfg(all(target_arch = "x86_64", target_os = "linux"))]
mod tsc {
    use std::sync::OnceLock;

    /// TSC ticks to nanoseconds: `base_ns + (tsc - base_tsc) * scale >> 32`.
    pub(super) struct Clock {
        base_tsc: u64,
        base_ns: u64,
        /// Nanoseconds per tick as 32.32 fixed point.
        scale: u128,
    }

    impl Clock {
        pub(super) fn now(&self) -> u64 {
            let ticks = read().saturating_sub(self.base_tsc);
            self.base_ns
                .saturating_add(u64::try_from((u128::from(ticks) * self.scale) >> 32).unwrap_or(u64::MAX))
        }
    }

    fn read() -> u64 {
        // SAFETY: `rdtsc` exists on every x86-64 CPU; `trusted` checked it
        // is enabled for this process (`PR_GET_TSC`) before any read.
        unsafe { std::arch::x86_64::_rdtsc() }
    }

    /// The kernel keeps time by an invariant, synchronized TSC.
    fn trusted() -> bool {
        if std::env::var_os("TIDB_GOROUTINE_NO_TSC").is_some() {
            return false;
        }
        let clocksource = std::fs::read_to_string("/sys/devices/system/clocksource/clocksource0/current_clocksource");
        if clocksource.as_deref().map(str::trim).ok() != Some("tsc") {
            return false;
        }
        let Ok(cpuinfo) = std::fs::read_to_string("/proc/cpuinfo") else { return false };
        let flags = cpuinfo.lines().find(|line| line.starts_with("flags")).unwrap_or_default();
        let has = |flag: &str| flags.split_whitespace().any(|word| word == flag);
        if !(has("constant_tsc") && has("nonstop_tsc")) {
            return false;
        }
        // A process (a sandbox's seccomp profile, `prctl(PR_SET_TSC)`) may
        // make `rdtsc` fault instead.
        let mut state: libc::c_int = 0;
        // SAFETY: PR_GET_TSC writes one int through the pointer given.
        let got = unsafe { libc::prctl(libc::PR_GET_TSC, std::ptr::from_mut(&mut state)) };
        got == 0 && state == libc::PR_TSC_ENABLE
    }

    /// One TSC reading paired with an `Instant` one: the `Instant` read is
    /// bracketed by two TSC reads and the pair is kept only when they are
    /// close (the thread was not preempted in between), at their midpoint.
    fn pair() -> Option<(u64, u64)> {
        // ~2 us at 2 GHz; an undisturbed bracket is a few hundred ticks.
        const TIGHT: u64 = 4_000;
        (0..64).find_map(|_| {
            let before = read();
            let nanos = super::instant_nanotime();
            let after = read();
            (after >= before && after - before <= TIGHT).then(|| (before + (after - before) / 2, nanos))
        })
    }

    /// The calibrated clock, or `None` where the TSC is not trusted or no
    /// clean calibration was had. The rate is measured over ~2 ms against
    /// `Instant` (one time, at the first read) between two bracketed pairs
    /// ([`pair`]), so a preemption anywhere in the window does not skew it;
    /// its error is a few parts in 10^5. The clock starts where the `Instant`
    /// one stands, so the switch keeps it monotonic.
    pub(super) fn clock() -> Option<&'static Clock> {
        static CLOCK: OnceLock<Option<Clock>> = OnceLock::new();
        CLOCK
            .get_or_init(|| {
                if !trusted() {
                    return None;
                }
                let (tsc0, ns0) = pair()?;
                while super::instant_nanotime().saturating_sub(ns0) < 2_000_000 {
                    std::hint::spin_loop();
                }
                let (tsc1, ns1) = pair()?;
                let (ticks, nanos) = (tsc1.checked_sub(tsc0)?, ns1.checked_sub(ns0)?);
                // 100 MHz to 10 GHz, or the readings are not to be trusted.
                if ticks < nanos / 10 || ticks > nanos.saturating_mul(10) {
                    return None;
                }
                let scale = (u128::from(nanos) << 32) / u128::from(ticks);
                // Anchored at a fresh `Instant` read, past every value the
                // fallback returned before the switch.
                let (base_tsc, base_ns) = pair()?;
                Some(Clock { base_tsc, base_ns, scale })
            })
            .as_ref()
    }
}

/// Go `nanotime` ([`std::time::Instant`]-based off aarch64 and x86-64 Linux).
#[cfg(not(any(target_arch = "aarch64", all(target_arch = "x86_64", target_os = "linux"))))]
pub fn nanotime() -> u64 {
    instant_nanotime()
}

/// [`nanotime`] from [`std::time::Instant`].
#[cfg(not(target_arch = "aarch64"))]
#[cold]
#[inline(never)]
fn instant_nanotime() -> u64 {
    static START: OnceLock<std::time::Instant> = OnceLock::new();
    NANOTIME_EPOCH_BIAS.saturating_add(
        u64::try_from(START.get_or_init(std::time::Instant::now).elapsed().as_nanos())
            .unwrap_or(u64::MAX),
    )
}

/// Milliseconds since the workers started.
fn clock_ms() -> u64 {
    static START: OnceLock<std::time::Instant> = OnceLock::new();
    u64::try_from(START.get_or_init(std::time::Instant::now).elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// The worker thread's own state, for goroutines running on it.
struct Local {
    shared: Arc<Shared>,
}

thread_local! {
    static WORKER: std::cell::OnceCell<Local> = const { std::cell::OnceCell::new() };
}

/// A small, process-wide runtime for SDKs, blocking DNS lookups and other
/// background clients. Entering its context never drives it on a worker.
pub fn background_runtime() -> std::io::Result<Arc<tokio::runtime::Runtime>> {
    static RUNTIME: OnceLock<Result<Arc<tokio::runtime::Runtime>, String>> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(gomaxprocs().min(2))
            .thread_name("tidb-background")
            // Its CPU serves every tenant: counted on its own.
            .on_thread_start(|| crate::tenant::track_shared_thread("tidb-background"))
            .enable_all()
            .build()
            .map(Arc::new)
            .map_err(|err| err.to_string())
    }).clone().map_err(std::io::Error::other)
}

const RUNNING_WORKER: u8 = 0;
const PARKED: u8 = 1;
const POLLING: u8 = 2;

/// Publish the sleep primitive before checking pending. The waker publishes
/// pending before reading state. SeqCst ensures one side sees the other.
/// A busy worker pays no syscall and repeated wakes coalesce.
struct Parking {
    state: AtomicU8,
    pending: AtomicBool,
    thread: std::thread::Thread,
}

impl Parking {
    /// `net` is the worker's own selector, where it sleeps while `POLLING`.
    fn wake(&self, net: &netpoll::Netpoll) {
        if !self.pending.swap(true, Ordering::SeqCst) {
            match self.state.load(Ordering::SeqCst) {
                POLLING => net.interrupt(),
                PARKED => self.thread.unpark(),
                _ => {}
            }
        }
    }
}

fn run_worker(shared: Arc<Shared>) {
    let parking = Parking {
        state: AtomicU8::new(RUNNING_WORKER),
        pending: AtomicBool::new(false),
        thread: std::thread::current(),
    };
    let _ = shared.thread.set(WorkerThread { cpu: ThreadCpu::current(), parking });
    WORKER.with(|worker| {
        let _ = worker.set(Local { shared: Arc::clone(&shared) });
    });
    SCHED.with(|sched| {
        let _ = sched.set(LocalSched {
            queues: UnsafeCell::new(std::array::from_fn(|_| VecDeque::new())),
            runnext: UnsafeCell::new(None),
            short: UnsafeCell::new(VecDeque::new()),
            short_streak: Cell::new(0),
            spare: Cell::new(None),
            picks: Cell::new(0),
            polling: Cell::new(false),
            goroutines_first: Cell::new(0),
            backlog: Cell::new((0, 0)),
            idle_since: Cell::new(0),
            inject_spare: RefCell::new(VecDeque::new()),
            unstarted_spare: RefCell::new(VecDeque::new()),
            shared,
        });
        LOCAL_SCHED.set(sched.get().map_or(std::ptr::null(), std::ptr::from_ref));
    });
    /// Clears `LOCAL_SCHED` as the worker's loop ends (an unwind included),
    /// before thread-local destructors drop the scheduler it points to.
    struct ClearLocalSched;
    impl Drop for ClearLocalSched {
        fn drop(&mut self) {
            LOCAL_SCHED.set(std::ptr::null());
        }
    }
    let _clear = ClearLocalSched;
    SCHED.with(|sched| RUNNING.with(|current| schedule(sched.get().unwrap(), current)));
}

/// A goroutine's scheduling state (the part of Go's `g.atomicstatus` the
/// scheduler needs).
const G_IDLE: u8 = 0;
/// In a run queue.
const G_QUEUED: u8 = 1;
/// Being polled.
const G_RUNNING: u8 = 2;
/// Woken while being polled: queued again when the poll returns.
const G_RUNNING_WOKEN: u8 = 3;
/// Returned.
const G_DONE: u8 = 4;

/// Scheduling classes: a worker runs the highest class with a runnable
/// goroutine (every [`STARVATION_PICK`]th pick scans from the lowest, so no
/// class starves). Go's scheduler has none; this orders the port's own
/// work (user statements above internal background work) and is not
/// visible in SQL.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Priority {
    /// Latency-critical work.
    High = 0,
    /// Ordinary work (every goroutine starts here, or at its spawner's).
    Normal = 1,
    /// Background work that yields to the others.
    Low = 2,
}

const CLASSES: usize = 3;
/// Every this many picks, a worker scans the classes from the lowest.
const STARVATION_PICK: u32 = 16;
/// Poll periodically under saturation even when there is no idle worker:
/// Go's sysmon backstop, which polls the network when nothing has for
/// 10 ms. A busy Go P never polls on its own; replies reach it through the
/// Ps that run out of work (here the idle workers' polls of a busy worker's
/// sockets, [`THIEF_POLL_AFTER_NS`]). At 100 us a busy worker made about
/// 15 `epoll_wait` calls per write transaction (Go: under 1); 10 ms measured
/// on the testbed at 256 threads, alternating against 100 us: write_only
/// +5.1%, read_write +3.3% with p95 121 -> 104 ms, read_only even, point
/// select -1.4% (within its noise).
const RUN_SLICE_NS: u64 = 10_000_000;

/// How long an idle worker spins for work before parking, by default
/// (`TIDB_GOROUTINE_IDLE_SPIN_US` for a measurement; zero parks at once). A
/// hand-off between goroutines on two workers otherwise parks and wakes a
/// thread per message: 29 us a round trip against Go's 0.35 us measured on
/// a 2-vCPU VM, where a futex or eventfd wake is several microseconds.
///
/// 20 us, not more: a longer spin buys nothing a load can show and costs
/// CPU wherever workers are idle. Measured on a 14-CPU pod, 50 us against
/// 20 us (sysbench, CPU per statement and QPS): point select at 16 threads
/// 274 -> 225 us (Go 244) for 35.9k -> 35.5k QPS; write_only at 16 threads
/// 555 -> 476 us, at 256 threads p95 50 -> 44 ms (Go 45) for 45.0k ->
/// 45.6k QPS; read_only at 16 threads 364 -> 319 us. 10 us and 0 save more
/// CPU (208 and 192 us a point select) and start to cost throughput (-1.6%
/// and -1.8%).
const IDLE_SPIN_NS: u64 = 20_000;
/// One spin between the runtime's turns: its tasks and I/O wait at most
/// this long behind a spinning worker.
const SPIN_CHUNK_NS: u64 = 10_000;
/// A goroutine whose runs average less than this is short: woken from
/// another thread, it runs before the ordinary goroutines already waiting
/// ([`LocalSched::push_woken`]). The hand-offs of a request (a dispatcher
/// forwarding it, a receive loop answering, a helper recording a reply)
/// run for a few microseconds; a statement's runs take tens to hundreds.
const SHORT_RUN_NS: u32 = 20_000;
/// A goroutine's average run length after a run of `ns` (a quarter of the
/// weight to the new run).
///
/// A run counts for at most twice [`SHORT_RUN_NS`]. Runs are timed by the
/// wall clock, so one in which the kernel took the worker's thread away (a
/// time slice elsewhere, a CPU quota's throttle) reads as milliseconds; at
/// full weight a single such run made a goroutine of 3 us runs "long" for
/// its next nine wakes, each then waiting behind every statement on its
/// worker. Capped, one stretched run leaves a short goroutine short (below
/// two thirds of the threshold it stays under it), and a goroutine whose
/// runs really are long still settles at twice the threshold.
#[inline]
fn fold_run(avg: u32, ns: u64) -> u32 {
    let run = u32::try_from(ns).unwrap_or(u32::MAX).min(2 * SHORT_RUN_NS);
    avg - avg / 4 + run / 4
}

/// The short lane runs at most this many goroutines in a row while
/// ordinary ones wait ([`LocalSched::pick`]).
const SHORT_BUDGET: u32 = 4;

/// How many goroutines must already be runnable on a worker for a transport
/// one of them readied to wait for them ([`LocalSched::transport_readied`]).
/// Two: measured on a 14-CPU pod against 4 and against never waiting
/// (write_only at 256 threads, two runs each): 52.5k and 47.6k QPS with 2,
/// 47.7k and 48.1k with 4, 48.4k without the wait; no difference at 16 or
/// 64 threads beyond the spread between runs.
const BATCHING_BACKLOG: usize = 2;

/// How long a runnable transport task waits on its worker before an idle
/// worker may take it. Go steals any queued goroutine at once and protects
/// only `runnext` for ~3 us. A transport task (unlike a goroutine, which
/// stays where it first runs) can run anywhere each time, so it waits only
/// long enough for its own worker to take it when that worker is between
/// goroutines. With the 100 us an unstarted goroutine waits
/// ([`STEAL_AFTER_NS`]), a request's batch send and its reply each sat
/// behind the statement their worker was running: a KV request spent 280 us
/// more outside TiKV than in Go at 64 sysbench threads, and nothing more at
/// 8-16 threads, where no two connections share a worker. Measured there
/// (write_only): 4,993 -> 5,189-5,338 TPS, the PessimisticLock request 902
/// -> 626-650 us (Go 553).
const IO_STEAL_AFTER_NS: u64 = 10_000;

///
/// Only a worker that has itself been idle for [`IDLE_BEFORE_SERVING_NS`]
/// takes one this early: at 256 threads workers have gaps of a few
/// microseconds between their own goroutines, and a transport task taken in
/// such a gap leaves the batch its worker's other requests were about to
/// share (write_only 6,863 TPS, 6,588-6,632 with every worker stealing
/// early). `idle_for` is how long the asking worker has been idle.
fn io_steal_after_ns(idle_for: u64) -> u64 {
    let pinned = IO_STEAL_AFTER.load(Ordering::Relaxed);
    if pinned != 0 {
        return pinned;
    }
    if idle_for < idle_before_serving_ns() {
        return STEAL_AFTER_NS;
    }
    config::tunables().io_steal_after_ns
}

/// How long a worker must have been idle before it serves another worker's
/// transport (takes its ready tasks early, polls its sockets):
/// `TIDB_GOROUTINE_IDLE_SERVE_US` sets it for a measurement. One spin chunk, and so
/// less than the spin ([`IDLE_SPIN_NS`]): a worker that parked before
/// reaching it would serve nobody while awake.
const IDLE_BEFORE_SERVING_NS: u64 = SPIN_CHUNK_NS;
const _: () = assert!(IDLE_BEFORE_SERVING_NS < IDLE_SPIN_NS);

fn idle_before_serving_ns() -> u64 {
    config::tunables().idle_before_serving_ns
}

/// [`io_steal_after_ns`] for tests that check what a worker does with its
/// own transport tasks (an idle worker would otherwise take them, as
/// designed); zero leaves the rule above. Like [`STEAL_AFTER`] for
/// goroutines.
static IO_STEAL_AFTER: AtomicU64 = AtomicU64::new(0);

/// How often a worker that is running goroutines polls its own sockets
/// ([`RUN_SLICE_NS`]; `TIDB_GOROUTINE_NET_SLICE_US` for a measurement).
fn net_slice_ns() -> u64 {
    config::tunables().net_slice_ns
}

/// Go `findRunnable`'s `netpoll(0)` by an idle P: an idle worker polls the
/// sockets of a worker that is running a goroutine and has not polled for
/// this long, so a reply does not wait for that worker's next turn (it
/// polls itself every [`RUN_SLICE_NS`] at best, and sysmon after 10 ms).
/// Zero turns it off (`TIDB_GOROUTINE_THIEF_POLL_US` for a measurement).
const THIEF_POLL_AFTER_NS: u64 = 20_000;

fn thief_poll_after_ns() -> u64 {
    config::tunables().thief_poll_after_ns
}

fn idle_spin_ns() -> u64 {
    config::tunables().idle_spin_ns
}

/// Go's `sched.nmspinning` limit: at most half the workers (and at least
/// one) spin at a time.
fn max_spinning() -> usize {
    (gomaxprocs() / 2).max(1)
}

/// What an idle worker's spin found ([`LocalSched::spin_for_work`]).
enum Spin {
    /// A goroutine to run: take another turn now.
    Found,
    /// Nothing yet: give the runtime a turn and spin again.
    Yield,
    /// Nothing within the budget (or no spinning now): park.
    Park,
}

/// Go `g`: a goroutine as its worker's scheduler holds it.
///
/// Unlike Go's, a goroutine never leaves its worker, so its scheduling state
/// belongs to that thread alone: a wake on the worker (a channel hand-off, a
/// yield, a park) moves it with plain loads and stores. Only a wake from
/// another thread is atomic: one swap of `notified`, and an inject-queue
/// entry when it was clear.
struct G {
    /// Owner-only: one of the `G_*` states.
    state: UnsafeCell<u8>,
    /// A wake from another thread is queued on the worker's inject queue
    /// and not yet seen (coalesces further remote wakes).
    notified: AtomicBool,
    /// The next entry while on a worker's `wakes` stack.
    next_wake: AtomicPtr<G>,
    /// The scheduling class ([`Priority`]); written on the owning thread.
    priority: AtomicU8,
    /// The tenant slot ([`set_tenant`]); written on the owning thread.
    tenant: AtomicU16,
    /// A wake from another thread does not wake the parked worker
    /// ([`defer_remote_wakes`]).
    deferred: AtomicBool,
    /// How long the goroutine's runs take, a moving average in nanoseconds
    /// (each run weighs a quarter); zero until it has run. Below
    /// [`SHORT_RUN_NS`] a wake by an answer puts it in the short lane
    /// ([`LocalSched::push_woken`]).
    run_avg_ns: AtomicU32,
    /// Its last poll was a long one, for the tenant ledger.
    long_poll: crate::tenant::LongPoll,
    /// [`nanotime`] when the goroutine last became runnable, and how
    /// ([`crate::sched_latency::Kind`]); zero unless sched latencies are
    /// recorded.
    woken_at: AtomicU64,
    woken_kind: AtomicU8,
    shared: Arc<Shared>,
    /// Owner-only.
    task: UnsafeCell<Option<Task>>,
    /// The goroutine's waker, built once (it holds an `Arc` of this entry;
    /// dropped when the goroutine returns, breaking the cycle). Owner-only.
    waker: UnsafeCell<Option<Waker>>,
    #[cfg(debug_assertions)]
    owner: std::thread::ThreadId,
}

// SAFETY: `state`, `task` and `waker` are reached only on the owning worker
// thread (debug-checked by `owned`); the other fields are atomic or Sync.
unsafe impl Send for G {}
// SAFETY: as above.
unsafe impl Sync for G {}

impl G {
    /// A new goroutine entry, queued, for the calling worker.
    fn new(task: Task, priority: u8, tenant: u16, sched: &LocalSched) -> Arc<Self> {
        if let Some(mut g) = sched.spare.take() {
            // A future can retain a waker past completion. Never reuse
            // its target while that waker or a remote wake still exists.
            if let Some(entry) = Arc::get_mut(&mut g) {
                *entry.state.get_mut() = G_QUEUED;
                *entry.priority.get_mut() = priority;
                *entry.tenant.get_mut() = tenant;
                *entry.deferred.get_mut() = false;
                *entry.run_avg_ns.get_mut() = 0;
                entry.long_poll = crate::tenant::LongPoll::default();
                *entry.woken_at.get_mut() = 0;
                *entry.woken_kind.get_mut() = 0;
                debug_assert!(entry.next_wake.get_mut().is_null());
                debug_assert!(!*entry.notified.get_mut());
                *entry.task.get_mut() = Some(task);
                return Self::install_waker(g);
            }
        }
        let g = Arc::new(Self {
            state: UnsafeCell::new(G_QUEUED),
            notified: AtomicBool::new(false),
            next_wake: AtomicPtr::new(std::ptr::null_mut()),
            priority: AtomicU8::new(priority),
            tenant: AtomicU16::new(tenant),
            deferred: AtomicBool::new(false),
            run_avg_ns: AtomicU32::new(0),
            long_poll: crate::tenant::LongPoll::default(),
            woken_at: AtomicU64::new(0),
            woken_kind: AtomicU8::new(0),
            shared: Arc::clone(&sched.shared),
            task: UnsafeCell::new(Some(task)),
            waker: UnsafeCell::new(None),
            #[cfg(debug_assertions)]
            owner: std::thread::current().id(),
        });
        Self::install_waker(g)
    }

    fn install_waker(g: Arc<Self>) -> Arc<Self> {
        let waker = Waker::from(Arc::clone(&g));
        // SAFETY: on the owning thread; nothing else references the fields yet.
        unsafe {
            *g.waker.get() = Some(waker);
            if let Some(task) = (*g.task.get()).as_ref() {
                task.running.g.set(Arc::as_ptr(&g));
            }
        }
        g
    }

    /// Records when and how the goroutine became runnable, for
    /// [`crate::sched_latency`].
    fn stamp_woken(&self, kind: crate::sched_latency::Kind) {
        if crate::sched_latency::on() {
            self.woken_kind.store(kind as u8, Ordering::Relaxed);
            self.woken_at.store(nanotime(), Ordering::Release);
        }
    }

    fn owned(&self) {
        #[cfg(debug_assertions)]
        debug_assert_eq!(self.owner, std::thread::current().id(), "a goroutine's state touched off its worker");
    }

    fn state(&self) -> u8 {
        self.owned();
        // SAFETY: owner-only (checked above in debug builds).
        unsafe { *self.state.get() }
    }

    /// Folds one run's length into [`G::run_avg_ns`].
    #[inline]
    fn note_run(&self, ns: u64) {
        let avg = self.run_avg_ns.load(Ordering::Relaxed);
        self.run_avg_ns.store(fold_run(avg, ns), Ordering::Relaxed);
    }

    fn set_state(&self, state: u8) {
        self.owned();
        // SAFETY: as in `state`.
        unsafe { *self.state.get() = state };
    }

    /// Go `ready` on the owning worker: an idle goroutine becomes runnable
    /// (next, when the running goroutine woke it: Go's `runnext`); a running
    /// one runs again after its poll.
    fn wake_local(self: &Arc<Self>, sched: &LocalSched) {
        match self.state() {
            G_IDLE => {
                self.set_state(G_QUEUED);
                self.stamp_woken(crate::sched_latency::Kind::Local);
                sched.ready(Arc::clone(self));
            }
            G_RUNNING => self.set_state(G_RUNNING_WOKEN),
            _ => {}
        }
    }
}

impl Wake for G {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let local = local_sched();
        // SAFETY: a worker's scheduler lives as long as its thread.
        if !local.is_null() && Arc::ptr_eq(unsafe { &(*local).shared }, &self.shared) {
            // SAFETY: as above; this is the goroutine's own worker.
            self.wake_local(unsafe { &*local });
            return;
        }
        if !self.notified.swap(true, Ordering::AcqRel) {
            if crate::sched_latency::on() {
                let parked = self.shared.thread.get().is_some_and(|thread| thread.parking.state.load(Ordering::SeqCst) != RUNNING_WORKER);
                self.stamp_woken(if parked {
                    crate::sched_latency::Kind::RemoteParked
                } else {
                    crate::sched_latency::Kind::RemoteRunning
                });
            }
            if self.deferred.load(Ordering::Relaxed) {
                self.shared.inject_deferred(Inject::Wake(Arc::clone(self)));
            } else {
                self.shared.push_wake(Arc::clone(self));
                self.shared.wake_worker();
            }
        }
    }
}

/// An entry of a worker's inject queue.
enum Inject {
    Wake(Arc<G>),
    /// A job, its stack size, where it was started and its tenant.
    Spawn(Job, usize, &'static Location<'static>, u16),
}

impl Shared {
    /// Pushes a goroutine woken from another thread on `wakes` (its
    /// `notified` swap admits one entry per goroutine at a time).
    fn push_wake(&self, g: Arc<G>) {
        let g = Arc::into_raw(g).cast_mut();
        let mut head = self.wakes.load(Ordering::Relaxed);
        loop {
            // SAFETY: `g` is a live entry this side owns until the push
            // lands; only the pusher writes `next_wake` before then.
            unsafe { (*g).next_wake.store(head, Ordering::Relaxed) };
            match self.wakes.compare_exchange_weak(head, g, Ordering::Release, Ordering::Relaxed) {
                Ok(_) => return,
                Err(current) => head = current,
            }
        }
    }

    /// Whether a remote wake or inject entry waits (read without locks).
    fn has_injected(&self) -> bool {
        self.injected.load(Ordering::Acquire) || !self.wakes.load(Ordering::Acquire).is_null()
    }

    fn inject(&self, entry: Inject) {
        self.inject.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push_back(entry);
        self.injected.store(true, Ordering::Release);
        self.wake_worker();
    }

    /// [`Self::inject`] without waking the worker: it runs the entry at its
    /// next turn, and sysmon wakes a worker that parked with entries
    /// waiting.
    fn inject_deferred(&self, entry: Inject) {
        self.inject.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push_back(entry);
        self.injected.store(true, Ordering::Release);
    }

    /// Takes the oldest unstarted goroutine. Only a thief checks its age.
    fn take_unstarted(&self, steal_at: Option<u64>) -> Option<Unstarted> {
        if self.runq_len.load(Ordering::Acquire) == 0 {
            return None;
        }
        let mut runq = self.runq.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(now) = steal_at {
            if now.saturating_sub(runq.front()?.queued_at) < steal_after_ns() {
                return None;
            }
        }
        let taken = runq.pop_front();
        self.runq_len.store(runq.len(), Ordering::Release);
        taken
    }

    /// Work an idle worker can take without moving a suspended stack.
    fn starving(&self, now: u64, wait_ns: u64) -> bool {
        if self.io.stealable(now, STEAL_AFTER_NS) {
            return true;
        }
        self.runq_len.load(Ordering::Acquire) != 0
            && self
                .runq
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .front()
                .is_some_and(|front| now.saturating_sub(front.queued_at) >= wait_ns)
    }

    /// Go `wakep`: an unstarted goroutine or I/O task waited [`STEAL_AFTER_NS`], so
    /// one idle worker is woken to take it (at most once per window).
    fn wake_thief(&self, now: u64) {
        if now.saturating_sub(self.thief_woken_at.load(Ordering::Relaxed)) < STEAL_AFTER_NS
            || !self.starving(now, steal_after_ns())
        {
            return;
        }
        self.thief_woken_at.store(now, Ordering::Relaxed);
        if let Some(thief) = workers()
            .shared
            .iter()
            .find(|worker| !std::ptr::eq(Arc::as_ptr(worker), self) && worker.idle.load(Ordering::Acquire))
        {
            thief.wake_worker();
        }
    }

    /// Wakes the worker by [`Parking`]'s rule (a worker not
    /// started yet drains its queue as it starts).
    fn wake_worker(&self) {
        if let Some(thread) = self.thread.get() {
            thread.parking.wake(&self.net);
        }
    }
}

/// A worker's run queues (Go `p.runq`, one per [`Priority`] class, and
/// `p.runnext`). Owner-only.
struct LocalSched {
    queues: UnsafeCell<[VecDeque<Arc<G>>; CLASSES]>,
    /// Go `runnext`: the goroutine the running one woke runs next (a
    /// channel hand-off stays on a hot cache and skips the queue).
    runnext: UnsafeCell<Option<Arc<G>>>,
    /// Short goroutines ([`SHORT_RUN_NS`]) an answer woke, ahead of the
    /// ordinary class ([`Self::push_woken`]).
    short: UnsafeCell<VecDeque<Arc<G>>>,
    /// Short-lane picks in a row ([`SHORT_BUDGET`]).
    short_streak: Cell<u32>,
    /// One finished scheduler entry for the next spawn on this worker (Go's gFree).
    spare: Cell<Option<Arc<G>>>,
    picks: Cell<u32>,
    /// A goroutine is being polled.
    polling: Cell<bool>,
    /// The goroutines that were already runnable here when a running one
    /// readied the worker's transport ([`Self::transport_readied`]): they
    /// run before it.
    goroutines_first: Cell<usize>,
    /// Picks, and the goroutines left runnable behind them, not yet
    /// published ([`Self::note_pick`]).
    backlog: Cell<(u32, u32)>,
    /// When the worker last ran out of goroutines ([`nanotime`]), while it
    /// spins for more; zero once it runs one again.
    idle_since: Cell<u64>,
    /// The inject queue's other buffer ([`Self::drain_injected`]).
    inject_spare: RefCell<VecDeque<Inject>>,
    /// The unstarted queue's other buffer
    /// ([`Self::start_own_unstarted_in_order`]).
    unstarted_spare: RefCell<VecDeque<Unstarted>>,
    shared: Arc<Shared>,
}

thread_local! {
    static SCHED: std::cell::OnceCell<LocalSched> = const { std::cell::OnceCell::new() };
    /// `SCHED`'s scheduler once set, as a `const` thread-local with no
    /// destructor: a wake reads it with no lazy-initialization check (every
    /// channel hand-off wakes through it).
    static LOCAL_SCHED: Cell<*const LocalSched> = const { Cell::new(std::ptr::null()) };
}

/// This worker's scheduler, or null off a worker.
fn local_sched() -> *const LocalSched {
    LOCAL_SCHED.with(Cell::get)
}

impl LocalSched {
    #[allow(clippy::mut_from_ref)]
    fn queues(&self) -> &mut [VecDeque<Arc<G>>; CLASSES] {
        // SAFETY: owner-only, and no caller holds the reference across a
        // call that could reach `queues` again (pushes and picks are leaves).
        unsafe { &mut *self.queues.get() }
    }

    fn push(&self, g: Arc<G>) {
        let class = usize::from(g.priority.load(Ordering::Relaxed)).min(CLASSES - 1);
        self.queues()[class].push_back(g);
    }

    #[allow(clippy::mut_from_ref)]
    fn short(&self) -> &mut VecDeque<Arc<G>> {
        // SAFETY: owner-only, a leaf access like `queues`.
        unsafe { &mut *self.short.get() }
    }

    /// A goroutine woken by another thread, by this worker's transport or by
    /// a timer (an answer it waited for), not by a goroutine. A short one of
    /// the ordinary class ([`SHORT_RUN_NS`]) joins the short lane: under
    /// load its wake would otherwise wait behind every runnable statement on
    /// the worker (0.5 ms at the median, 2 ms at p90, at 256 sysbench
    /// threads) for a run of a few microseconds, and a request crosses
    /// several such hand-offs. Shortest first: the long ones lose a
    /// few microseconds each.
    fn push_woken(&self, g: Arc<G>) {
        if g.priority.load(Ordering::Relaxed) == Priority::Normal as u8
            && g.run_avg_ns.load(Ordering::Relaxed) < SHORT_RUN_NS
        {
            self.short().push_back(g);
        } else {
            self.push(g);
        }
    }

    /// A goroutine woken by another runs next; one woken by the transport or
    /// a timer queues as [`Self::push_woken`] says.
    fn ready(&self, g: Arc<G>) {
        if self.polling.get() {
            // SAFETY: owner-only; a leaf access.
            if let Some(previous) = unsafe { (*self.runnext.get()).replace(g) } {
                self.push(previous);
            }
        } else {
            self.push_woken(g);
        }
    }

    /// A running goroutine handed work to this worker's transport (a request
    /// for its batch). On a saturated worker (at least
    /// [`BATCHING_BACKLOG`] other goroutines already runnable) those run
    /// first, so what they send joins the same batch and the same write;
    /// gRPC-go's loopy writer yields before it flushes a small buffer for
    /// the same reason. Otherwise the transport runs at once: a worker with
    /// one waiter would only trade that waiter's time for a batch of two,
    /// and its connections, answered together, would start arriving
    /// together. (256 sysbench point-select threads on 15 workers: 1.12 ->
    /// ~2 requests a message, 79.9k -> 89.2k QPS; 16 and 64 threads within
    /// the run-to-run spread.)
    fn transport_readied(&self) {
        if !self.polling.get() {
            return;
        }
        let runnable = self.runnable();
        if runnable >= BATCHING_BACKLOG {
            self.goroutines_first.set(self.goroutines_first.get().max(runnable));
        }
    }

    /// The goroutines runnable on this worker.
    fn runnable(&self) -> usize {
        // SAFETY: owner-only; leaf reads.
        self.queues().iter().map(VecDeque::len).sum::<usize>()
            + self.short().len()
            + usize::from(unsafe { (*self.runnext.get()).is_some() })
    }

    /// Counts a pick and the goroutines left runnable behind it, published
    /// every [`BACKLOG_PICKS`] picks: what [`saturated`] is measured from.
    fn note_pick(&self) {
        let (picks, waiting) = self.backlog.get();
        let (picks, waiting) = (picks + 1, waiting.saturating_add(u32::try_from(self.runnable()).unwrap_or(u32::MAX)));
        if picks < BACKLOG_PICKS {
            self.backlog.set((picks, waiting));
            return;
        }
        self.backlog.set((0, 0));
        self.shared.picks.fetch_add(u64::from(picks), Ordering::Relaxed);
        self.shared.picks_waiting.fetch_add(u64::from(waiting), Ordering::Relaxed);
    }

    /// Go `runqget`: `runnext` unless a higher class waits, else the highest
    /// class; every [`STARVATION_PICK`]th pick scans from the lowest class
    /// first and passes over `runnext`, so neither starves the rest.
    fn pick(&self) -> Option<Arc<G>> {
        let picks = self.picks.get().wrapping_add(1);
        self.picks.set(picks);
        // SAFETY: owner-only; a leaf access.
        let runnext = unsafe { &mut *self.runnext.get() };
        let queues = self.queues();
        let short = self.short();
        let normal = Priority::Normal as usize;
        if picks % STARVATION_PICK == 0 {
            // From the lowest class; the short lane counts as ordinary.
            return queues[normal + 1..]
                .iter_mut()
                .rev()
                .find_map(VecDeque::pop_front)
                .or_else(|| queues[normal].pop_front())
                .or_else(|| short.pop_front())
                .or_else(|| queues[..normal].iter_mut().rev().find_map(VecDeque::pop_front))
                .or_else(|| runnext.take());
        }
        if let Some(next) = runnext.as_ref() {
            let class = usize::from(next.priority.load(Ordering::Relaxed)).min(CLASSES - 1);
            if queues[..class].iter().all(VecDeque::is_empty) {
                return runnext.take();
            }
        }
        if let Some(g) = queues[..normal].iter_mut().find_map(VecDeque::pop_front) {
            return Some(g);
        }
        // The short lane before the ordinary class, a budget at a time.
        if !short.is_empty() && (self.short_streak.get() < SHORT_BUDGET || queues[normal].is_empty()) {
            self.short_streak.set(self.short_streak.get() + 1);
            return short.pop_front();
        }
        self.short_streak.set(0);
        queues[normal..].iter_mut().find_map(VecDeque::pop_front).or_else(|| short.pop_front()).or_else(|| runnext.take())
    }

    /// Go `newproc`'s order for the goroutines this worker's goroutines
    /// started ([`go`]) while the workers are [`saturated`]: the newest
    /// runs next (Go `runqput(pp, newg, true)`, `runnext`), the others join
    /// the run queue's tail in the order they were started, behind what was
    /// runnable before them. Otherwise an unstarted goroutine waits for its
    /// worker to run out of goroutines or for an idle worker to take it
    /// ([`Self::start_unstarted`]), and while saturated neither comes: a
    /// worker kept busy never empties and no worker is idle, so a
    /// statement's helpers (a commit's per-region prewrites) waited behind
    /// every goroutine that became runnable meanwhile. Go's order then
    /// costs nothing: nothing would have taken them elsewhere.
    fn start_own_unstarted_in_order(&self) {
        if self.shared.runq_len.load(Ordering::Relaxed) == 0 || !saturated() {
            return;
        }
        let mut started = self.unstarted_spare.borrow_mut();
        {
            let mut runq = self.shared.runq.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::swap(&mut *runq, &mut *started);
            self.shared.runq_len.store(0, Ordering::Release);
        }
        let count = started.len();
        // The goroutine the running one woke goes behind the new ones, as
        // the first `newproc` would have moved it there.
        // SAFETY: owner-only; a leaf access.
        if let Some(previous) = unsafe { (*self.runnext.get()).take() } {
            self.push(previous);
        }
        for (index, Unstarted { job, stack_bytes, spawned_at, priority, tenant, .. }) in started.drain(..).enumerate() {
            let g = match task(job, stack_bytes, spawned_at) {
                Ok(task) => G::new(task, priority, tenant, self),
                Err(error) => {
                    eprintln!("goroutine stack: {error}");
                    continue;
                }
            };
            if index + 1 == count {
                // SAFETY: owner-only; a leaf access.
                unsafe { *self.runnext.get() = Some(g) };
            } else {
                self.push(g);
            }
        }
    }

    /// Starts an unstarted goroutine on this worker: its own oldest when it
    /// has nothing else to run, else one another worker left waiting
    /// [`STEAL_AFTER_NS`] (Go `findRunnable`'s `runqsteal`).
    fn start_unstarted(&self) -> bool {
        let unstarted = self.shared.take_unstarted(None).or_else(|| {
            let now = nanotime();
            workers()
                .shared
                .iter()
                .filter(|victim| !Arc::ptr_eq(victim, &self.shared))
                .find_map(|victim| victim.take_unstarted(Some(now)))
        });
        let Some(Unstarted { job, stack_bytes, spawned_at, priority, tenant, .. }) = unstarted else {
            return false;
        };
        match task(job, stack_bytes, spawned_at) {
            Ok(task) => self.push(G::new(task, priority, tenant, self)),
            Err(error) => eprintln!("goroutine stack: {error}"),
        }
        true
    }

    /// Go's spinning M (`findRunnable` before `stopm`): a worker out of
    /// goroutines spins for a remote wake before parking, so a hand-off from
    /// another worker that comes back within [`idle_spin_ns`] costs neither
    /// side a kernel wake (the waker sees the worker unparked and only
    /// queues). It spins in [`SPIN_CHUNK_NS`] chunks and gives the runtime a
    /// turn between them (its tasks and a non-blocking I/O poll), and at
    /// most half the workers spin at once, as in Go.
    fn spin_for_work(&self) -> Spin {
        let budget = idle_spin_ns();
        if budget == 0 || self.shared.timers.remaining().is_some_and(|d| d.as_nanos() <= u128::from(budget)) {
            return Spin::Park;
        }
        let now = nanotime();
        let since = match self.idle_since.get() {
            0 => {
                self.idle_since.set(now);
                now
            }
            since => since,
        };
        let end = since.saturating_add(budget);
        if now >= end {
            return Spin::Park;
        }
        let spinning = &workers().spinning;
        let limit = max_spinning();
        if spinning.fetch_add(1, Ordering::AcqRel) >= limit {
            spinning.fetch_sub(1, Ordering::AcqRel);
            // A worker we just woke may still be leaving its spin loop.
            // Give it a chance to release the slot before we park.
            // Retry only on the first chunk, within the original budget.
            if since != now || !(0..8).any(|_| {
                std::hint::spin_loop();
                let count = spinning.load(Ordering::Relaxed);
                count < limit && spinning.compare_exchange_weak(count, count + 1, Ordering::AcqRel, Ordering::Relaxed).is_ok()
            }) {
                return Spin::Park;
            }
        }
        let chunk_end = end.min(now.saturating_add(SPIN_CHUNK_NS));
        let mut clock = now;
        let found = loop {
            if self.shared.has_injected() || self.shared.runq_len.load(Ordering::Relaxed) != 0
                || !self.shared.io.is_empty() {
                break true;
            }
            clock = nanotime();
            if clock >= chunk_end {
                break false;
            }
            std::hint::spin_loop();
            std::hint::spin_loop();
        };
        spinning.fetch_sub(1, Ordering::AcqRel);
        self.shared.spun_ns.fetch_add(clock.saturating_sub(now), Ordering::Relaxed);
        match (found, clock >= end) {
            (true, _) => Spin::Found,
            (false, false) => Spin::Yield,
            (false, true) => Spin::Park,
        }
    }

    /// Moves the inject queue onto the run queues, starting spawned ones
    /// (inlined to its flag check: most turns find it empty).
    fn drain_inject(&self) {
        // Acquire, as `injected`'s: on arm64 an acquire load stays after the
        // scheduler's SeqCst clearing of `Parking::pending`, where a relaxed
        // one could be read before it and miss a wake that saw `pending` set.
        if !self.shared.wakes.load(Ordering::Acquire).is_null() {
            self.drain_wakes();
        }
        if self.shared.injected.load(Ordering::Acquire) {
            self.drain_injected();
        }
    }

    /// Queues the goroutines woken from other threads, oldest first.
    #[inline(never)] // the long case of a short inlined check
    fn drain_wakes(&self) {
        let mut taken = self.shared.wakes.swap(std::ptr::null_mut(), Ordering::Acquire);
        // The stack holds the newest first: reverse it.
        let mut oldest_first: *mut G = std::ptr::null_mut();
        while !taken.is_null() {
            // SAFETY: each entry is an `Arc<G>` `push_wake` leaked onto the
            // stack, now this side's alone; the swap's acquire saw its
            // `next_wake`.
            let next = unsafe { (*taken).next_wake.load(Ordering::Relaxed) };
            unsafe { (*taken).next_wake.store(oldest_first, Ordering::Relaxed) };
            oldest_first = taken;
            taken = next;
        }
        while !oldest_first.is_null() {
            // SAFETY: as above; the `Arc` comes back once.
            let g = unsafe { Arc::from_raw(oldest_first) };
            oldest_first = g.next_wake.swap(std::ptr::null_mut(), Ordering::Relaxed);
            // Cleared first: a remote wake from here on pushes again.
            g.notified.store(false, Ordering::Release);
            if g.state() == G_IDLE {
                g.set_state(G_QUEUED);
                self.push_woken(g);
            }
        }
    }

    #[inline(never)] // the long case of a short inlined check
    fn drain_injected(&self) {
        if !self.shared.injected.swap(false, Ordering::AcqRel) {
            return;
        }
        // Double-buffered: the queue swaps with this worker's spare, so both
        // keep their capacity (taking the queue left it without one, and the
        // next remote wake allocated a buffer this thread later freed).
        let mut entries = std::mem::take(&mut *self.inject_spare.borrow_mut());
        std::mem::swap(&mut *self.shared.inject.lock().unwrap_or_else(std::sync::PoisonError::into_inner), &mut entries);
        for entry in entries.drain(..) {
            match entry {
                Inject::Wake(g) => {
                    // Cleared first: a remote wake from here on queues again.
                    g.notified.store(false, Ordering::Release);
                    if g.state() == G_IDLE {
                        g.set_state(G_QUEUED);
                        self.push(g);
                    }
                }
                Inject::Spawn(job, stack_bytes, spawned_at, tenant) => match task(job, stack_bytes, spawned_at) {
                    Ok(task) => self.push(G::new(task, Priority::Normal as u8, tenant, self)),
                    Err(error) => eprintln!("goroutine stack: {error}"),
                },
            }
        }
        *self.inject_spare.borrow_mut() = entries;
    }
}

/// A worker's runnable transport futures. The timestamp lets idle workers
/// skip an empty or still-local queue without contending on its lock.
#[derive(Default)]
struct IoQueue {
    oldest: AtomicU64,
    ready: parking_lot::Mutex<VecDeque<(u64, async_task::Runnable)>>,
}

impl IoQueue {
    fn is_empty(&self) -> bool {
        self.oldest.load(Ordering::Acquire) == 0
    }

    /// Whether the head has waited `after` (the thief's
    /// [`io_steal_after_ns`]).
    fn stealable(&self, now: u64, after: u64) -> bool {
        let oldest = self.oldest.load(Ordering::Acquire);
        oldest != 0 && now.saturating_sub(oldest) >= after
    }

    fn push(&self, task: async_task::Runnable) {
        let mut ready = self.ready.lock();
        let now = nanotime();
        ready.push_back((now, task));
        if ready.len() == 1 {
            self.oldest.store(now, Ordering::Release);
        }
    }

    /// The head, for its owner (`None`) or for a thief at `(now, after)`.
    fn take(&self, steal_at: Option<(u64, u64)>) -> Option<async_task::Runnable> {
        if self.is_empty() {
            return None;
        }
        let mut ready = self.ready.lock();
        // The owner may have taken the old head since the thief's scan.
        if let Some((now, after)) = steal_at {
            if now.saturating_sub(ready.front()?.0) < after {
                return None;
            }
        }
        let (_, task) = ready.pop_front()?;
        self.oldest.store(ready.front().map_or(0, |entry| entry.0), Ordering::Release);
        Some(task)
    }
}

/// Prefer the creating worker on every wake so related transport tasks
/// run beside their caller. Unlike a goroutine, a Send future can still
/// move when its worker is busy, including after its first poll.
pub fn spawn_io(future: impl Future<Output = ()> + Send + 'static) {
    let home = WORKER.with(|w| w.get().map(|local| Arc::clone(&local.shared))).unwrap_or_else(|| {
        // A dial initiated outside the scheduler has no calling worker.
        let pool = workers();
        let index = pool.next_io.fetch_add(1, Ordering::Relaxed) % pool.shared.len();
        Arc::clone(&pool.shared[index])
    });
    let (runnable, task) = async_task::Builder::new().propagate_panic(true).spawn(
        move |()| future,
        move |runnable| {
            home.io.push(runnable);
            // SAFETY: this worker's scheduler, read on its own thread.
            match unsafe { local_sched().as_ref() } {
                Some(sched) if Arc::ptr_eq(&sched.shared, &home) => sched.transport_readied(),
                _ => home.wake_worker(),
            }
        },
    );
    task.detach();
    runnable.schedule();
}

/// A transport task that serves every worker (the PD client's dispatcher,
/// its streams and connections): each wake puts it on the worker that woke
/// it, as Go puts a readied goroutine on its waker's P, so a request reaches
/// it with no hand-off to another thread and a reply is handled where the
/// socket was polled. [`spawn_io`] instead keeps a task beside the worker
/// that created it, which suits a connection made for that worker alone.
/// A wake from a thread that is no worker goes to the creating worker.
pub fn spawn_io_shared(future: impl Future<Output = ()> + Send + 'static) {
    let home = WORKER.with(|w| w.get().map(|local| Arc::clone(&local.shared))).unwrap_or_else(|| {
        let pool = workers();
        let index = pool.next_io.fetch_add(1, Ordering::Relaxed) % pool.shared.len();
        Arc::clone(&pool.shared[index])
    });
    let (runnable, task) = async_task::Builder::new().propagate_panic(true).spawn(
        move |()| future,
        move |runnable| {
            // SAFETY: this worker's scheduler, read on its own thread.
            match unsafe { local_sched().as_ref() } {
                Some(sched) => {
                    sched.shared.io.push(runnable);
                    sched.transport_readied();
                }
                None => {
                    home.io.push(runnable);
                    home.wake_worker();
                }
            }
        },
    );
    task.detach();
    runnable.schedule();
}

impl Workers {
    /// Go `findRunnable`'s network poll by an idle P, for the workers that
    /// cannot poll now: each one that is running a goroutine, has a socket
    /// waiting and has not polled for [`thief_poll_after_ns`] gets a
    /// zero-time poll from this idle worker. What that readies goes to its
    /// own worker's queues, where [`Self::steal_io`] finds the transport
    /// tasks.
    fn poll_busy(&self, idle: &Arc<Shared>, idle_for: u64) {
        let after = thief_poll_after_ns();
        // A worker in a gap between its own goroutines has no idle time to
        // spend on another's sockets.
        if after == 0 || idle_for < idle_before_serving_ns() {
            return;
        }
        let now = nanotime();
        for other in &self.shared {
            if !Arc::ptr_eq(other, idle) && !other.idle.load(Ordering::Relaxed) {
                other.net.poll_overdue(now, after);
            }
        }
    }

    fn steal_io(&self, owner: &Arc<Shared>, idle_for: u64) -> Option<async_task::Runnable> {
        let now = nanotime();
        let after = io_steal_after_ns(idle_for);
        self.shared.iter()
            .filter(|other| !Arc::ptr_eq(other, owner) && other.io.stealable(now, after))
            .find_map(|other| other.io.take(Some((now, after))))
    }
}

/// Go findRunnable. Publish idle before the final queue check. An idle
/// worker with a socket to wait for blocks in its own selector, another
/// sleeps on a thread permit, until a socket edge, a remote wake or a timer.
fn schedule(sched: &LocalSched, current: &Cell<*const Running>) {
    let workers = workers();
    let shared = &sched.shared;
    let parking = &shared.thread.get().unwrap().parking;
    let mut last_poll = nanotime();
    let mut io_turn = true;
    // The clock as the last goroutine's run ended, read once for this turn's
    // timers, netpoll slice and thief check (0: none, read afresh).
    let mut recent = 0u64;
    loop {
        if parking.pending.load(Ordering::Relaxed) {
            // Acquire work from every wake coalesced before this turn.
            parking.pending.swap(false, Ordering::SeqCst);
        }
        sched.drain_inject();
        shared.timers.fire(recent);
        if shared.net.waiting() {
            let now = if recent != 0 { recent } else { nanotime() };
            if now.saturating_sub(last_poll) >= net_slice_ns() {
                shared.net.poll(Some(std::time::Duration::ZERO), parking);
                last_poll = now;
            }
        }
        recent = 0;

        // Alternate under load so neither a hot transport nor an always
        // runnable statement can starve the other; the goroutines that were
        // runnable before one of them readied the transport go first
        // ([`LocalSched::transport_readied`]).
        let first = sched.goroutines_first.get();
        let mut runnable = if io_turn && first == 0 { shared.io.take(None) } else { None };
        let g = if runnable.is_none() {
            sched.start_own_unstarted_in_order();
            sched.pick()
        } else {
            None
        };
        if first != 0 {
            sched.goroutines_first.set(if g.is_some() { first - 1 } else { 0 });
        }
        if g.is_none() && runnable.is_none() {
            if sched.start_unstarted() {
                continue;
            }
            runnable = shared.io.take(None).or_else(|| {
                // How long this worker has found nothing of its own to run.
                let idle_for = match sched.idle_since.get() {
                    0 => 0,
                    since => nanotime().saturating_sub(since),
                };
                workers.poll_busy(shared, idle_for);
                workers.steal_io(shared, idle_for)
            });
        }
        if g.is_some() || runnable.is_some() {
            sched.idle_since.set(0);
            io_turn = g.is_some();
            if let Some(g) = g {
                sched.note_pick();
                recent = run_g(sched, g, current);
            } else if let Some(task) = runnable {
                reconcile_entered(&[]);
                task.run();
            }
            if shared.runq_len.load(Ordering::Relaxed) != 0 || !shared.io.is_empty() {
                shared.wake_thief(if recent != 0 { recent } else { nanotime() });
            }
            continue;
        }
        match sched.spin_for_work() {
            Spin::Found => continue,
            Spin::Yield => {
                if shared.net.waiting() {
                    shared.net.poll(Some(std::time::Duration::ZERO), parking);
                }
                last_poll = nanotime();
                continue;
            }
            Spin::Park => {}
        }
        shared.idle.store(true, Ordering::SeqCst);
        parking.state.store(PARKED, Ordering::SeqCst);
        if !parking.pending.load(Ordering::SeqCst)
            && shared.io.is_empty()
            && !workers.shared.iter().any(|victim| victim.starving(nanotime(), steal_after_ns()))
        {
            let wait = shared.timers.remaining();
            let parked_at = nanotime();
            // With a socket to wait for, sleep in the selector: the kernel
            // wakes this thread for its own sockets. Without one, park.
            let polled = shared.net.waiting() && shared.net.poll(wait, parking);
            if !polled && !parking.pending.load(Ordering::SeqCst) {
                match wait {
                    Some(wait) => std::thread::park_timeout(wait),
                    None => std::thread::park(),
                }
            }
            last_poll = nanotime();
            shared.ledger.parked(last_poll.saturating_sub(parked_at));
        }
        parking.state.store(RUNNING_WORKER, Ordering::SeqCst);
        shared.idle.store(false, Ordering::SeqCst);
    }
}

/// Go `execute`: one poll of a goroutine. Returns the clock as it ended.
fn run_g(sched: &LocalSched, g: Arc<G>, current: &Cell<*const Running>) -> u64 {
    g.set_state(G_RUNNING);
    if crate::sched_latency::on() {
        let woken_at = g.woken_at.swap(0, Ordering::Acquire);
        if woken_at != 0 {
            let kind = match g.woken_kind.load(Ordering::Relaxed) {
                0 => crate::sched_latency::Kind::Local,
                1 => crate::sched_latency::Kind::RemoteRunning,
                _ => crate::sched_latency::Kind::RemoteParked,
            };
            crate::sched_latency::record(kind, woken_at);
        }
    }
    // SAFETY: on the owning worker thread; the poll does not reach these
    // fields (a wake only moves `state` and the entry's `Arc`).
    let (task, waker) = unsafe { (&mut *g.task.get(), &*g.waker.get()) };
    let (Some(task), Some(waker)) = (task.as_mut(), waker.as_ref()) else { return 0 };
    let mut cx = Context::from_waker(waker);
    sched.polling.set(true);
    let long = g.long_poll.expected();
    let started = sched.shared.ledger.mark(nanotime(), long, || sched.shared.thread_cpu().map(|cpu| (cpu, nanotime())));
    let (polled, ended) = task.resume(&mut cx, current, g.tenant.load(Ordering::Relaxed), started);
    g.note_run(ended.saturating_sub(started));
    g.long_poll.note(long, ended.saturating_sub(started));
    sched.polling.set(false);
    match polled {
        Poll::Ready(()) => {
            g.set_state(G_DONE);
            // SAFETY: as above; the goroutine returned, nothing polls it again.
            let (task, waker) = unsafe { ((*g.task.get()).take(), (*g.waker.get()).take()) };
            if let Some(task) = task {
                cache_stack(task);
            }
            drop(waker);
            sched.spare.set(Some(g));
        }
        // Go `Gosched`: behind the others, without a wake.
        Poll::Pending if task.running.yielded.replace(false) => {
            g.set_state(G_QUEUED);
            sched.push(g);
        }
        Poll::Pending if g.state() == G_RUNNING_WOKEN => {
            // Woken during the poll by itself (a hand-off it made).
            g.set_state(G_QUEUED);
            sched.push(g);
        }
        Poll::Pending => g.set_state(G_IDLE),
    }
    ended
}

/// Calls `f` with the waker of the caller: the running goroutine's, or the
/// thread's (unparks it).
pub(crate) fn with_current_waker<R>(f: impl FnOnce(&Waker) -> R) -> R {
    let running = running();
    if !running.is_null() {
        // SAFETY: the running goroutine's state and entry outlive this call;
        // the entry's waker is read on its owning thread.
        let g = unsafe { (*running).g.get() };
        if !g.is_null() {
            if let Some(waker) = unsafe { (*(*g).waker.get()).as_ref() } {
                return f(waker);
            }
        }
    }
    thread_local! {
        static THREAD_WAKER: Waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
    }
    THREAD_WAKER.with(f)
}

/// Go `sync_runtime_canSpin`'s local half: the running goroutine's worker
/// has nothing else to run (its run queues, `runnext` and unstarted
/// goroutines are empty), so a waiter may spin instead of parking. Off a
/// goroutine a thread may always spin.
pub(crate) fn can_spin() -> bool {
    if !is_goroutine() {
        return true;
    }
    SCHED.with(|sched| {
        sched.get().is_none_or(|sched| {
            // SAFETY: owner-only and a leaf read; the caller is the running
            // goroutine on this worker.
            let idle_queues = unsafe {
                (*sched.queues.get()).iter().all(VecDeque::is_empty)
                    && (*sched.short.get()).is_empty()
                    && (*sched.runnext.get()).is_none()
            };
            idle_queues && sched.shared.runq_len.load(Ordering::Relaxed) == 0 && !sched.shared.has_injected()
        })
    })
}

/// The running goroutine's own channel waiter, if it has one between waits
/// (`None` off a goroutine, or while it is in use).
pub(crate) fn take_goroutine_waiter() -> Option<Arc<crate::chan::Waiter>> {
    let running = running();
    if running.is_null() {
        return None;
    }
    // SAFETY: the running goroutine's state outlives this call.
    unsafe { (*running).waiter.take() }
}

/// Keeps `waiter`, set to wake the running goroutine and not queued
/// anywhere, as the goroutine's own; gives it back off a goroutine or when
/// the goroutine already keeps one.
pub(crate) fn keep_goroutine_waiter(waiter: Arc<crate::chan::Waiter>) -> Option<Arc<crate::chan::Waiter>> {
    let running = running();
    if running.is_null() {
        return Some(waiter);
    }
    // SAFETY: as in `take_goroutine_waiter`.
    let slot = unsafe { &(*running).waiter };
    match slot.take() {
        None => {
            slot.set(Some(waiter));
            None
        }
        Some(kept) => {
            slot.set(Some(kept));
            Some(waiter)
        }
    }
}

/// Go `gopark` for a goroutine whose waker is already registered: suspends
/// it until a wake.
pub(crate) fn park_current() {
    suspend_running(running());
}

/// The running goroutine's class; `Normal` off a goroutine.
#[must_use]
pub fn priority() -> Priority {
    let running = running();
    if running.is_null() {
        return Priority::Normal;
    }
    // SAFETY: the running goroutine's state and entry outlive this call.
    let g = unsafe { (*running).g.get() };
    if g.is_null() {
        return Priority::Normal;
    }
    // SAFETY: as above.
    match unsafe { &*g }.priority.load(Ordering::Relaxed) {
        0 => Priority::High,
        1 => Priority::Normal,
        _ => Priority::Low,
    }
}

/// Tests hold sysmon's wake of deferred entries to see that nothing else
/// wakes the worker.
#[cfg(test)]
static HOLD_DEFERRED_WAKES: AtomicBool = AtomicBool::new(false);

fn deferred_wakes_held() -> bool {
    #[cfg(test)]
    return HOLD_DEFERRED_WAKES.load(Ordering::Relaxed);
    #[cfg(not(test))]
    false
}

/// Marks the running goroutine's wakes from other threads as deferred: they
/// queue it on its worker without waking the worker if it is parked; the
/// worker runs it at its next turn, and sysmon wakes a parked worker within
/// its period. For a background loop fed once per statement from every
/// worker (a usage collector's merge loop): Go readies such a goroutine on
/// the sender's P at no cost, while here it stays on its worker and every
/// send would wake that thread through the kernel. A no-op off a goroutine.
pub fn defer_remote_wakes() {
    let running = running();
    if running.is_null() {
        return;
    }
    // SAFETY: the running goroutine's state and entry outlive this call.
    let g = unsafe { (*running).g.get() };
    if !g.is_null() {
        // SAFETY: as above.
        unsafe { &*g }.deferred.store(true, Ordering::Relaxed);
    }
}

/// Sets the running goroutine's class (from its next wake on); goroutines
/// it starts with [`spawn_local`] inherit it. A no-op off a goroutine.
pub fn set_priority(priority: Priority) {
    let running = running();
    if running.is_null() {
        return;
    }
    // SAFETY: the running goroutine's state and entry outlive this call.
    let g = unsafe { (*running).g.get() };
    if !g.is_null() {
        // SAFETY: as above.
        unsafe { &*g }.priority.store(priority as u8, Ordering::Relaxed);
    }
}

thread_local! {
    /// The tenant of a plain thread ([`set_tenant`] off a goroutine): the
    /// goroutines it starts inherit it.
    static THREAD_TENANT: Cell<u16> = const { Cell::new(crate::tenant::UNTAGGED) };
}

/// Sets the tenant ([`crate::tenant`]) the running goroutine works for:
/// its CPU from here on is charged to `slot`, and the goroutines it starts
/// ([`go`], [`spawn_local`], [`spawn`]) inherit it. Off a goroutine it sets
/// the thread's tenant, which the goroutines the thread starts inherit.
pub fn set_tenant(slot: crate::tenant::TenantSlot) {
    let slot = u16::try_from(crate::tenant::index(slot)).unwrap_or(crate::tenant::UNTAGGED);
    let running = running();
    if running.is_null() {
        THREAD_TENANT.with(|tenant| tenant.set(slot));
        return;
    }
    // SAFETY: the running goroutine's state and entry outlive this call.
    let g = unsafe { (*running).g.get() };
    if g.is_null() {
        return;
    }
    // SAFETY: as above.
    let previous = unsafe { &*g }.tenant.swap(slot, Ordering::Relaxed);
    if previous == slot {
        return;
    }
    // The poll so far goes to the previous tenant, the rest to `slot`: the
    // running poll is this goroutine's, on its own worker. The tick is
    // even while the ledger, start and tenant change, and odd again after:
    // sysmon's read of them retries (a sequence lock).
    // SAFETY: as above.
    let shared = unsafe { &*(*running).shared };
    let now = nanotime();
    #[cfg(test)]
    reference::split(usize::from(previous));
    let used = shared.ledger.poll_cost(now, || shared.thread_cpu());
    let tick = shared.schedtick.load(Ordering::Relaxed);
    shared.schedtick.store(tick + 1, Ordering::Relaxed);
    shared.ledger.add(previous, used);
    shared.ledger.poll_started.store(now, Ordering::Release);
    shared.ledger.poll_tenant.store(slot, Ordering::Release);
    shared.schedtick.store(tick + 2, Ordering::Release);
}

/// The tenant [`enter_tenant`] set, until dropped: then the caller's
/// previous tenant again. Bound to the goroutine or thread that entered it.
#[must_use = "the caller leaves the tenant when the scope drops"]
pub struct TenantScope {
    previous: crate::tenant::TenantSlot,
    _bound: std::marker::PhantomData<*const ()>,
}

impl Drop for TenantScope {
    fn drop(&mut self) {
        set_tenant(self.previous);
    }
}

/// [`set_tenant`] for a scope: the caller works for `slot` until the
/// returned scope drops.
pub fn enter_tenant(slot: crate::tenant::TenantSlot) -> TenantScope {
    let previous = tenant();
    set_tenant(slot);
    TenantScope { previous, _bound: std::marker::PhantomData }
}

/// The tenant the caller works for: the running goroutine's, else the
/// thread's ([`set_tenant`]).
#[must_use]
pub fn tenant() -> crate::tenant::TenantSlot {
    let running = running();
    if running.is_null() {
        return THREAD_TENANT.with(Cell::get);
    }
    // SAFETY: the running goroutine's state and entry outlive this call.
    let g = unsafe { (*running).g.get() };
    if g.is_null() {
        return crate::tenant::UNTAGGED;
    }
    // SAFETY: as above.
    unsafe { &*g }.tenant.load(Ordering::Relaxed)
}

/// How often the calling goroutine's worker read its CPU clock for the
/// tenant ledger.
#[cfg(test)]
pub(crate) fn clock_reads() -> u64 {
    SCHED.with(|sched| sched.get().expect("a goroutine runs on a worker").shared.ledger.reads.load(Ordering::Relaxed))
}

/// The test build's reference for the tenant ledger: the worker thread's
/// own CPU clock read around every poll.
#[cfg(test)]
mod reference {
    use std::cell::Cell;
    use std::sync::atomic::Ordering;

    thread_local! {
        static STARTED: Cell<u64> = const { Cell::new(0) };
    }

    fn thread_cpu_ns() -> u64 {
        let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        // SAFETY: `time` is a valid out-parameter.
        unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) };
        u64::try_from(time.tv_sec).unwrap_or(0) * 1_000_000_000 + u64::try_from(time.tv_nsec).unwrap_or(0)
    }

    pub(super) fn start() {
        STARTED.with(|started| started.set(thread_cpu_ns()));
    }

    pub(super) fn end(tenant: usize) {
        let used = thread_cpu_ns().saturating_sub(STARTED.with(Cell::get));
        crate::tenant::REFERENCE_NS[tenant].fetch_add(used, Ordering::Relaxed);
    }

    /// A poll changing tenant: the part so far to `previous`.
    pub(super) fn split(previous: usize) {
        end(previous);
        start();
    }
}

/// Each tenant's ledger time on `shared` so far (polls that ended) into
/// `wall`, and the running poll (part), if any, as of the returned
/// [`nanotime`] (Go-style sequence lock on `schedtick`: a read that raced a
/// poll's start, end or tenant change is retried; after a few races the
/// running poll is left for the next look).
fn read_tenant_wall(shared: &Shared, slots: usize, wall: &mut Vec<u64>) -> (Option<crate::tenant::RunningPoll>, u64) {
    let mut now = nanotime();
    for _ in 0..4 {
        let tick = shared.schedtick.load(Ordering::Acquire);
        let running = (tick % 2 == 1).then(|| crate::tenant::RunningPoll {
            tick,
            started: shared.ledger.poll_started.load(Ordering::Acquire),
            tenant: crate::tenant::index(shared.ledger.poll_tenant.load(Ordering::Acquire)),
        });
        wall.clear();
        wall.extend(shared.ledger.wall[..slots].iter().map(|wall| wall.load(Ordering::Acquire)));
        now = nanotime();
        if shared.schedtick.load(Ordering::Relaxed) == tick {
            return (running, now);
        }
    }
    (None, now)
}

/// A future a [`Dedicated`] thread runs.
pub type DedicatedJob = Pin<Box<dyn Future<Output = ()> + Send>>;

/// A thread of its own that runs futures as local tasks of a current-thread
/// runtime for background services. It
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
        let tracked = name.to_owned();
        std::thread::Builder::new().name(name.to_owned()).spawn(move || {
            // Its CPU serves every tenant: counted on its own.
            crate::tenant::track_shared_thread(&tracked);
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("dedicated runtime");
            tokio::task::LocalSet::new().block_on(&runtime, async move {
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
    next_io: AtomicUsize,
    shared: Vec<Arc<Shared>>,
    /// Workers spinning for work now (Go `sched.nmspinning`).
    spinning: AtomicUsize,
}

/// Go `runtime.GOMAXPROCS(0)`: the count [`set_gomaxprocs`] set, else the
/// `GOMAXPROCS` environment variable when it is a positive integer, else the
/// available parallelism; the default is read once, as Go reads it at
/// startup.
#[must_use]
pub fn gomaxprocs() -> usize {
    match PROCS.load(Ordering::Acquire) {
        0 => {
            let procs = std::env::var("GOMAXPROCS")
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .filter(|procs| *procs > 0)
                .unwrap_or_else(default_gomaxprocs);
            match PROCS.compare_exchange(0, procs, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => procs,
                Err(set) => set,
            }
        }
        procs => procs,
    }
}

/// [`gomaxprocs`]' count; 0 until it is first read or set.
static PROCS: AtomicUsize = AtomicUsize::new(0);

/// Set when the workers are created: their number is fixed from then on.
static WORKERS_CREATED: AtomicBool = AtomicBool::new(false);

/// Go `runtime.GOMAXPROCS(n)` for a positive `n`: sets the count and returns
/// the previous one. Go `main` calls it at startup (automaxprocs, the config
/// file's `max-procs`, the CPU affinity list), before the server starts.
///
/// Go resizes a running scheduler. This one creates its workers when the
/// first goroutine starts and keeps that many, so a call after that changes
/// nothing.
pub fn set_gomaxprocs(procs: usize) -> usize {
    let previous = gomaxprocs();
    if procs > 0 && !WORKERS_CREATED.load(Ordering::Acquire) {
        PROCS.store(procs, Ordering::Release);
    }
    previous
}

/// Go `runtime.defaultGOMAXPROCS`: the CPUs the process may run on, lowered
/// to its cgroup's CPU limit rounded up (at least 2). Rust's
/// `available_parallelism` rounds the limit down. This is the runtime's
/// default only: a pod limited to 14.23 CPUs gets 15 here, and Go TiDB's
/// `main` then sets 14 (automaxprocs rounds down), through
/// [`set_gomaxprocs`].
fn default_gomaxprocs() -> usize {
    crate::cgroup::adjust_cgroup_gomaxprocs(cpu_count(), crate::cgroup::cpu_limit())
}

/// Go `getCPUCount`: the CPUs this thread may run on (`sched_getaffinity`).
fn cpu_count() -> usize {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: a zeroed `cpu_set_t` is a valid empty set, and the call
        // writes at most its size.
        let count = unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            if libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) == 0 {
                libc::CPU_COUNT(&set)
            } else {
                0
            }
        };
        if let Ok(count @ 1..) = usize::try_from(count) {
            return count;
        }
    }
    std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
}

fn workers() -> &'static Workers {
    static WORKERS: OnceLock<Workers> = OnceLock::new();
    WORKERS.get_or_init(|| {
        WORKERS_CREATED.store(true, Ordering::Release);
        let shared = (0..gomaxprocs())
            .map(|index| {
                let shared = Arc::new(Shared {
                    index,
                    net: netpoll::Netpoll::new().expect("a worker's socket selector"),
                    io: IoQueue::default(),
                    timers: Arc::default(),
                    inject: Mutex::new(VecDeque::new()),
                    injected: AtomicBool::new(false),
                    wakes: AtomicPtr::new(std::ptr::null_mut()),
                    placed: AtomicUsize::new(0),
                    connections: AtomicUsize::new(0),
                    busy_permille: AtomicU32::new(0),
                    spun_ns: AtomicU64::new(0),
                    measured_at: AtomicU64::new(0),
                    picks: AtomicU64::new(0),
                    picks_waiting: AtomicU64::new(0),
                    schedtick: AtomicU64::new(0),
                    preempt: AtomicBool::new(false),
                    running_at: AtomicPtr::new(std::ptr::null_mut()),
                    thread: OnceLock::new(),
                    runq: Mutex::new(VecDeque::new()),
                    runq_len: AtomicUsize::new(0),
                    idle: AtomicBool::new(false),
                    thief_woken_at: AtomicU64::new(0),
                    netpoll: AtomicBool::new(false),
                    ledger: crate::tenant::Ledger::default(),
                });
                let worker = Arc::clone(&shared);
                std::thread::Builder::new()
                    .name(format!("goroutine-worker-{index}"))
                    .spawn(move || run_worker(worker))
                    .expect("goroutine worker thread");
                shared
            })
            .collect::<Vec<_>>();
        let watched = shared.clone();
        std::thread::Builder::new()
            .name("goroutine-sysmon".to_owned())
            .spawn(move || sysmon(&watched))
            .expect("goroutine sysmon thread");
        Workers { shared, next_io: AtomicUsize::new(0), spinning: AtomicUsize::new(0) }
    })
}

/// Where [`spawn`] places a goroutine: the worker with the fewest placed
/// goroutines, the less busy one among those, off the connection workers
/// while another is left. Go never leaves a runnable goroutine waiting while
/// a P is idle: `wakep` wakes an idle P that steals it. A goroutine here
/// cannot move once it runs, so placement spreads instead.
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
        .min_by_key(|shared| {
            (shared.netpoll.load(Ordering::Relaxed), shared.placed.load(Ordering::Relaxed), load(shared))
        })
        .expect("at least one worker")
}

/// Prefer other workers for new stackful goroutines when a caller
/// explicitly requests a worker for a pinned network loop. Shared I/O
/// tasks are free to run on any worker, including this one.
pub fn reserve_worker_for_netpoll() {
    SCHED.with(|sched| {
        if let Some(local) = sched.get() {
            local.shared.netpoll.store(true, Ordering::Relaxed);
        }
    });
}

/// A thread's CPU clock, read from another thread (sysmon).
pub(crate) struct ThreadCpu {
    #[cfg(target_os = "macos")]
    port: libc::mach_port_t,
    #[cfg(target_os = "linux")]
    clock: Option<libc::clockid_t>,
}

#[cfg(target_os = "linux")]
unsafe extern "C" {
    // glibc and musl export it; libc declares it for other Unixes only.
    fn pthread_getcpuclockid(thread: libc::pthread_t, clock: *mut libc::clockid_t) -> libc::c_int;
}

impl ThreadCpu {
    /// The calling thread's clock.
    pub(crate) fn current() -> Self {
        #[cfg(target_os = "macos")]
        {
            // SAFETY: no preconditions; the port names the calling thread.
            Self { port: unsafe { libc::pthread_mach_thread_np(libc::pthread_self()) } }
        }
        #[cfg(target_os = "linux")]
        {
            let mut clock: libc::clockid_t = 0;
            // SAFETY: `clock` is a valid out-parameter.
            let status = unsafe { pthread_getcpuclockid(libc::pthread_self(), &mut clock) };
            Self { clock: (status == 0).then_some(clock) }
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        {
            Self {}
        }
    }

    /// CPU time the thread has used, in nanoseconds; `None` if unknown.
    pub(crate) fn nanos(&self) -> Option<u64> {
        #[cfg(target_os = "macos")]
        {
            // SAFETY: plain-old-data out-parameter of the documented layout.
            let mut info: libc::thread_basic_info = unsafe { std::mem::zeroed() };
            let mut count = libc::THREAD_BASIC_INFO_COUNT;
            // SAFETY: `info` holds `count` integers; the port is a live thread's.
            let status = unsafe {
                libc::thread_info(
                    self.port,
                    libc::THREAD_BASIC_INFO as libc::thread_flavor_t,
                    std::ptr::from_mut(&mut info).cast(),
                    &mut count,
                )
            };
            if status != 0 {
                return None;
            }
            let micros = |time: libc::time_value_t| {
                u64::try_from(time.seconds).unwrap_or(0) * 1_000_000 + u64::try_from(time.microseconds).unwrap_or(0)
            };
            Some((micros(info.user_time) + micros(info.system_time)) * 1000)
        }
        #[cfg(target_os = "linux")]
        {
            let clock = self.clock?;
            let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
            // SAFETY: `time` is a valid out-parameter.
            if unsafe { libc::clock_gettime(clock, &mut time) } != 0 {
                return None;
            }
            Some(u64::try_from(time.tv_sec).unwrap_or(0) * 1_000_000_000 + u64::try_from(time.tv_nsec).unwrap_or(0))
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        {
            None
        }
    }
}

/// Go `sysmon`'s period here (Go adapts 20 us .. 10 ms; 10 ms is its idle
/// step and the goroutine time slice, `forcePreemptNS`).
const SYSMON_PERIOD: std::time::Duration = std::time::Duration::from_millis(10);
/// A worker blocked in the OS this long with goroutines waiting to run is
/// reported.
const BLOCKED_REPORT: std::time::Duration = std::time::Duration::from_secs(1);
/// In debug builds (tests), a worker blocked this long aborts the process:
/// a deadlock fails at once with its location instead of at the test
/// runner's timeout.
const BLOCKED_ABORT: std::time::Duration = std::time::Duration::from_secs(20);

/// Go `sysmon`: one thread watching the workers every [`SYSMON_PERIOD`].
/// - Preemption (Go `retake`/`preemptone`): a poll still running since the
///   last look sets the worker's preempt flag.
/// - Load: the worker thread's CPU time over wall time, for [`place`].
/// - Blocking: a poll still running while the thread used almost no CPU and
///   goroutines on the worker were woken means a goroutine blocked its
///   worker in the OS (a thread-blocking wait the port must not use, see
///   scripts/go-blocking-audit.py): reported with where it was started.
/// Whether goroutines wait for workers ([`saturated`]).
static SATURATED: AtomicBool = AtomicBool::new(false);
/// The workers count as saturated from this many goroutines left waiting
/// behind the one a worker picks, on average (in thousandths), until the
/// average falls to half of it.
const SATURATED_FROM: u64 = 1500;
/// A worker publishes its backlog every this many picks
/// ([`LocalSched::note_pick`]).
const BACKLOG_PICKS: u32 = 64;

/// Whether goroutines are waiting for workers: over the last ~100 ms a
/// worker that picked a goroutine left more than one other runnable behind
/// it, on average. The workers then never go idle, so a hand-off between
/// two of them costs no thread wake, and work that saves CPU at that price
/// pays (one batch queue per store for all workers: 256 sysbench threads
/// 89k -> 101k QPS). A worker's CPU share does not tell this: at 64 threads
/// the workers are 90% busy and still idle between requests, where the same
/// hand-offs cost 9%.
pub fn saturated() -> bool {
    SATURATED.load(Ordering::Relaxed)
}

fn sysmon(workers: &[Arc<Shared>]) {
    struct Seen {
        tick: u64,
        cpu: Option<u64>,
        spun: u64,
        at: std::time::Instant,
        blocked: std::time::Duration,
        reported: bool,
    }
    let mut seen: Vec<Seen> = workers
        .iter()
        .map(|_| Seen { tick: 0, cpu: None, spun: 0, at: std::time::Instant::now(), blocked: std::time::Duration::ZERO, reported: false })
        .collect();
    let mut charges: Vec<crate::tenant::WorkerCharge> = workers.iter().map(|_| Default::default()).collect();
    let mut ledger = Vec::new();
    let mut ticks = 0u64;
    let mut backlog = 0u64;
    let (mut seen_picks, mut seen_waiting) = (0u64, 0u64);
    loop {
        std::thread::sleep(SYSMON_PERIOD);
        ticks += 1;
        let (mut picks, mut waiting) = (0u64, 0u64);
        if ticks % STACK_POOL_TRIM_TICKS == 0 {
            trim_stack_pool();
        }
        if ticks % 1000 == 0 {
            crate::block_profile::dump();
            crate::sched_latency::dump();
            let (zero, waiting) = netpoll::take_poll_counts();
            if crate::sched_latency::on() {
                // Over the last 1000 sysmon ticks (10 s).
                eprintln!("goroutine-netpoll zero_time={zero} waiting={waiting}");
            }
        }
        let tenants = crate::tenant::len();
        for (index, ((shared, seen), charge)) in workers.iter().zip(&mut seen).zip(&mut charges).enumerate() {
            let Some(thread) = shared.thread.get() else { continue };
            let now = std::time::Instant::now();
            let wall = now.duration_since(seen.at);
            let tick = shared.schedtick.load(Ordering::Acquire);
            let (running, read_at) = read_tenant_wall(shared, tenants, &mut ledger);
            let cpu = thread.cpu.nanos();
            // The period's CPU to the tenants polled in it (all of it: idle
            // spinning is unattributed).
            let period = cpu.zip(seen.cpu).map(|(cpu, before)| cpu.saturating_sub(before));
            charge.charge(&ledger, period, running, read_at);
            let spun = shared.spun_ns.load(Ordering::Relaxed);
            // Idle spinning is not goroutine work.
            let spun_since = spun.saturating_sub(seen.spun);
            let used = period.map(|period| period.saturating_sub(spun_since));
            if let Some(used) = used {
                let wall_ns = u64::try_from(wall.as_nanos()).unwrap_or(u64::MAX).max(1);
                let permille = (u128::from(used) * 1000 / u128::from(wall_ns)).min(1000);
                shared.busy_permille.store(u32::try_from(permille).unwrap_or(1000), Ordering::Relaxed);
                shared.measured_at.store(clock_ms(), Ordering::Relaxed);
            }
            picks += shared.picks.load(Ordering::Relaxed);
            waiting += shared.picks_waiting.load(Ordering::Relaxed);
            let same_poll = tick % 2 == 1 && tick == seen.tick;
            if same_poll {
                shared.preempt.store(true, Ordering::Relaxed);
                // A mobile HTTP/2 task may have armed a timer here before
                // this goroutine occupied the worker. Its wake can be
                // processed elsewhere, even if this worker cannot yield.
                shared.timers.fire(0);
            }
            // Go sysmon: "poll network if not polled for more than 10ms".
            // A worker held by one long poll does not reach its selector;
            // the transport tasks this readies can run on an idle worker.
            let now_ns = nanotime();
            shared.net.poll_overdue(now_ns, u64::try_from(SYSMON_PERIOD.as_nanos()).unwrap_or(u64::MAX));
            // A worker held by one long poll cannot wake a thief for the
            // goroutines and transport tasks queued behind it.
            shared.wake_thief(now_ns);
            // A deferred wake (`defer_remote_wakes`) waits at most a period.
            if shared.has_injected() && !deferred_wakes_held() {
                shared.wake_worker();
            }
            let off_cpu = used.is_some_and(|used| u128::from(used) * 10 < wall.as_nanos());
            if same_poll && off_cpu && thread.parking.pending.load(Ordering::SeqCst) {
                seen.blocked += wall;
            } else {
                seen.blocked = std::time::Duration::ZERO;
                seen.reported = false;
            }
            if seen.blocked >= BLOCKED_REPORT && !seen.reported {
                seen.reported = true;
                report_blocked(index, shared, seen.blocked);
            }
            if cfg!(debug_assertions) && seen.blocked >= BLOCKED_ABORT {
                report_blocked(index, shared, seen.blocked);
                eprintln!("goroutine-sysmon: aborting (debug build): a goroutine worker is deadlocked");
                std::process::abort();
            }
            seen.tick = tick;
            seen.cpu = cpu;
            seen.spun = spun;
            seen.at = now;
        }
        // Smoothed over ~8 periods, with hysteresis: what a request path
        // picks from it should not flap. Idle workers pick nothing, which
        // counts as nobody waiting.
        let (new_picks, new_waiting) = (picks.saturating_sub(seen_picks), waiting.saturating_sub(seen_waiting));
        (seen_picks, seen_waiting) = (picks, waiting);
        let sample = if new_picks == 0 { 0 } else { new_waiting * 1000 / new_picks };
        backlog = (backlog * 7 + sample) / 8;
        let from = config::tunables().saturated_from;
        if backlog >= from {
            SATURATED.store(true, Ordering::Relaxed);
        } else if backlog <= from / 2 {
            SATURATED.store(false, Ordering::Relaxed);
        }
    }
}

/// Reports [`sysmon`] made of a blocked worker ([`report_blocked`]).
static BLOCKED_REPORTS: AtomicU64 = AtomicU64::new(0);

fn report_blocked(index: usize, shared: &Shared, blocked: std::time::Duration) {
    BLOCKED_REPORTS.fetch_add(1, Ordering::Relaxed);
    let at = shared.running_at.load(Ordering::Relaxed);
    // SAFETY: only ever a `&'static Location` or null.
    let at = unsafe { at.as_ref() }.map_or_else(|| "?".to_owned(), ToString::to_string);
    eprintln!(
        "goroutine-sysmon: goroutine-worker-{index} has been blocked in the OS for {blocked:?} with goroutines \
         waiting to run; the blocking goroutine was started at {at} (a thread-blocking wait on a goroutine; \
         `sample` the process for the stack)"
    );
}

/// Go `go f()` for a goroutine that runs for a while (a connection): it is
/// placed on a worker ([`place`]) and stays there, on a stack of
/// `stack_bytes` (reserved address space, committed as touched).
///
/// # Errors
///
/// None today; kept for the stack reservation's failure, reported when the
/// goroutine starts.
#[track_caller]
pub fn spawn<F, T>(stack_bytes: usize, f: F) -> std::io::Result<JoinHandle<T>>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    spawn_on(Arc::clone(place(workers())), stack_bytes, f)
}

/// An OS thread whose handle is a goroutine's [`JoinHandle`]: a goroutine
/// that joins it suspends instead of blocking its worker thread, so a thread
/// that needs that worker (a session goroutine pinned to it) still finishes.
/// For work that must keep its own thread (it blocks in the OS), started from
/// or joined by goroutines.
pub fn spawn_thread<F, T>(builder: std::thread::Builder, f: F) -> std::io::Result<JoinHandle<T>>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let (job, handle) = with_result(f);
    builder.spawn(job)?;
    Ok(handle)
}

#[track_caller]
fn spawn_on<F, T>(shared: Arc<Shared>, stack_bytes: usize, f: F) -> std::io::Result<JoinHandle<T>>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let (job, handle) = with_result(f);
    shared.placed.fetch_add(1, Ordering::Relaxed);
    let home = Arc::clone(&shared);
    let job = move || {
        job();
        home.placed.fetch_sub(1, Ordering::Relaxed);
    };
    shared.inject(Inject::Spawn(Box::new(job), stack_bytes, Location::caller(), tenant()));
    Ok(handle)
}

/// Go `go s.onConn(conn)`: a client connection's goroutine, placed on the
/// worker that hosts the fewest connections (the less busy one among
/// those). Go never leaves a runnable goroutine waiting while a P is idle;
/// a goroutine here cannot move once it runs, so connections spread one to
/// a worker before any worker takes a second. Packed four to a worker, a
/// connection whose reply had arrived waited behind the worker's other
/// statements wherever a statement costs more CPU than a quarter of its
/// round trip (16 sysbench point-select connections on a 16-vCPU Xeon: the
/// caller resumed 125 us after TiKV's reply was in, Go 4.5 us; 0.68 ms a
/// query against 0.47 ms at one connection per worker).
/// The connection handler and its read loop stay together.
///
/// # Errors
///
/// None today (see [`spawn`]).
#[track_caller]
pub fn spawn_connection<F, T>(stack_bytes: usize, f: F) -> std::io::Result<JoinHandle<T>>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let workers = workers();
    let now = clock_ms();
    let load = |shared: &Shared| {
        if now.saturating_sub(shared.measured_at.load(Ordering::Relaxed)) > 20 {
            0
        } else {
            shared.busy_permille.load(Ordering::Relaxed)
        }
    };
    let shared = workers
        .shared
        .iter()
        .min_by_key(|shared| (shared.connections.load(Ordering::Relaxed), load(shared)))
        .expect("at least one worker");
    shared.connections.fetch_add(1, Ordering::Relaxed);
    // Other placed goroutines prefer the workers without connections.
    shared.netpoll.store(true, Ordering::Relaxed);
    /// Counts the connection out when its goroutine ends, however it ends.
    struct Live(Arc<Shared>);
    impl Drop for Live {
        fn drop(&mut self) {
            self.0.connections.fetch_sub(1, Ordering::Relaxed);
        }
    }
    let live = Live(Arc::clone(shared));
    spawn_on(Arc::clone(shared), stack_bytes, move || {
        let _live = live;
        f()
    })
}

/// Go `go f()` for a goroutine's helper that may run anywhere (an executor's
/// workers): queued unstarted on the caller's worker, which runs it when it
/// has nothing else, so a short statement's helpers share its thread; an
/// idle worker takes it once it waited [`STEAL_AFTER_NS`] (Go `runqsteal`),
/// so a long one's run in parallel. Off a goroutine it is [`spawn`].
///
/// # Errors
///
/// None today (see [`spawn`]).
#[track_caller]
pub fn go<F, T>(stack_bytes: usize, f: F) -> std::io::Result<JoinHandle<T>>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    if !is_goroutine() {
        return spawn(stack_bytes, f);
    }
    let (job, handle) = with_result(f);
    let job = Box::new(job);
    let spawned_at = Location::caller();
    let priority = priority() as u8;
    let tenant = tenant();
    WORKER.with(|worker| {
        let shared = &worker.get().expect("a goroutine runs on a worker").shared;
        let mut runq = shared.runq.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        runq.push_back(Unstarted { job, stack_bytes, spawned_at, priority, tenant, queued_at: nanotime() });
        shared.runq_len.store(runq.len(), Ordering::Release);
    });
    Ok(handle)
}

/// [`go`] for a goroutine nobody joins (Go's `go f()` with nothing
/// waiting on it): no result slot is built and handed back. A panic ends
/// the goroutine, after the panic hook reported it, as it does for a
/// [`JoinHandle`] that was dropped.
#[track_caller]
pub fn go_detached<F>(stack_bytes: usize, f: F) -> std::io::Result<()>
where
    F: FnOnce() + Send + 'static,
{
    if !is_goroutine() {
        return spawn(stack_bytes, f).map(drop);
    }
    let job: Box<dyn FnOnce() + Send> = Box::new(move || {
        let _ = catch_unwind(AssertUnwindSafe(f));
    });
    let spawned_at = Location::caller();
    let priority = priority() as u8;
    WORKER.with(|worker| {
        let shared = &worker.get().expect("a goroutine runs on a worker").shared;
        let mut runq = shared.runq.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        runq.push_back(Unstarted { job, stack_bytes, spawned_at, priority, tenant: tenant(), queued_at: nanotime() });
        shared.runq_len.store(runq.len(), Ordering::Release);
    });
    Ok(())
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
#[track_caller]
pub fn spawn_local<F, T>(stack_bytes: usize, f: F) -> std::io::Result<JoinHandle<T>>
where
    F: FnOnce() -> T + 'static,
    T: 'static,
{
    assert!(is_goroutine(), "spawn_local outside a goroutine");
    let (job, handle) = with_result(f);
    let task = task(job, stack_bytes, Location::caller())?;
    SCHED.with(|sched| {
        let sched = sched.get().expect("a goroutine runs on a worker");
        sched.push(G::new(task, priority() as u8, tenant(), sched));
    });
    Ok(handle)
}

/// [`spawn_local`] for a goroutine nobody joins: no result slot. A panic
/// ends the goroutine, as a dropped [`JoinHandle`]'s does.
#[track_caller]
pub fn spawn_local_detached<F>(stack_bytes: usize, f: F) -> std::io::Result<()>
where
    F: FnOnce() + 'static,
{
    assert!(is_goroutine(), "spawn_local outside a goroutine");
    let job = move || {
        let _ = catch_unwind(AssertUnwindSafe(f));
    };
    let task = task(job, stack_bytes, Location::caller())?;
    SCHED.with(|sched| {
        let sched = sched.get().expect("a goroutine runs on a worker");
        sched.push(G::new(task, priority() as u8, tenant(), sched));
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    const STACK: usize = 256 * 1024;

    /// Go dials `:4000` on the local machine.
    #[test]
    fn no_host_is_the_local_machine() {
        let addrs = block_on(lookup_host("", 4000)).unwrap();
        assert!(!addrs.is_empty() && addrs.iter().all(|addr| addr.ip().is_loopback() && addr.port() == 4000), "{addrs:?}");
    }

    /// Go `net.Resolver.lookupGroup`: callers that ask for one name together
    /// share one lookup and its answer, or its error; a later caller looks
    /// it up again.
    #[test]
    fn concurrent_lookups_of_a_name_share_one() {
        static CALLS: AtomicUsize = AtomicUsize::new(0);
        fn slow(name: &str) -> std::io::Result<Vec<std::net::SocketAddr>> {
            CALLS.fetch_add(1, Ordering::SeqCst);
            // Until every caller of the round waits.
            while LOOKUPS.lock().unwrap().iter().any(|(n, waiting)| n == name && waiting.len() < 8) {
                std::thread::sleep(Duration::from_millis(1));
            }
            if name == "missing.test" {
                return Err(std::io::Error::new(std::io::ErrorKind::NotFound, "no such host"));
            }
            Ok(vec!["10.0.0.7:0".parse().unwrap()])
        }
        let together = |name: &'static str| {
            let callers: Vec<_> = (0..8).map(|_| spawn(STACK, move || block_on(lookup_name(name, slow))).unwrap()).collect();
            callers.into_iter().map(|caller| caller.join().unwrap()).collect::<Vec<_>>()
        };
        for answer in together("store.test") {
            assert_eq!(answer.unwrap(), ["10.0.0.7:0".parse().unwrap()]);
        }
        assert_eq!(CALLS.load(Ordering::SeqCst), 1);
        for answer in together("missing.test") {
            let error = answer.unwrap_err();
            assert_eq!((error.kind(), error.to_string().as_str()), (std::io::ErrorKind::NotFound, "no such host"));
        }
        assert_eq!(CALLS.load(Ordering::SeqCst), 2);
        together("store.test");
        assert_eq!(CALLS.load(Ordering::SeqCst), 3);
        assert!(LOOKUPS.lock().unwrap().is_empty());
        // A name is resolved, and the port is each caller's own.
        let addrs = block_on(lookup_host("localhost", 4000)).unwrap();
        assert!(!addrs.is_empty() && addrs.iter().all(|addr| addr.port() == 4000 && addr.ip().is_loopback()));
    }

    #[test]
    fn an_address_is_looked_up_like_go() {
        for loopback in ["127.0.0.1", "::1"] {
            assert_eq!(block_on(lookup_addr(loopback)).unwrap(), ["localhost"]);
        }
        assert_eq!(block_on(lookup_addr("localhost")).unwrap_err().to_string(), "unrecognized address");
    }

    /// Go `runtime.GOMAXPROCS(n)` as `main` calls it before the server
    /// starts: the workers created afterwards are that many, and a later
    /// call leaves them.
    #[test]
    fn gomaxprocs_set_before_the_first_goroutine_is_the_worker_count() {
        if WORKERS_CREATED.load(Ordering::Acquire) {
            // Another test of this process started the workers (a runner
            // that shares one process between tests).
            return;
        }
        let default = gomaxprocs();
        assert_eq!(set_gomaxprocs(3), default);
        assert_eq!(gomaxprocs(), 3);
        assert_eq!(workers().shared.len(), 3);
        assert_eq!(set_gomaxprocs(5), 3);
        assert_eq!(gomaxprocs(), 3, "the workers exist: their count stays");
        assert_eq!(set_gomaxprocs(0), 3, "Go: n < 1 only reads");
    }

    /// One run stretched by the kernel (the worker's thread descheduled for
    /// milliseconds) does not turn a short goroutine into a long one, and a
    /// goroutine whose runs are long is long.
    #[test]
    fn one_stretched_run_leaves_a_short_goroutine_short() {
        // Runs of 3 us settle at 3 us.
        let mut short = 0;
        for _ in 0..40 {
            short = fold_run(short, 3_000);
        }
        assert!(short < SHORT_RUN_NS);
        // A 5 ms run among them: still short at once, not nine wakes later.
        let stretched = fold_run(short, 5_000_000);
        assert!(stretched < SHORT_RUN_NS, "average {stretched} ns after one stretched run");
        // Runs of 100 us are long, and stay long.
        let mut long = 0;
        for _ in 0..40 {
            long = fold_run(long, 100_000);
        }
        assert!(long >= SHORT_RUN_NS);
        assert!(fold_run(long, 3_000) >= SHORT_RUN_NS, "one short run does not make it short");
        // A long goroutine that turns short gets there in a few runs.
        let mut settled = long;
        for _ in 0..8 {
            settled = fold_run(settled, 3_000);
        }
        assert!(settled < SHORT_RUN_NS);
    }

    #[test]
    fn io_prefers_its_worker_until_the_steal_deadline() {
        let queue = IoQueue::default();
        let enqueue = || {
            let (runnable, task) = async_task::spawn(async {}, |_| unreachable!());
            task.detach();
            queue.push(runnable);
        };

        enqueue();
        // A worker long idle takes it after the short wait, one in a gap
        // between its goroutines only after the long one.
        assert_eq!(io_steal_after_ns(0), STEAL_AFTER_NS);
        let after = io_steal_after_ns(idle_before_serving_ns());
        assert!(after < STEAL_AFTER_NS);
        let deadline = queue.oldest.load(Ordering::Acquire) + after;
        assert!(!queue.stealable(deadline - 1, after));
        assert!(queue.take(Some((deadline - 1, after))).is_none());
        assert!(!queue.stealable(deadline, STEAL_AFTER_NS));
        assert!(queue.stealable(deadline, after));
        queue.take(Some((deadline, after))).unwrap().run();
        assert!(queue.is_empty());

        enqueue();
        queue.take(None).unwrap().run();
        assert!(queue.is_empty());
    }

    /// A short goroutine woken from another thread (an answer arriving) runs
    /// before the long goroutines already waiting on its worker, not after
    /// all of them.
    #[test]
    fn a_short_goroutine_woken_from_another_thread_runs_before_the_long_ones() {
        use std::sync::atomic::{AtomicBool, AtomicUsize};
        // Nothing moves to another worker. (Process-wide: nextest runs it
        // alone.)
        STEAL_AFTER.store(u64::MAX, Ordering::Relaxed);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let stop = Arc::new(AtomicBool::new(false));
        let long_runs = Arc::new(AtomicUsize::new(0));
        let owner = spawn(STACK, || WORKER.with(|worker| Arc::clone(&worker.get().unwrap().shared)))
            .unwrap()
            .join()
            .unwrap();
        // The short goroutine: each message takes it a few microseconds.
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel::<()>();
        let (seen, observed) = std::sync::mpsc::channel::<usize>();
        let runs = Arc::clone(&long_runs);
        let short = spawn_on(Arc::clone(&owner), STACK, move || {
            while block_on(receive.recv()).is_some() {
                seen.send(runs.load(Ordering::SeqCst)).unwrap();
            }
        })
        .unwrap();
        send.send(()).unwrap();
        observed.recv_timeout(Duration::from_secs(5)).unwrap();
        // Six long goroutines taking turns on the same worker, 2 ms a run.
        let busy: Vec<_> = (0..6)
            .map(|_| {
                let (stop, long_runs) = (Arc::clone(&stop), Arc::clone(&long_runs));
                spawn_on(Arc::clone(&owner), STACK, move || {
                    while !stop.load(Ordering::Relaxed) && std::time::Instant::now() < deadline {
                        let run = std::time::Instant::now();
                        while run.elapsed() < Duration::from_millis(2) {
                            std::hint::spin_loop();
                        }
                        long_runs.fetch_add(1, Ordering::SeqCst);
                        yield_now();
                    }
                })
                .unwrap()
            })
            .collect();
        while long_runs.load(Ordering::SeqCst) < 12 && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        let before = long_runs.load(Ordering::SeqCst);
        send.send(()).unwrap();
        let at = observed.recv_timeout(Duration::from_secs(5)).unwrap();
        stop.store(true, Ordering::Relaxed);
        drop(send);
        for goroutine in busy {
            goroutine.join().unwrap();
        }
        short.join().unwrap();
        assert!(at - before <= 2, "the short goroutine waited for {} long runs", at - before);
    }

    /// The same for an answer that arrives on the goroutine's own worker (its
    /// connections are read there): the transport's wake, not a goroutine's.
    #[test]
    fn a_short_goroutine_woken_by_its_workers_transport_runs_before_the_long_ones() {
        use std::sync::atomic::{AtomicBool, AtomicUsize};
        // Nothing moves to another worker. (Process-wide: nextest runs it
        // alone.)
        STEAL_AFTER.store(u64::MAX, Ordering::Relaxed);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let stop = Arc::new(AtomicBool::new(false));
        let long_runs = Arc::new(AtomicUsize::new(0));
        let owner = spawn(STACK, || WORKER.with(|worker| Arc::clone(&worker.get().unwrap().shared)))
            .unwrap()
            .join()
            .unwrap();
        // The transport task passes each answer on, noting when it did.
        let (answer, mut answers) = tokio::sync::mpsc::unbounded_channel::<()>();
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel::<usize>();
        let runs = Arc::clone(&long_runs);
        spawn_on(Arc::clone(&owner), STACK, move || {
            spawn_io(async move {
                while answers.recv().await.is_some() {
                    let _ = send.send(runs.load(Ordering::SeqCst));
                }
            });
        })
        .unwrap()
        .join()
        .unwrap();
        let (seen, observed) = std::sync::mpsc::channel::<usize>();
        let runs = Arc::clone(&long_runs);
        let short = spawn_on(Arc::clone(&owner), STACK, move || {
            while let Some(answered) = block_on(receive.recv()) {
                seen.send(runs.load(Ordering::SeqCst) - answered).unwrap();
            }
        })
        .unwrap();
        for _ in 0..8 {
            answer.send(()).unwrap();
            observed.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        // Six long goroutines taking turns on the same worker, 2 ms a run.
        let busy: Vec<_> = (0..6)
            .map(|_| {
                let (stop, long_runs) = (Arc::clone(&stop), Arc::clone(&long_runs));
                spawn_on(Arc::clone(&owner), STACK, move || {
                    while !stop.load(Ordering::Relaxed) && std::time::Instant::now() < deadline {
                        let run = std::time::Instant::now();
                        while run.elapsed() < Duration::from_millis(2) {
                            std::hint::spin_loop();
                        }
                        long_runs.fetch_add(1, Ordering::SeqCst);
                        yield_now();
                    }
                })
                .unwrap()
            })
            .collect();
        while long_runs.load(Ordering::SeqCst) < 12 && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        answer.send(()).unwrap();
        let waited = observed.recv_timeout(Duration::from_secs(5)).unwrap();
        stop.store(true, Ordering::Relaxed);
        drop(answer);
        for goroutine in busy {
            goroutine.join().unwrap();
        }
        short.join().unwrap();
        assert!(waited <= 1, "the short goroutine waited for {waited} long runs");
    }

    /// While the workers are saturated, a goroutine's helper starts next on
    /// its busy worker (Go `newproc`'s `runnext`), not once that worker has
    /// nothing else to run: there it waited behind every goroutine that
    /// became runnable meanwhile, which under load is forever.
    #[test]
    fn a_saturated_workers_helper_starts_next() {
        use std::sync::atomic::AtomicBool;
        // No idle worker takes it: the case the order exists for.
        // (Process-wide: nextest runs it alone.)
        STEAL_AFTER.store(u64::MAX, Ordering::Relaxed);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let stop = Arc::new(AtomicBool::new(false));
        let owner = spawn(STACK, || WORKER.with(|worker| Arc::clone(&worker.get().unwrap().shared)))
            .unwrap()
            .join()
            .unwrap();
        // Six goroutines taking turns on one worker: it never runs out.
        let busy: Vec<_> = (0..6)
            .map(|_| {
                let stop = Arc::clone(&stop);
                spawn_on(Arc::clone(&owner), STACK, move || {
                    while !stop.load(Ordering::Relaxed) && std::time::Instant::now() < deadline {
                        yield_now();
                    }
                })
                .unwrap()
            })
            .collect();
        while !saturated() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(saturated(), "six goroutines on one worker saturate it");
        let (ran, started) = std::sync::mpsc::channel();
        spawn_on(Arc::clone(&owner), STACK, move || {
            drop(go(STACK, move || ran.send(()).unwrap()).unwrap());
        })
        .unwrap();
        let result = started.recv_timeout(Duration::from_secs(2));
        stop.store(true, Ordering::Relaxed);
        for goroutine in busy {
            goroutine.join().unwrap();
        }
        result.expect("the helper started while its worker stayed busy");
    }

    /// A goroutine's helpers started with [`go`] run on its worker when it
    /// waits for them at once.
    #[test]
    fn go_runs_a_waiting_goroutines_helpers_on_its_worker() {
        // No stealing: a loaded host may hold this worker's thread past the
        // window. (Process-wide: nextest runs it alone.)
        STEAL_AFTER.store(u64::MAX, Ordering::Relaxed);
        let (mine, theirs) = spawn(STACK, || {
            let mine = std::thread::current().id();
            let helpers: Vec<_> = (0..8).map(|_| go(STACK, || std::thread::current().id()).unwrap()).collect();
            (mine, helpers.into_iter().map(|helper| helper.join().unwrap()).collect::<Vec<_>>())
        })
        .unwrap()
        .join()
        .unwrap();
        assert!(theirs.iter().all(|id| *id == mine), "helpers left their worker: {theirs:?}");
    }

    /// A shared transport task (the PD client's dispatcher) runs on the
    /// worker that readied it, as Go puts a readied goroutine on its waker's
    /// P: a request from any worker reaches it without waking another thread.
    #[test]
    fn a_shared_transport_task_runs_on_the_worker_that_woke_it() {
        if gomaxprocs() < 2 {
            return;
        }
        // No stealing: a loaded host may hold the waking worker's thread past
        // the deadline, and an idle worker then rightly takes the task.
        IO_STEAL_AFTER.store(u64::MAX, Ordering::Relaxed);
        let pairs = spawn(STACK, || {
            let (requests, mut inbox) = tokio::sync::mpsc::unbounded_channel::<tokio::sync::oneshot::Sender<std::thread::ThreadId>>();
            spawn_io_shared(async move {
                while let Some(reply) = inbox.recv().await {
                    let _ = reply.send(std::thread::current().id());
                }
            });
            // Helpers that keep their workers busy at once spread over the
            // workers; then they ask one at a time.
            let helpers: Vec<_> = (0..4)
                .map(|_| {
                    let (turn, my_turn) = crate::chan::bounded::<()>(1);
                    let requests = requests.clone();
                    let helper = go(STACK, move || {
                        let started = std::time::Instant::now();
                        while started.elapsed() < Duration::from_millis(30) {
                            std::hint::spin_loop();
                        }
                        my_turn.recv().unwrap();
                        let (reply, answer) = tokio::sync::oneshot::channel();
                        requests.send(reply).unwrap();
                        (std::thread::current().id(), block_on(answer).unwrap())
                    })
                    .unwrap();
                    (helper, turn)
                })
                .collect();
            helpers
                .into_iter()
                .map(|(helper, turn)| {
                    turn.send(()).unwrap();
                    helper.join().unwrap()
                })
                .collect::<Vec<_>>()
        })
        .unwrap()
        .join()
        .unwrap();
        let workers: std::collections::HashSet<_> = pairs.iter().map(|(helper, _)| *helper).collect();
        assert!(workers.len() > 1, "four 30 ms helpers ran on one worker");
        for (helper, task) in &pairs {
            assert_eq!(task, helper, "the shared task answered a request on another worker: {pairs:?}");
        }
    }

    /// Helpers queued behind busy work on one worker are taken by idle
    /// workers once they waited (Go `runqsteal`), and run in parallel.
    #[test]
    fn idle_workers_take_helpers_left_waiting() {
        if gomaxprocs() < 2 {
            return;
        }
        let threads = spawn(STACK, || {
            let helpers: Vec<_> = (0..4)
                .map(|_| {
                    go(STACK, || {
                        let started = std::time::Instant::now();
                        while started.elapsed() < Duration::from_millis(30) {
                            std::hint::spin_loop();
                        }
                        std::thread::current().id()
                    })
                    .unwrap()
                })
                .collect();
            helpers.into_iter().map(|helper| helper.join().unwrap()).collect::<std::collections::HashSet<_>>()
        })
        .unwrap()
        .join()
        .unwrap();
        assert!(threads.len() > 1, "four 30 ms helpers ran on one worker");
    }

    /// Go `go f()` with nothing joining it: a detached goroutine (from
    /// another goroutine, or kept on the caller's worker) runs, and its panic
    /// ends only itself.
    #[test]
    fn detached_goroutines_run_and_contain_their_panics() {
        let ran = spawn(STACK, || {
            let (sent, received) = std::sync::mpsc::channel();
            go_detached(STACK, || panic!("a detached goroutine panics")).unwrap();
            let remote = sent.clone();
            go_detached(STACK, move || remote.send(1).unwrap()).unwrap();
            spawn_local_detached(STACK, || panic!("a detached local goroutine panics")).unwrap();
            spawn_local_detached(STACK, move || sent.send(2).unwrap()).unwrap();
            let mut ran = Vec::new();
            while ran.len() < 2 {
                match received.try_recv() {
                    Ok(value) => ran.push(value),
                    Err(_) => yield_now(),
                }
            }
            ran.sort_unstable();
            ran
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(ran, vec![1, 2]);
    }

    /// Go's per-P stack cache: goroutines started one after another on a
    /// worker run on the stacks their predecessors finished with.
    #[test]
    fn a_finished_goroutines_stack_serves_the_next_one() {
        let mapped = spawn(STACK, || {
            let before = STACKS_MAPPED.load(Ordering::Relaxed);
            for i in 0..100 {
                assert_eq!(spawn_local(STACK, move || i).unwrap().join().unwrap(), i);
            }
            STACKS_MAPPED.load(Ordering::Relaxed) - before
        })
        .unwrap()
        .join()
        .unwrap();
        assert!(mapped <= 2, "{mapped} stacks mapped for 100 goroutines run one after another");
    }

    #[test]
    fn a_reused_scheduler_entry_starts_with_fresh_state() {
        spawn(STACK, || {
            spawn_local(STACK, || {
                set_priority(Priority::Low);
                defer_remote_wakes();
            })
            .unwrap()
            .join()
            .unwrap();
            let inherited = priority();
            spawn_local(STACK, move || {
                assert_eq!(priority(), inherited);
                // SAFETY: the entry belongs to this running goroutine.
                let g = unsafe { &*(*running()).g.get() };
                assert!(!g.deferred.load(Ordering::Relaxed));
            })
            .unwrap()
            .join()
            .unwrap();
        })
        .unwrap()
        .join()
        .unwrap();
    }

    #[test]
    fn a_retained_waker_never_targets_the_next_goroutine() {
        spawn(STACK, || {
            let old = spawn_local(STACK, || with_current_waker(Waker::clone)).unwrap().join().unwrap();
            spawn_local(STACK, move || {
                with_current_waker(|current| assert!(!old.will_wake(current)));
                old.wake();
            })
            .unwrap()
            .join()
            .unwrap();
        })
        .unwrap()
        .join()
        .unwrap();
    }

    /// A function that keeps `bytes` of stack live across a call.
    #[inline(never)]
    fn use_stack(bytes: usize) -> u8 {
        let mut buffer = vec![0_u8; 0];
        let mut frame = [0_u8; 4096];
        frame[0] = bytes as u8;
        buffer.push(std::hint::black_box(&mut frame)[0]);
        if bytes > 4096 { use_stack(bytes - 4096).wrapping_add(buffer[0]) } else { buffer[0] }
    }

    /// The stack budgets' measurement: what a call used, on a plain thread
    /// and on a goroutine's own stack.
    #[test]
    fn stack_used_by_reports_how_deep_a_call_went() {
        let check = || {
            let (_, shallow) = stack_used_by(|| use_stack(4096));
            let (_, deep) = stack_used_by(|| use_stack(64 * 4096));
            assert!(shallow < 32 * 1024, "{shallow} bytes for one 4 KB frame");
            assert!((64 * 4096..2 * 64 * 4096).contains(&deep), "{deep} bytes for 64 frames of 4 KB");
        };
        check();
        spawn(4 * STACK, check).unwrap().join().unwrap();
    }

    /// How many pooled stacks there are of `size`.
    fn pooled_stacks(size: usize) -> usize {
        let pool = STACK_POOL.lock().unwrap();
        pool.classes.iter().find(|(class, ..)| *class == size).map_or(0, |(_, stacks, _)| stacks.len())
    }

    /// `count` goroutines of `size` alive at once on this worker, then all
    /// finished: how many stacks that mapped.
    fn burst(size: usize, count: usize) -> u64 {
        let before = STACKS_MAPPED.load(Ordering::Relaxed);
        let held: Vec<_> = (0..count)
            .map(|_| {
                let (release, wait) = crate::chan::bounded::<()>(1);
                (spawn_local(size, move || wait.recv().unwrap()).unwrap(), release)
            })
            .collect();
        yield_now();
        for (goroutine, release) in held {
            release.send(()).unwrap();
            goroutine.join().unwrap();
        }
        STACKS_MAPPED.load(Ordering::Relaxed) - before
    }

    /// Go's global stack pool: a burst larger than a worker's cache ends,
    /// and the next burst runs on its stacks (a batch response completes a
    /// dozen requests' helper goroutines at once, and the next statements
    /// start as many).
    #[test]
    fn a_burst_of_goroutines_runs_on_the_stacks_of_the_last_burst() {
        // A size no other test uses: the pool is the process's.
        const SIZE: usize = STACK + 3 * 4096;
        const BURST: usize = 2 * STACK_CACHE_MAX;
        let (first, second) = spawn(STACK, || (burst(SIZE, BURST), burst(SIZE, BURST))).unwrap().join().unwrap();
        assert_eq!(first, BURST as u64);
        assert!(second <= 2, "{second} stacks mapped for a burst of {BURST} right after another");
    }

    /// A stack one worker gave up serves a goroutine on another, whose
    /// blocking and waking go through its own worker.
    #[test]
    fn a_pooled_stack_serves_another_worker() {
        const SIZE: usize = STACK + 5 * 4096;
        const BURST: usize = 2 * STACK_CACHE_MAX;
        assert_eq!(spawn(STACK, || burst(SIZE, BURST)).unwrap().join().unwrap(), BURST as u64);
        let pooled = pooled_stacks(SIZE);
        assert!(pooled >= STACK_CACHE_MAX, "{pooled} stacks pooled after a burst of {BURST}");
        // Another thread's worker: started from a plain thread, a goroutine
        // is placed on a worker other than a busy one.
        let mapped = std::thread::spawn(move || spawn(STACK, move || burst(SIZE, pooled)).unwrap().join().unwrap())
            .join()
            .unwrap();
        assert!(mapped <= 2, "{mapped} stacks mapped for {pooled} goroutines with {pooled} stacks pooled");
    }

    /// Go frees unused stacks at a GC cycle; sysmon's trim unmaps the pooled
    /// stacks that nothing took over a whole period.
    #[test]
    fn pooled_stacks_unused_for_a_period_are_unmapped() {
        const SIZE: usize = STACK + 7 * 4096;
        spawn(STACK, || burst(SIZE, 2 * STACK_CACHE_MAX)).unwrap().join().unwrap();
        let pooled = pooled_stacks(SIZE);
        assert!(pooled >= STACK_CACHE_MAX);
        // The first trim after they arrived starts their period...
        trim_stack_pool();
        assert_eq!(pooled_stacks(SIZE), pooled);
        // ...a burst within it uses some, which stay...
        spawn(STACK, || burst(SIZE, STACK_CACHE_MAX + STACK_POOL_BATCH)).unwrap().join().unwrap();
        trim_stack_pool();
        let kept = pooled_stacks(SIZE);
        assert!(kept > 0 && kept <= pooled, "{kept} of {pooled} pooled stacks kept after a smaller burst");
        // ...and a period nothing ran in frees the rest.
        trim_stack_pool();
        assert_eq!(pooled_stacks(SIZE), 0);
    }

    /// A cache filled with one size's stacks still serves the next size:
    /// the oldest are evicted.
    #[test]
    fn a_stack_cache_full_of_one_size_serves_another() {
        const OTHER: usize = 2 * STACK;
        let mapped = spawn(STACK, || {
            let held: Vec<_> = (0..2 * STACK_CACHE_MAX)
                .map(|_| {
                    let (release, wait) = crate::chan::bounded::<()>(1);
                    (spawn_local(OTHER, move || wait.recv().unwrap()).unwrap(), release)
                })
                .collect();
            yield_now();
            for (goroutine, release) in held {
                release.send(()).unwrap();
                goroutine.join().unwrap();
            }
            let before = STACKS_MAPPED.load(Ordering::Relaxed);
            for i in 0..100 {
                assert_eq!(spawn_local(STACK, move || i).unwrap().join().unwrap(), i);
            }
            STACKS_MAPPED.load(Ordering::Relaxed) - before
        })
        .unwrap()
        .join()
        .unwrap();
        assert!(mapped <= 2, "{mapped} stacks mapped for 100 goroutines after a burst of another size");
    }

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

    /// A short read drains the socket: the next read waits on the reactor
    /// first and reads once, with no read that would block.
    #[test]
    fn a_short_read_clears_the_readiness() {
        use std::io::{Read, Write};
        use std::os::fd::AsRawFd;
        let (mut client, server) = std::os::unix::net::UnixStream::pair().unwrap();
        server.set_nonblocking(true).unwrap();
        client.write_all(b"one").unwrap();
        let (sent, ready) = std::sync::mpsc::channel::<()>();
        let reader = spawn(STACK, move || {
            let fd = Fd::new(server.as_raw_fd());
            let mut buffer = [0_u8; 16];
            let mut calls = 0;
            let first = fd
                .wait_read(None, buffer.len(), || {
                    calls += 1;
                    (&server).read(&mut buffer)
                })
                .unwrap();
            let first_calls = std::mem::replace(&mut calls, 0);
            sent.send(()).unwrap();
            let second = fd
                .wait_read(None, buffer.len(), || {
                    calls += 1;
                    (&server).read(&mut buffer)
                })
                .unwrap();
            drop(fd);
            (first, first_calls, second, calls)
        })
        .unwrap();
        ready.recv().unwrap();
        std::thread::sleep(Duration::from_millis(20));
        client.write_all(b"two!").unwrap();
        assert_eq!(reader.join().unwrap(), (3, 1, 4, 1));
    }

    /// A goroutine waits on a socket through the shared selector: data
    /// ends the wait, a notify interrupts it, a deadline times it out.
    #[test]
    fn a_goroutine_waits_on_a_descriptor() {
        use std::io::{Read, Write};
        use std::os::fd::AsRawFd;
        let (mut client, server) = std::os::unix::net::UnixStream::pair().unwrap();
        server.set_nonblocking(true).unwrap();
        let interrupt = Arc::new(crate::notify::Notify::new());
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

    /// Neither the scheduler nor ordinary timer waits enter Tokio.
    #[test]
    fn a_goroutine_needs_no_tokio_runtime() {
        let inside = spawn(STACK, || {
            let before = tokio::runtime::Handle::try_current().ok().map(|handle| handle.id());
            sleep(Duration::from_millis(1));
            let after = tokio::runtime::Handle::try_current().ok().map(|handle| handle.id());
            before.is_none() && after.is_none()
        })
        .unwrap();
        assert!(inside.join().unwrap());
    }

    /// The switch floor: a bare corosensei resume/suspend pair (run with
    /// `--ignored --nocapture`).
    #[test]
    #[ignore = "a profiling load"]
    fn profile_bare_switch() {
        let rounds: u32 = 20_000_000;
        let mut coroutine = Coroutine::with_stack(DefaultStack::new(STACK).unwrap(), |yielder: &Yielder<(), ()>, ()| loop {
            yielder.suspend(());
        });
        let started = Instant::now();
        for _ in 0..rounds {
            let _ = coroutine.resume(());
        }
        println!("bare resume+suspend: {:.2} ns", started.elapsed().as_nanos() as f64 / f64::from(rounds));
        let mut ticks = 0u64;
        let started = Instant::now();
        for _ in 0..rounds {
            ticks = ticks.wrapping_add(nanotime());
        }
        std::hint::black_box(ticks);
        println!("nanotime: {:.2} ns", started.elapsed().as_nanos() as f64 / f64::from(rounds));
        let started = Instant::now();
        for _ in 0..rounds {
            std::hint::black_box(running());
        }
        println!("running() thread-local read: {:.2} ns", started.elapsed().as_nanos() as f64 / f64::from(rounds));
    }

    /// A worker runs its highest runnable class first: a High goroutine
    /// queued after Low ones runs before them, and the Low ones still run.
    #[test]
    fn a_worker_runs_higher_priority_goroutines_first() {
        let order = spawn(STACK, || {
            // Every STARVATION_PICK-th pick scans from the lowest class on
            // purpose; the worker's pick count is whatever earlier goroutines
            // left (idle spinning makes it timing-dependent), so it is set
            // here to keep this test's picks clear of that scan.
            SCHED.with(|sched| sched.get().expect("a worker's scheduler").picks.set(1));
            let order = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
            set_priority(Priority::Low);
            let mut children = Vec::new();
            for name in ["low-1", "low-2"] {
                let order = std::rc::Rc::clone(&order);
                children.push(spawn_local(STACK, move || order.borrow_mut().push(name)).unwrap());
            }
            set_priority(Priority::High);
            let high = std::rc::Rc::clone(&order);
            children.push(spawn_local(STACK, move || high.borrow_mut().push("high")).unwrap());
            set_priority(Priority::Normal);
            for child in children {
                child.join().unwrap();
            }
            let order = order.borrow().clone();
            order
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(order, ["high", "low-1", "low-2"]);
    }

    /// Go `sysmon`'s check, here a detector: a goroutine that blocks its
    /// worker in the OS while a sibling on the worker waits to run is
    /// reported, with the place it was started.
    #[test]
    fn sysmon_reports_a_goroutine_blocking_its_worker() {
        let before = BLOCKED_REPORTS.load(Ordering::Relaxed);
        spawn(STACK, || {
            let (wake, woken) = crate::chan::bounded::<()>(1);
            let sibling = spawn_local(STACK, move || woken.recv().unwrap()).unwrap();
            yield_now();
            // The sibling waits on the channel; another thread wakes it while
            // this goroutine holds the worker in a thread sleep, as a std
            // channel wait would (the read_only sysbench hang).
            let waker = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(50));
                wake.send(()).unwrap();
            });
            std::thread::sleep(BLOCKED_REPORT + Duration::from_millis(500));
            waker.join().unwrap();
            sibling.join().unwrap();
        })
        .unwrap()
        .join()
        .unwrap();
        assert!(BLOCKED_REPORTS.load(Ordering::Relaxed) > before, "sysmon did not report the blocked worker");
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

    /// Placement spreads: eight goroutines waiting at once run on eight
    /// workers (as many as there are), not packed onto two where they would
    /// take turns while the others idle.
    #[test]
    fn placement_spreads_goroutines_over_workers() {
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
        assert_eq!(workers.len(), gomaxprocs().min(8), "{workers:?}");
    }

    /// A goroutine's short wait ends near its deadline: the worker does not
    /// park past a pending timer of its own.
    #[test]
    fn a_worker_timer_fires_near_its_deadline() {
        let waited = spawn(STACK, || {
            let started = std::time::Instant::now();
            for _ in 0..200 {
                block_on(sleep_on_worker(Duration::from_micros(100)));
            }
            started.elapsed() / 200
        })
        .unwrap()
        .join()
        .unwrap();
        assert!(waited >= Duration::from_micros(100), "{waited:?}");
        assert!(waited < Duration::from_micros(500), "{waited:?}");
    }

    /// A worker waiting on a short timer parks until it fires (Go's
    /// `netpoll(delay)`), not polling its I/O in a loop: its thread uses
    /// little CPU over the wait.
    #[test]
    fn a_worker_parks_until_its_timer_fires() {
        let (waited, cpu) = spawn(STACK, || {
            let clock = ThreadCpu::current();
            let (started, cpu_before) = (std::time::Instant::now(), clock.nanos().unwrap_or(0));
            block_on(sleep_on_worker(Duration::from_millis(50)));
            (started.elapsed(), Duration::from_nanos(clock.nanos().unwrap_or(0) - cpu_before))
        })
        .unwrap()
        .join()
        .unwrap();
        assert!(waited >= Duration::from_millis(50), "{waited:?}");
        assert!(cpu < Duration::from_millis(10), "the worker spun for {cpu:?} of a {waited:?} wait");
    }

    /// A timer dropped before it fires leaves the worker's timers (a
    /// response that arrives first ends the batch wait).
    #[test]
    fn a_dropped_worker_timer_leaves_the_worker() {
        let left = spawn(STACK, || {
            let mut sleep = sleep_on_worker(Duration::from_secs(5));
            let waker = futures_noop_waker();
            assert!(sleep.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
            let registered = SCHED.with(|sched| sched.get().unwrap().shared.timers.queue.lock().len());
            drop(sleep);
            (registered, SCHED.with(|sched| sched.get().unwrap().shared.timers.queue.lock().len()))
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(left, (1, 0));
    }

    fn futures_noop_waker() -> Waker {
        struct Noop;
        impl Wake for Noop {
            fn wake(self: Arc<Self>) {}
        }
        Waker::from(Arc::new(Noop))
    }

    /// Connections spread one to a worker before any worker takes a
    /// second, and other placed goroutines go to the workers without one.
    #[test]
    fn connections_spread_one_to_a_worker_before_any_shares() {
        if gomaxprocs() < 4 {
            return;
        }
        let (release, released) = tokio::sync::watch::channel(false);
        let park = |released: tokio::sync::watch::Receiver<bool>| {
            move || {
                let mut released = released;
                block_on(async move {
                    while !*released.borrow() {
                        if released.changed().await.is_err() {
                            break;
                        }
                    }
                });
                std::thread::current().name().map(str::to_owned).unwrap()
            }
        };
        let half = gomaxprocs() / 2;
        let first: Vec<_> = (0..half).map(|_| spawn_connection(STACK, park(released.clone())).unwrap()).collect();
        let others: Vec<_> = (0..gomaxprocs() - half).map(|_| spawn(STACK, park(released.clone())).unwrap()).collect();
        // The rest of the workers get one each, then every worker a second.
        let rest: Vec<_> = (0..gomaxprocs() - half + gomaxprocs())
            .map(|_| spawn_connection(STACK, park(released.clone())).unwrap())
            .collect();
        release.send(true).unwrap();
        let first: Vec<String> = first.into_iter().map(|c| c.join().unwrap()).collect();
        let mut per_worker = std::collections::HashMap::<String, usize>::new();
        for name in &first {
            *per_worker.entry(name.clone()).or_default() += 1;
        }
        assert!(
            per_worker.len() == half && per_worker.values().all(|count| *count == 1),
            "the first connections, one to a worker: {per_worker:?}"
        );
        for name in others.into_iter().map(|g| g.join().unwrap()) {
            assert!(!first.contains(&name), "a goroutine on connection worker {name}");
        }
        for name in rest.into_iter().map(|c| c.join().unwrap()) {
            *per_worker.entry(name).or_default() += 1;
        }
        assert!(
            per_worker.len() == gomaxprocs() && per_worker.values().all(|count| *count == 2),
            "two to every worker: {per_worker:?}"
        );
    }

    /// A worker kept for network loops gets no placed goroutine while
    /// another worker is left.
    #[test]
    fn placement_skips_a_worker_reserved_for_netpoll() {
        if gomaxprocs() < 2 {
            return;
        }
        let reserved = spawn(STACK, || {
            reserve_worker_for_netpoll();
            std::thread::current().name().map(str::to_owned)
        })
        .unwrap()
        .join()
        .unwrap();
        let (release, released) = tokio::sync::watch::channel(false);
        let goroutines: Vec<_> = (0..2 * gomaxprocs())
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
        release.send(true).unwrap();
        for goroutine in goroutines {
            assert_ne!(goroutine.join().unwrap(), reserved);
        }
    }

    /// A goroutine that defers its remote wakes is not run by a wake from
    /// another thread while its worker is parked: sysmon runs it within a
    /// period instead (the wake costs the sender no kernel call).
    #[test]
    fn a_deferred_remote_wake_leaves_the_parked_worker_to_sysmon() {
        let (sent, received) = tokio::sync::oneshot::channel::<()>();
        let ran = Arc::new(AtomicBool::new(false));
        let goroutine = {
            let ran = Arc::clone(&ran);
            spawn(STACK, move || {
                defer_remote_wakes();
                block_on(received).unwrap();
                ran.store(true, Ordering::SeqCst);
            })
            .unwrap()
        };
        HOLD_DEFERRED_WAKES.store(true, Ordering::Relaxed);
        std::thread::sleep(Duration::from_millis(30));
        sent.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(30));
        assert!(!ran.load(Ordering::SeqCst), "a deferred wake woke the parked worker");
        HOLD_DEFERRED_WAKES.store(false, Ordering::Relaxed);
        goroutine.join().unwrap();
        assert!(ran.load(Ordering::SeqCst));
    }

    /// Completing a wait cancels its deadline. An earlier deadline on
    /// the same descriptor must still fire.
    #[test]
    fn a_completed_fd_wait_releases_its_timer() {
        use std::io::{Read, Write};
        use std::os::fd::AsRawFd;
        let (reader, writer) = std::os::unix::net::UnixStream::pair().unwrap();
        reader.set_nonblocking(true).unwrap();
        spawn(STACK, move || {
            let fd = Fd::new(reader.as_raw_fd());
            let feeder = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(20));
                (&writer).write_all(b"x").unwrap();
                writer
            });
            let mut byte = [0u8; 1];
            let far = std::time::Instant::now() + Duration::from_secs(3600);
            let read = fd.wait_io(Interest::Read, Some(far), None, || (&reader).read(&mut byte)).unwrap();
            assert_eq!(read, 1);
            assert!(WORKER.with(|w| w.get().unwrap().shared.timers.queue.lock().is_empty()));
            let near = std::time::Instant::now() + Duration::from_millis(20);
            let error = fd.wait_io(Interest::Read, Some(near), None, || (&reader).read(&mut byte)).unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
            drop(fd);
            drop(feeder.join().unwrap());
        })
        .unwrap()
        .join()
        .unwrap();
    }

    /// Go `findRunnable`'s network poll by an idle P: a reply for a socket
    /// whose worker is held by a goroutine is read by an idle worker, not
    /// after sysmon's 10 ms. (A statement holds its worker for hundreds of
    /// microseconds; here a goroutine holds it until the read is done.)
    #[test]
    fn an_idle_worker_serves_a_busy_workers_socket() {
        use std::io::Write;
        if gomaxprocs() < 2 || thief_poll_after_ns() == 0 {
            return;
        }
        let fastest = spawn(STACK, || {
            // Workers that are awake between short sleeps: one that parked
            // for good is not woken for another worker's socket (the kernel
            // wakes only a thread blocked in that socket's selector). Several,
            // so that one at least is not on this goroutine's worker.
            let stop = Arc::new(AtomicBool::new(false));
            let mine = std::thread::current().id();
            let (awake, threads): (Vec<_>, Vec<_>) = (0..4)
                .map(|_| {
                    let stop = Arc::clone(&stop);
                    let (report, thread) = std::sync::mpsc::channel();
                    let helper = super::spawn(STACK, move || {
                        report.send(std::thread::current().id()).unwrap();
                        while !stop.load(Ordering::Relaxed) {
                            sleep(Duration::from_micros(200));
                        }
                    })
                    .unwrap();
                    (helper, thread)
                })
                .unzip();
            sleep(Duration::from_millis(5));
            let elsewhere = threads.iter().filter(|thread| thread.try_recv().is_ok_and(|id| id != mine)).count();
            assert!(elsewhere > 0, "four goroutines were all placed on their starter's worker");
            let fastest = (0..10)
                .map(|_| {
                    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                    let addr = listener.local_addr().unwrap();
                    let (write_now, go_ahead) = std::sync::mpsc::channel::<()>();
                    let peer = std::thread::spawn(move || {
                        let (mut socket, _) = listener.accept().unwrap();
                        go_ahead.recv().unwrap();
                        let written = Instant::now();
                        socket.write_all(b"x").unwrap();
                        (written, socket)
                    });
                    // The reader: a transport task of this worker, parked on
                    // its socket in this worker's selector.
                    let (done, read_at) = std::sync::mpsc::channel();
                    spawn_io(async move {
                        let mut socket = netpoll::TcpStream::connect(addr).await.unwrap();
                        let mut byte = [0_u8; 1];
                        tokio::io::AsyncReadExt::read_exact(&mut socket, &mut byte).await.unwrap();
                        let _ = done.send(Instant::now());
                    });
                    sleep(Duration::from_millis(5));
                    // This goroutine now holds its worker until the byte is
                    // read (or the test gives up).
                    write_now.send(()).unwrap();
                    let give_up = Instant::now() + Duration::from_millis(200);
                    let read = loop {
                        match read_at.try_recv() {
                            Ok(at) => break Some(at),
                            Err(_) if Instant::now() > give_up => break None,
                            Err(_) => std::hint::spin_loop(),
                        }
                    };
                    let (written, _socket) = peer.join().unwrap();
                    read.map_or(Duration::MAX, |at| at.saturating_duration_since(written))
                })
                .min()
                .unwrap();
            stop.store(true, Ordering::Relaxed);
            for helper in awake {
                helper.join().unwrap();
            }
            fastest
        })
        .unwrap()
        .join()
        .unwrap();
        // Without an idle worker's poll the byte waits for sysmon, which
        // polls a held worker's sockets only after 10 ms.
        assert!(fastest < Duration::from_millis(5), "the fastest of ten reads behind a busy worker took {fastest:?}");
    }

    /// A worker whose run queue never empties still polls the network about
    /// every [`RUN_SLICE_NS`]: a socket that turns readable wakes its
    /// goroutine within a slice and one poll, however many polls the queue
    /// holds. (The slice used to be checked only every 32nd poll, so with
    /// statement-sized polls a response sat in the kernel for 32 of them:
    /// ~3-13 ms on a 2.6 GHz server; 30 ms here.)
    #[test]
    fn a_busy_worker_polls_the_network_every_slice() {
        use std::io::{Read, Write};
        use std::os::fd::AsRawFd;
        use std::sync::atomic::AtomicBool;
        // Every goroutine here stays on this worker. (Process-wide: nextest
        // runs it alone.)
        STEAL_AFTER.store(u64::MAX, Ordering::Relaxed);
        const POLL: Duration = Duration::from_millis(1);
        let delays = spawn(STACK, || {
            // Readers first: a goroutine `go` starts runs once its worker
            // has nothing else, so they park on their sockets before the
            // busy ones start.
            let (readers, writers): (Vec<_>, Vec<_>) = (0..7)
                .map(|_| {
                    let (reader, writer) = std::os::unix::net::UnixStream::pair().unwrap();
                    reader.set_nonblocking(true).unwrap();
                    let woken = go(STACK, move || {
                        let fd = Fd::new(reader.as_raw_fd());
                        let mut byte = [0u8; 1];
                        fd.wait_io(Interest::Read, None, None, || (&reader).read(&mut byte)).unwrap();
                        Instant::now()
                    })
                    .unwrap();
                    (woken, writer)
                })
                .unzip();
            sleep(Duration::from_millis(10));
            // Two goroutines that each take a whole millisecond per poll and
            // yield, so the run queue is never empty.
            let stop = Arc::new(AtomicBool::new(false));
            let busy: Vec<_> = (0..2)
                .map(|_| {
                    let stop = Arc::clone(&stop);
                    go(STACK, move || {
                        while !stop.load(Ordering::Relaxed) {
                            let until = Instant::now() + POLL;
                            while Instant::now() < until {
                                std::hint::spin_loop();
                            }
                            yield_now();
                        }
                    })
                    .unwrap()
                })
                .collect();
            sleep(Duration::from_millis(10));
            let mut delays = Vec::new();
            for (woken, writer) in readers.into_iter().zip(writers) {
                let written = std::thread::spawn(move || {
                    (&writer).write_all(b"x").unwrap();
                    (Instant::now(), writer)
                })
                .join()
                .unwrap()
                .0;
                delays.push(woken.join().unwrap().saturating_duration_since(written));
            }
            stop.store(true, Ordering::Relaxed);
            for handle in busy {
                handle.join().unwrap();
            }
            delays
        })
        .unwrap()
        .join()
        .unwrap();
        let mut sorted = delays.clone();
        sorted.sort();
        // A slice, the poll in progress and the two queued ahead.
        let bound = Duration::from_nanos(RUN_SLICE_NS) + Duration::from_millis(8);
        assert!(sorted[sorted.len() / 2] < bound, "readable socket noticed after {delays:?}");
    }

    /// Goroutines in the same runtime switch on one worker without leaving
    /// and re-entering it, waits that park the worker included (each resume
    /// used to exit and enter again).
    #[test]
    fn goroutines_in_one_runtime_switch_without_leaving_it() {
        let store = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let store = store.handle().clone();
        let entries = spawn(STACK, move || {
            let before = RUNTIME_ENTERS.load(Ordering::Relaxed);
            let other = {
                let store = store.clone();
                spawn_local(STACK, move || {
                    block_on_in(&store, async {
                        for _ in 0..100 {
                            tokio::task::yield_now().await;
                        }
                    });
                })
                .unwrap()
            };
            block_on_in(&store, async {
                for _ in 0..100 {
                    tokio::time::sleep(Duration::from_micros(10)).await;
                }
            });
            other.join().unwrap();
            RUNTIME_ENTERS.load(Ordering::Relaxed) - before
        })
        .unwrap()
        .join()
        .unwrap();
        assert!(entries <= 4, "{entries} runtime entries");
    }

    /// A goroutine that suspends inside a runtime it entered (a contended
    /// lock in a polled future) is out of that runtime while others not in
    /// it run: guards never interleave across goroutines on one thread.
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

    /// [`enter`]'s guard follows its goroutine: parked under one, it leaves
    /// the thread to goroutines that enter and leave runtimes of their own.
    #[test]
    fn a_goroutine_parks_under_an_entered_runtime() {
        let store = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let other = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let (store, other) = (store.handle().clone(), other.handle().clone());
        let current = || tokio::runtime::Handle::try_current().ok().map(|handle| handle.id());
        let seen = spawn(STACK, move || {
            let (release, released) = tokio::sync::oneshot::channel::<()>();
            let first = {
                let store = store.clone();
                spawn_local(STACK, move || {
                    let guard = enter(&store);
                    block_on(released).unwrap();
                    let inside = current();
                    drop(guard);
                    (inside, current())
                })
                .unwrap()
            };
            yield_now();
            let outside = current();
            let guard = enter(&other);
            release.send(()).unwrap();
            let first = first.join().unwrap();
            let mine = current();
            drop(guard);
            (first == (Some(store.id()), None), outside, mine == Some(other.id()), current())
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(seen, (true, None, true, None));
    }

    /// A tokio guard held across a park is stopped at the park, before it can
    /// interleave with another goroutine's.
    #[test]
    #[cfg(debug_assertions)]
    fn parking_under_a_thread_guard_panics() {
        let store = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let handle = store.handle().clone();
        let parked = spawn(STACK, move || {
            std::panic::catch_unwind(|| {
                let _guard = handle.enter();
                sleep(std::time::Duration::from_millis(1));
            })
            .is_err()
        })
        .unwrap()
        .join()
        .unwrap();
        assert!(parked);
    }

    /// A wait nested in a runtime the goroutine already entered (a client's
    /// blocking bridge under a caller that entered the store runtime) adds
    /// no entry, and still runs in that runtime across a suspend; another
    /// runtime, or this one under a raw guard of another, is entered.
    #[test]
    fn a_nested_wait_in_the_entered_runtime_adds_no_entry() {
        let store = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let other = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let (store, other) = (store.handle().clone(), other.handle().clone());
        fn entries() -> usize {
            // SAFETY: called on a running goroutine.
            unsafe { (*running()).entered.borrow().len() }
        }
        let store_id = store.id();
        let seen = spawn(STACK, move || {
            block_on_in(&store, async {
                let outer = entries();
                let nested = block_on_in(&store, async {
                    let depth = entries();
                    // Suspend inside the nested wait.
                    sleep(std::time::Duration::from_millis(1));
                    (depth, tokio::runtime::Handle::current().id())
                });
                let foreign = block_on_in(&other, async { entries() });
                let guard = other.enter();
                let under_guard = block_on_in(&store, async { (entries(), tokio::runtime::Handle::current().id()) });
                drop(guard);
                (outer, nested, foreign, under_guard, tokio::runtime::Handle::current().id())
            })
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(seen, (1, (1, store_id), 2, (2, store_id), store_id));
    }

    /// A goroutine's stack is its own: deep recursion within the reserved
    /// size works.
    #[test]
    fn a_goroutine_recurses_on_its_own_stack() {
        #[inline(never)] // its stack frame is what is measured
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

    /// A wake before parking leaves a pending permit without a syscall.
    #[test]
    fn a_running_worker_coalesces_remote_wakes() {
        let parking = Parking {
            state: AtomicU8::new(RUNNING_WORKER),
            pending: AtomicBool::new(false),
            thread: std::thread::current(),
        };
        let net = netpoll::Netpoll::new().unwrap();
        parking.wake(&net);
        parking.wake(&net);
        parking.state.store(PARKED, Ordering::SeqCst);
        assert!(parking.pending.swap(false, Ordering::SeqCst));
        assert!(!parking.pending.load(Ordering::SeqCst));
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

#[cfg(test)]
mod static_handle_tests {
    /// One kept handle per runtime, the same from every thread, and a
    /// different one for another runtime.
    #[test]
    fn a_runtime_keeps_one_handle_for_every_thread() {
        let first = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
        let second = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
        let kept = super::static_handle(first.handle());
        assert!(std::ptr::eq(kept, super::static_handle(first.handle())));
        assert_eq!(kept.id(), first.handle().id());
        let handle = first.handle().clone();
        let from_other_thread = std::thread::spawn(move || super::static_handle(&handle) as *const _ as usize).join().unwrap();
        assert_eq!(from_other_thread, kept as *const _ as usize);
        assert!(!std::ptr::eq(kept, super::static_handle(second.handle())));
    }
}
