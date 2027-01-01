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

//! Go's channels (`runtime/chan.go`) and `select` (`runtime/select.go`).
//!
//! A channel is Go's `hchan`: a lock, a ring buffer, and queues of waiting
//! receivers and senders (Go's `sudog`). A wait parks the goroutine when it
//! runs on one (its worker runs the others) and parks the thread otherwise,
//! so goroutines and threads share channels freely. An unbuffered channel is
//! a rendezvous, and a `select` send case fires only when a receiver takes
//! the value, as in Go.
//!
//! Two departures from Go, both kept from the crossbeam API the port used:
//! the last [`Sender`] dropped closes the channel (Go `close`), and once
//! every [`Receiver`] is dropped a send fails instead of blocking forever.

use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

pub use crossbeam_channel::{
    RecvError, RecvTimeoutError, SendError, SendTimeoutError, TryRecvError, TrySendError,
};

use crate::proc::block_on_until;

use parking_lot::{Mutex, MutexGuard};

/// parking_lot's lock: a word, no lazy OS mutex (std's is a pthread mutex
/// on macOS, created and destroyed with each waiter), and no poisoning.
fn lock<T: ?Sized>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock()
}

// ---------------------------------------------------------------------------
// Waiters (Go `sudog` and the goroutine's `selectDone`).

/// A waiting thread spins `2^0 + .. + 2^(SPIN_STEPS-1)` hints before parking
/// (crossbeam's `Backoff::spin` limit).
const SPIN_STEPS: u32 = 7;

/// No case has completed the waiter yet.
const NONE: usize = usize::MAX;
/// The select's default case (or its timeout) won.
const DEFAULT: usize = usize::MAX - 1;
/// The case of a lone send or receive's sudog (not a select's): queued on
/// one channel only, with no deadline, so the side that pops it owns it
/// without the `selected` arbitration (one CAS per hand-off saved).
const LONE: usize = usize::MAX - 2;

thread_local! {
    static WAITERS: std::cell::RefCell<Vec<Arc<Waiter>>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// One blocked goroutine or thread, shared by every queue entry of its select.
/// Hidden and opaque: it appears in [`SelectCase`]'s signatures only.
#[doc(hidden)]
pub struct Waiter {
    /// The case that completed it (`NONE` while waiting): the single arbiter
    /// between the channels that could complete it (Go `selectDone`).
    selected: AtomicUsize,
    /// Set after the completing side moved the value.
    done: AtomicBool,
    /// Wakes the waiting goroutine or thread (Go `sudog.g`): set by
    /// [`Self::take`] before any queue holds the waiter, read by the one
    /// side that claims it, so it needs no lock.
    waker: UnsafeCell<Option<Waker>>,
}

// SAFETY: `waker` is written only by the owner while no queue holds the
// waiter (`take`), and read only by the claiming side before it publishes
// `done` (`complete`); the rest is atomic.
unsafe impl Send for Waiter {}
// SAFETY: as above.
unsafe impl Sync for Waiter {}

impl Waiter {
    fn new() -> Arc<Self> {
        Arc::new(Self { selected: AtomicUsize::new(NONE), done: AtomicBool::new(false), waker: UnsafeCell::new(None) })
    }

    /// A waiter set to wake the caller: on a goroutine its own (kept across
    /// its waits, already holding its waker: a goroutine waits on one thing
    /// at a time), else from this thread's cache (Go's per-P `sudogcache`).
    fn take() -> Arc<Self> {
        if let Some(waiter) = crate::proc::take_goroutine_waiter().filter(Self::renew) {
            return waiter;
        }
        let waiter = WAITERS.with(|cache| cache.borrow_mut().pop()).filter(Self::renew).unwrap_or_else(Self::new);
        crate::proc::with_current_waker(|current| {
            // SAFETY: the waiter is this thread's alone (fresh or cached):
            // no queue holds it yet.
            let waker = unsafe { &mut *waiter.waker.get() };
            if !waker.as_ref().is_some_and(|stored| stored.will_wake(current)) {
                *waker = Some(current.clone());
            }
        });
        waiter
    }

    /// Readies a kept waiter for another wait; `false` while the side that
    /// completed its last one still holds it. Asked here and not in
    /// [`Self::recycle`]: that side lets go a moment after its owner sees
    /// `done`.
    fn renew(self: &Arc<Self>) -> bool {
        if Arc::strong_count(self) != 1 {
            return false;
        }
        // Pairs with the completing side's release of its reference (`Arc`
        // drops release): its read of `waker` after `done` happens before
        // `take` rewrites it.
        std::sync::atomic::fence(Ordering::Acquire);
        self.selected.store(NONE, Ordering::Relaxed);
        self.done.store(false, Ordering::Relaxed);
        true
    }

    /// Keeps the waiter, in no queue any more, for the next wait.
    fn recycle(self: Arc<Self>) {
        // A goroutine's own waiter goes back to it; its waker stays valid.
        let Some(waiter) = crate::proc::keep_goroutine_waiter(self) else { return };
        // The waker stays: the next wait on this thread is often the same
        // goroutine's, and `will_wake` then skips the clone.
        WAITERS.with(|cache| {
            let mut cache = cache.borrow_mut();
            if cache.len() < 16 {
                cache.push(waiter);
            }
        });
    }

    fn claim(&self, case: usize) -> bool {
        self.selected.compare_exchange(NONE, case, Ordering::AcqRel, Ordering::Acquire).is_ok()
    }

    /// Publishes the completion of a waiter this side claimed; the caller
    /// passes the claimed reference to [`wake`] after releasing the channel
    /// lock.
    fn complete(self: Arc<Self>) -> Arc<Self> {
        self.done.store(true, Ordering::Release);
        self
    }

    /// Wakes the owner of a waiter [`Self::complete`]d through `self`.
    fn wake_owner(&self) {
        // SAFETY: the owner writes `waker` only in `take`, on a waiter that
        // `renew` found this side's reference gone from (it checks the
        // count, then fences). So reading
        // it after `done`, through that reference, needs no clone of the
        // waker (two atomic operations on every hand-off).
        if let Some(waker) = unsafe { (*self.waker.get()).as_ref() } {
            waker.wake_by_ref();
        }
    }

    fn is_done(&self) -> bool {
        self.done.load(Ordering::Acquire)
    }

    /// Waits until completed, or until `deadline`; whether it completed.
    fn wait(self: &Arc<Self>, deadline: Option<Instant>) -> bool {
        // A thread spins briefly first, as crossbeam's `Backoff` does: a
        // hand-off across threads often completes within a few hundred
        // nanoseconds, far below a park and unpark. A goroutine does not:
        // suspending it runs another goroutine at once.
        let goroutine = crate::proc::is_goroutine();
        if !goroutine {
            for step in 0..SPIN_STEPS {
                if self.is_done() {
                    return true;
                }
                for _ in 0..(1u32 << step) {
                    std::hint::spin_loop();
                }
            }
        }
        match deadline {
            // Go `gopark`: the claiming side wakes the waker set in `take`;
            // any other wake of the goroutine or thread comes back here.
            None if goroutine => {
                while !self.is_done() {
                    crate::proc::park_current();
                }
                true
            }
            None => {
                while !self.is_done() {
                    std::thread::park();
                }
                true
            }
            Some(deadline) => block_on_until(WaitDone(self), deadline).is_some(),
        }
    }
}

struct WaitDone<'a>(&'a Arc<Waiter>);

impl Future for WaitDone<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        // The waiter's own waker (set in `take`, the goroutine's or the
        // thread's) wakes whoever polls this.
        if self.0.is_done() { Poll::Ready(()) } else { Poll::Pending }
    }
}

/// A queued wait on one channel (Go `sudog`).
struct Sudog<T> {
    waiter: Arc<Waiter>,
    case: usize,
    /// The value: a sender's until a receiver takes it, a receiver's once a
    /// sender gives it.
    elem: Elem<T>,
}

/// Go `sudog.elem`: the value's slot inside the waiting case. The case stays
/// put while queued: the select borrows it until it returns, and every entry
/// leaves the queues (popped by the completing side, or removed in pass 3)
/// before then.
struct Elem<T>(std::ptr::NonNull<Option<T>>);

// SAFETY: the slot is reached only by the side that claimed the entry's
// waiter (under the channel lock), before the waiter reads it after `done`.
unsafe impl<T: Send> Send for Elem<T> {}

impl<T> Elem<T> {
    fn new(slot: &UnsafeCell<Option<T>>) -> Self {
        Self(std::ptr::NonNull::new(slot.get()).expect("a slot address"))
    }

    /// Gives the waiting receiver its value.
    ///
    /// # Safety
    ///
    /// The caller claimed the entry's waiter and has not completed it yet.
    unsafe fn put(&self, value: T) {
        // SAFETY: the caller's contract: the waiter does not read its slot
        // until `done`, and the case outlives the queue entry.
        unsafe { *self.0.as_ptr() = Some(value) };
    }

    /// Takes the waiting sender's value.
    ///
    /// # Safety
    ///
    /// As [`Self::put`].
    unsafe fn take(&self) -> Option<T> {
        // SAFETY: as in `put`.
        unsafe { (*self.0.as_ptr()).take() }
    }
}

/// Go `waitq`. Go's queue links the waiters' own reused `sudog`s, so waiting
/// allocates nothing; here the first waiter sits in the channel itself, and
/// only a second one waiting at the same time takes a list.
struct WaitQueue<T> {
    /// Empty only when `rest` is.
    first: Option<Sudog<T>>,
    rest: VecDeque<Sudog<T>>,
}

impl<T> WaitQueue<T> {
    const fn new() -> Self {
        Self { first: None, rest: VecDeque::new() }
    }

    fn enqueue(&mut self, sudog: Sudog<T>) {
        if self.first.is_none() {
            self.first = Some(sudog);
        } else {
            self.rest.push_back(sudog);
        }
    }

    /// Pops the first entry whose waiter this side completes; entries of
    /// selects another case already completed are dropped (Go `dequeue`).
    fn dequeue(&mut self) -> Option<Sudog<T>> {
        while let Some(sudog) = std::mem::replace(&mut self.first, self.rest.pop_front()) {
            if sudog.case == LONE || sudog.waiter.claim(sudog.case) {
                return Some(sudog);
            }
        }
        None
    }

    /// Go `dequeueSudoG`: removes the entries of `waiter`.
    fn remove(&mut self, waiter: &Arc<Waiter>) {
        self.rest.retain(|sudog| !Arc::ptr_eq(&sudog.waiter, waiter));
        if self.first.as_ref().is_some_and(|sudog| Arc::ptr_eq(&sudog.waiter, waiter)) {
            self.first = self.rest.pop_front();
        }
    }
}

// ---------------------------------------------------------------------------
// The channel (Go `hchan`).

struct State<T> {
    buf: VecDeque<T>,
    cap: usize,
    recvq: WaitQueue<T>,
    sendq: WaitQueue<T>,
    senders: usize,
    receivers: usize,
}

impl<T> State<T> {
    /// Go `closed`: every sender is gone.
    fn closed(&self) -> bool {
        self.senders == 0
    }
}

struct Hchan<T> {
    /// Go `hchan.lock`. Untyped, so a select locks the channels of all its
    /// cases, whatever their element types, in address order (Go `sellock`).
    lock: Mutex<()>,
    /// Go's `hchan` fields, read and written only under `lock`.
    state: UnsafeCell<State<T>>,
}

// SAFETY: `state` is only reached through `state_locked`, under `lock`; the
// values cross threads, so `T: Send` is required, as for `Mutex<T>`.
unsafe impl<T: Send> Send for Hchan<T> {}
// SAFETY: as above.
unsafe impl<T: Send> Sync for Hchan<T> {}

impl<T> Hchan<T> {
    fn addr(&self) -> usize {
        std::ptr::from_ref(self).addr()
    }

    /// The channel's fields.
    ///
    /// # Safety
    ///
    /// The caller holds `self.lock` and holds no other reference returned
    /// by this call (each use is one scoped call; no call nests another on
    /// the same channel).
    #[allow(clippy::mut_from_ref)]
    unsafe fn state_locked(&self) -> &mut State<T> {
        debug_assert!(self.lock.is_locked(), "a channel's state read without its lock");
        // SAFETY: the caller's contract.
        unsafe { &mut *self.state.get() }
    }

    /// Runs `f` on the fields under the lock, then wakes whom it completed.
    fn with_locked<R>(&self, f: impl FnOnce(&mut State<T>, &mut Woken) -> R) -> R {
        let mut woken = None;
        let result = {
            let _guard = lock(&self.lock);
            // SAFETY: the lock is held; this is the only reference.
            f(unsafe { self.state_locked() }, &mut woken)
        };
        wake(woken);
        result
    }
}

/// Go `chansend` with the channel locked. `Err` gives the value back when
/// the send must wait (`Ok(Err)`), or fails because every receiver is gone.
fn send_locked<T>(state: &mut State<T>, value: T, wake: &mut Woken) -> Result<Result<(), T>, SendError<T>> {
    if state.receivers == 0 {
        return Err(SendError(value));
    }
    if let Some(receiver) = state.recvq.dequeue() {
        // SAFETY: `dequeue` claimed the receiver's waiter for this side.
        unsafe { receiver.elem.put(value) };
        *wake = Some(receiver.waiter.complete());
        return Ok(Ok(()));
    }
    if state.buf.len() < state.cap {
        state.buf.push_back(value);
        return Ok(Ok(()));
    }
    Ok(Err(value))
}

/// Go `chanrecv` with the channel locked: `Some(Ok)` a value, `Some(Err)`
/// closed and drained, `None` the receive must wait.
fn recv_locked<T>(state: &mut State<T>, wake: &mut Woken) -> Option<Result<T, RecvError>> {
    if let Some(sender) = state.sendq.dequeue() {
        // SAFETY: `dequeue` claimed the sender's waiter for this side.
        let given = unsafe { sender.elem.take() }.expect("a waiting sender holds its value");
        *wake = Some(sender.waiter.complete());
        // A full buffer: take its head and queue the sender's value behind.
        let value = match state.buf.pop_front() {
            Some(head) => {
                state.buf.push_back(given);
                head
            }
            None => given,
        };
        return Some(Ok(value));
    }
    if let Some(value) = state.buf.pop_front() {
        return Some(Ok(value));
    }
    if state.closed() {
        return Some(Err(RecvError));
    }
    None
}

/// The waiter a channel operation completed, woken once the channel lock is
/// released.
type Woken = Option<Arc<Waiter>>;

fn wake(woken: Woken) {
    if let Some(waiter) = woken {
        waiter.wake_owner();
    }
}

/// Go `gopark` for a lone send or receive whose sudog the caller queued
/// (under the channel lock, now released): waits until the other side
/// completes it, charging the wait to `site` when the block profile is on,
/// and returns the waiter to the cache. Its sudog's slot is the caller's to
/// read afterwards: the completing side popped the entry and is done with
/// it once `done` is published.
fn park_queued(waiter: Arc<Waiter>, site: &'static std::panic::Location<'static>) {
    let started = crate::block_profile::on().then(crate::proc::nanotime);
    waiter.wait(None);
    if let Some(started) = started {
        crate::block_profile::record(site, started);
    }
    waiter.recycle();
}

/// Go `make(chan T, capacity)`; capacity 0 is unbuffered (a rendezvous).
#[must_use]
pub fn bounded<T>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    let chan = Arc::new(Hchan {
        lock: Mutex::new(()),
        state: UnsafeCell::new(State {
            buf: VecDeque::with_capacity(if capacity == usize::MAX { 0 } else { capacity.min(64) }),
            cap: capacity,
            recvq: WaitQueue::new(),
            sendq: WaitQueue::new(),
            senders: 1,
            receivers: 1,
        }),
    });
    (Sender { chan: Arc::clone(&chan) }, Receiver { flavor: Flavor::Chan(chan) })
}

/// A channel whose sends never wait: the result channel of work handed to
/// other threads, which Go sizes to the senders so no send blocks.
#[must_use]
pub fn unbounded<T>() -> (Sender<T>, Receiver<T>) {
    bounded(usize::MAX)
}

/// The sending half (cloneable). The last one dropped closes the channel.
pub struct Sender<T> {
    chan: Arc<Hchan<T>>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        self.chan.with_locked(|state, _| state.senders += 1);
        Self { chan: Arc::clone(&self.chan) }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        // Go `closechan`: every waiting receiver wakes to the close.
        let wakers = self.chan.with_locked(|state, _| {
            state.senders -= 1;
            let mut wakers = Vec::new();
            if state.closed() {
                while let Some(receiver) = state.recvq.dequeue() {
                    wakers.push(receiver.waiter.complete());
                }
            }
            wakers
        });
        wakers.iter().for_each(|waiter| waiter.wake_owner());
    }
}

impl<T> std::fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Sender { .. }")
    }
}

impl<T> Sender<T> {
    /// Go `ch <- value`: waits for buffer space or, unbuffered, a receiver.
    ///
    /// # Errors
    ///
    /// Every receiver is gone; the value comes back.
    #[track_caller]
    pub fn send(&self, value: T) -> Result<(), SendError<T>> {
        let chan = &*self.chan;
        let mut woken = None;
        let guard = lock(&chan.lock);
        // SAFETY: the lock is held; this is the only reference.
        let state = unsafe { chan.state_locked() };
        let value = match send_locked(state, value, &mut woken) {
            Ok(Ok(())) => {
                drop(guard);
                wake(woken);
                return Ok(());
            }
            Ok(Err(value)) => value,
            Err(error) => return Err(error),
        };
        // Go `chansend`'s blocking half: the sudog is queued under the lock
        // the attempt took, so a lone send locks its channel once (not again
        // in a select's pass 1 and 2) and skips the select engine.
        let slot = UnsafeCell::new(Some(value));
        let waiter = Waiter::take();
        state.sendq.enqueue(Sudog { waiter: Arc::clone(&waiter), case: LONE, elem: Elem::new(&slot) });
        drop(guard);
        park_queued(waiter, std::panic::Location::caller());
        // The value still here: every receiver went away instead.
        match slot.into_inner() {
            None => Ok(()),
            Some(value) => Err(SendError(value)),
        }
    }

    /// Go `select { case ch <- value: case <-time.After(timeout): }`.
    ///
    /// # Errors
    ///
    /// `Timeout` or `Disconnected`; the value comes back.
    pub fn send_timeout(&self, value: T, timeout: Duration) -> Result<(), SendTimeoutError<T>> {
        let mut case = SendCase::new(self, value);
        if select_cases(&mut [&mut case], true, DefaultCase::After(timeout)) == DEFAULT {
            return Err(SendTimeoutError::Timeout(case.value.get_mut().take().expect("an unsent value")));
        }
        case.take().map_err(|SendError(value)| SendTimeoutError::Disconnected(value))
    }

    /// Go `select { case <-cancel: case ch <- value: }`, `cancel` polled
    /// first: a send that gives up when `cancel` delivers or closes.
    ///
    /// # Errors
    ///
    /// `cancel` fired first, or every receiver is gone; the value comes back.
    pub fn send_unless<U>(&self, value: T, cancel: &Receiver<U>) -> Result<(), SendError<T>> {
        let mut cancelled = RecvCase::new(cancel);
        let mut case = SendCase::new(self, value);
        if select_cases(&mut [&mut cancelled, &mut case], true, DefaultCase::None) == 0 {
            return Err(SendError(case.value.get_mut().take().expect("an unsent value")));
        }
        case.take()
    }

    /// Go `select { case <-cancel: case ch <- value: case <-time.After(timeout): }`,
    /// `cancel` polled first. The value comes back with the reason it was
    /// not sent, so a caller can retry it (Go's send-with-warning loops).
    ///
    /// # Errors
    ///
    /// `Cancelled`, `Timeout` or `Disconnected`, each with the value.
    pub fn send_unless_timeout<U>(&self, value: T, cancel: &Receiver<U>, timeout: Duration) -> Result<(), SendUnlessError<T>> {
        let mut cancelled = RecvCase::new(cancel);
        let mut case = SendCase::new(self, value);
        match select_cases(&mut [&mut cancelled, &mut case], true, DefaultCase::After(timeout)) {
            0 => Err(SendUnlessError::Cancelled(case.value.get_mut().take().expect("an unsent value"))),
            DEFAULT => Err(SendUnlessError::Timeout(case.value.get_mut().take().expect("an unsent value"))),
            _ => case.take().map_err(|SendError(value)| SendUnlessError::Disconnected(value)),
        }
    }

    /// Go `select { case ch <- value: default: }`.
    ///
    /// # Errors
    ///
    /// Full (no receiver waiting, unbuffered) or disconnected; the value
    /// comes back.
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        match self.chan.with_locked(|state, woken| send_locked(state, value, woken)) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(value)) => Err(TrySendError::Full(value)),
            Err(SendError(value)) => Err(TrySendError::Disconnected(value)),
        }
    }

    /// Whether both send to the same channel (Go `ch1 == ch2`).
    #[must_use]
    pub fn same_channel(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.chan, &other.chan)
    }

    /// Go `len(ch)`.
    #[must_use]
    pub fn len(&self) -> usize {
        self.chan.with_locked(|state, _| state.buf.len())
    }

    /// Whether nothing is buffered now.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether the buffer is full now (always, unbuffered).
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.chan.with_locked(|state, _| state.buf.len() >= state.cap)
    }

    /// Go `cap(ch)`; `None` for [`unbounded`].
    #[must_use]
    pub fn capacity(&self) -> Option<usize> {
        let cap = self.chan.with_locked(|state, _| state.cap);
        (cap != usize::MAX).then_some(cap)
    }
}

/// Why [`Sender::send_unless_timeout`] did not send; the value comes back.
#[derive(Debug, PartialEq, Eq)]
pub enum SendUnlessError<T> {
    /// The cancel channel delivered or closed first.
    Cancelled(T),
    /// The timeout passed first.
    Timeout(T),
    /// Every receiver is gone.
    Disconnected(T),
}

// ---------------------------------------------------------------------------
// Timers (Go `time.After`, `time.Tick`, and a nil channel).

enum Timer {
    /// Go's nil channel: never ready.
    Never,
    /// Go `time.After`: one value at `at`.
    After { at: Instant, fired: AtomicBool },
    /// Go `time.Tick`: a value every `period`; ticks a slow receiver misses
    /// are dropped.
    Tick { period: Duration, next: Mutex<Instant> },
}

impl Timer {
    /// The value, if due and not taken by another receiver.
    fn try_fire(&self) -> Option<Instant> {
        let now = Instant::now();
        match self {
            Self::Never => None,
            Self::After { at, fired } => {
                (now >= *at && !fired.swap(true, Ordering::AcqRel)).then_some(*at)
            }
            Self::Tick { period, next } => {
                let mut next = lock(next);
                (now >= *next).then(|| std::mem::replace(&mut *next, now + *period))
            }
        }
    }

    /// When it is next due; `None` if never.
    fn deadline(&self) -> Option<Instant> {
        match self {
            Self::Never => None,
            Self::After { at, fired } => (!fired.load(Ordering::Acquire)).then_some(*at),
            Self::Tick { next, .. } => Some(*lock(next)),
        }
    }
}

/// Go `time.After(duration)`.
#[must_use]
pub fn after(duration: Duration) -> Receiver<Instant> {
    at(Instant::now() + duration)
}

/// A channel that delivers `when` once, at `when`.
#[must_use]
pub fn at(when: Instant) -> Receiver<Instant> {
    timer(Timer::After { at: when, fired: AtomicBool::new(false) })
}

/// Go `time.Tick(period)`.
#[must_use]
pub fn tick(period: Duration) -> Receiver<Instant> {
    timer(Timer::Tick { period, next: Mutex::new(Instant::now() + period) })
}

/// Go `time.Ticker`: [`tick`] whose period can change, from another goroutine
/// too.
#[derive(Debug)]
pub struct Ticker {
    /// Go `Ticker.C`.
    pub c: Receiver<Instant>,
    periods: Sender<Option<Duration>>,
}

impl Ticker {
    /// Go `time.NewTicker(d)`; `None` is a ticker already stopped.
    #[must_use]
    pub fn new(period: Option<Duration>) -> Self {
        let (ticks, c) = bounded(1);
        let (periods, changes) = bounded::<Option<Duration>>(0);
        drop(crate::go::spawn(move || {
            let running = |period: Option<Duration>| period.map_or_else(never, tick);
            let mut timer = running(period);
            loop {
                crate::select! {
                    recv(changes) -> period => match period {
                        Ok(period) => timer = running(period),
                        // The ticker is gone.
                        Err(_) => return,
                    },
                    recv(timer) -> at => {
                        // A tick that finds the last one unread is dropped.
                        let _ = at.map(|at| ticks.try_send(at));
                    }
                }
            }
        }));
        Self { c, periods }
    }

    /// Go `Ticker.Reset(d)`: the next tick comes after `period`, and none of
    /// the old period does.
    pub fn reset(&self, period: Duration) {
        self.change(Some(period));
    }

    /// Go `Ticker.Stop()`: no tick comes any more.
    pub fn stop(&self) {
        self.change(None);
    }

    fn change(&self, period: Option<Duration>) {
        // The timer goroutine has taken the period when this returns, so only
        // a tick sent before it can be left.
        let _ = self.periods.send(period);
        let _ = self.c.try_recv();
    }
}

/// Go's nil channel: a receive never completes.
#[must_use]
pub fn never<T>() -> Receiver<T> {
    Receiver { flavor: Flavor::Timer(Arc::new(Timer::Never), |_| unreachable!("a nil channel never delivers")) }
}

fn timer(timer: Timer) -> Receiver<Instant> {
    Receiver { flavor: Flavor::Timer(Arc::new(timer), |instant| instant) }
}

// ---------------------------------------------------------------------------
// The receiving half.

enum Flavor<T> {
    Chan(Arc<Hchan<T>>),
    /// A timer channel; the function makes its value (only for `Instant`).
    Timer(Arc<Timer>, fn(Instant) -> T),
}

/// The receiving half (cloneable: Go channels have many receivers).
pub struct Receiver<T> {
    flavor: Flavor<T>,
}

impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        let flavor = match &self.flavor {
            Flavor::Chan(chan) => {
                chan.with_locked(|state, _| state.receivers += 1);
                Flavor::Chan(Arc::clone(chan))
            }
            Flavor::Timer(timer, make) => Flavor::Timer(Arc::clone(timer), *make),
        };
        Self { flavor }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        let Flavor::Chan(chan) = &self.flavor else { return };
        // The last receiver gone: waiting senders fail (crossbeam's
        // disconnection, which the port's callers rely on).
        let (wakers, dropped) = chan.with_locked(|state, _| {
            state.receivers -= 1;
            let mut wakers = Vec::new();
            if state.receivers != 0 {
                return (wakers, VecDeque::new());
            }
            while let Some(sender) = state.sendq.dequeue() {
                wakers.push(sender.waiter.complete());
            }
            (wakers, std::mem::take(&mut state.buf))
        });
        // The buffered values drop outside the lock: their drops may use
        // channels too.
        drop(dropped);
        wakers.iter().for_each(|waiter| waiter.wake_owner());
    }
}

impl<T> std::fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Receiver { .. }")
    }
}

impl<T> Receiver<T> {
    /// Go `<-ch`: waits for a value.
    ///
    /// # Errors
    ///
    /// The channel is closed (every sender gone) and drained.
    #[track_caller]
    pub fn recv(&self) -> Result<T, RecvError> {
        if let Flavor::Chan(chan) = &self.flavor {
            let mut woken = None;
            let guard = lock(&chan.lock);
            // SAFETY: the lock is held; this is the only reference.
            let state = unsafe { chan.state_locked() };
            if let Some(result) = recv_locked(state, &mut woken) {
                drop(guard);
                wake(woken);
                return result;
            }
            // Go `chanrecv`'s blocking half, as in `Sender::send`.
            let slot = UnsafeCell::new(None);
            let waiter = Waiter::take();
            state.recvq.enqueue(Sudog { waiter: Arc::clone(&waiter), case: LONE, elem: Elem::new(&slot) });
            drop(guard);
            park_queued(waiter, std::panic::Location::caller());
            // No value: the channel closed.
            return slot.into_inner().ok_or(RecvError);
        }
        let mut case = RecvCase::new(self);
        select_cases(&mut [&mut case], true, DefaultCase::None);
        case.take()
    }

    /// Go `select { case v := <-ch: case <-time.After(timeout): }`.
    ///
    /// # Errors
    ///
    /// `Timeout` when nothing came in time, `Disconnected` when the channel
    /// is closed and drained.
    #[track_caller]
    pub fn recv_timeout(&self, timeout: Duration) -> Result<T, RecvTimeoutError> {
        let mut case = RecvCase::new(self);
        if select_cases(&mut [&mut case], true, DefaultCase::After(timeout)) == DEFAULT {
            return Err(RecvTimeoutError::Timeout);
        }
        case.take().map_err(|RecvError| RecvTimeoutError::Disconnected)
    }

    /// Go `select { case v := <-ch: default: }`.
    ///
    /// # Errors
    ///
    /// Empty or disconnected.
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        let result = match &self.flavor {
            Flavor::Chan(chan) => chan.with_locked(recv_locked),
            Flavor::Timer(timer, make) => timer.try_fire().map(|instant| Ok(make(instant))),
        };
        match result {
            Some(Ok(value)) => Ok(value),
            Some(Err(RecvError)) => Err(TryRecvError::Disconnected),
            None => Err(TryRecvError::Empty),
        }
    }

    /// Go `for v := range ch`.
    pub fn iter(&self) -> Iter<'_, T> {
        Iter(self)
    }

    /// The values buffered now, without waiting.
    pub fn try_iter(&self) -> TryIter<'_, T> {
        TryIter(self)
    }

    /// Whether both receive from the same channel (Go `ch1 == ch2`).
    #[must_use]
    pub fn same_channel(&self, other: &Self) -> bool {
        match (&self.flavor, &other.flavor) {
            (Flavor::Chan(a), Flavor::Chan(b)) => Arc::ptr_eq(a, b),
            (Flavor::Timer(a, _), Flavor::Timer(b, _)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }

    /// Go `len(ch)`: the values buffered now.
    #[must_use]
    pub fn len(&self) -> usize {
        match &self.flavor {
            Flavor::Chan(chan) => chan.with_locked(|state, _| state.buf.len()),
            Flavor::Timer(..) => 0,
        }
    }

    /// Whether nothing is buffered now.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Go `cap(ch)`; `None` for [`unbounded`] and timers.
    #[must_use]
    pub fn capacity(&self) -> Option<usize> {
        match &self.flavor {
            Flavor::Chan(chan) => {
                let cap = chan.with_locked(|state, _| state.cap);
                (cap != usize::MAX).then_some(cap)
            }
            Flavor::Timer(..) => None,
        }
    }
}

/// Go `for v := range ch` ([`Receiver::iter`]).
pub struct Iter<'a, T>(&'a Receiver<T>);

impl<T> Iterator for Iter<'_, T> {
    type Item = T;

    fn next(&mut self) -> Option<T> {
        self.0.recv().ok()
    }
}

/// The values buffered now ([`Receiver::try_iter`]).
pub struct TryIter<'a, T>(&'a Receiver<T>);

impl<T> Iterator for TryIter<'_, T> {
    type Item = T;

    fn next(&mut self) -> Option<T> {
        self.0.try_recv().ok()
    }
}

/// Go `for v := range ch`, owning the receiver.
pub struct IntoIter<T>(Receiver<T>);

impl<T> Iterator for IntoIter<T> {
    type Item = T;

    fn next(&mut self) -> Option<T> {
        self.0.recv().ok()
    }
}

impl<T> IntoIterator for Receiver<T> {
    type Item = T;
    type IntoIter = IntoIter<T>;

    fn into_iter(self) -> IntoIter<T> {
        IntoIter(self)
    }
}

impl<'a, T> IntoIterator for &'a Receiver<T> {
    type Item = T;
    type IntoIter = Iter<'a, T>;

    fn into_iter(self) -> Iter<'a, T> {
        self.iter()
    }
}

// ---------------------------------------------------------------------------
// Select (Go `selectgo`).

/// One case of a select. Hidden: [`select!`](crate::select) builds them.
#[doc(hidden)]
pub trait SelectCase<'a> {
    /// The case's channel lock, or `None` (a timer).
    fn chan_lock(&self) -> Option<(usize, &'a Mutex<()>)>;
    /// Go pass 1, the channel locked: completes the case if it can now.
    fn poll_locked(&mut self, wake: &mut Woken) -> bool;
    /// Go pass 2, the channel locked: queues the waiter.
    fn enqueue_locked(&mut self, waiter: &Arc<Waiter>, case: usize);
    /// Go pass 3, the channel locked: removes the waiter's entry.
    fn dequeue_locked(&mut self, waiter: &Arc<Waiter>);
    /// The waiter was completed through this case: collect the result.
    fn finish(&mut self);
    /// A timer case's next due time.
    fn deadline(&self) -> Option<Instant>;
}

/// The default case of a select.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub enum DefaultCase {
    /// None: wait for a case.
    None,
    /// `default:`.
    Now,
    /// A timeout (crossbeam's `default(duration)`).
    After(Duration),
}

/// A receive case.
#[doc(hidden)]
pub struct RecvCase<'a, T> {
    receiver: &'a Receiver<T>,
    /// Go `sudog.elem` while queued.
    slot: UnsafeCell<Option<T>>,
    result: Option<Result<T, RecvError>>,
}

impl<'a, T> RecvCase<'a, T> {
    #[doc(hidden)]
    pub fn new(receiver: &'a Receiver<T>) -> Self {
        Self { receiver, slot: UnsafeCell::new(None), result: None }
    }

    /// The completed receive.
    #[doc(hidden)]
    pub fn take(&mut self) -> Result<T, RecvError> {
        self.result.take().expect("the selected receive completed")
    }
}

impl<'a, T> SelectCase<'a> for RecvCase<'a, T> {
    fn chan_lock(&self) -> Option<(usize, &'a Mutex<()>)> {
        match &self.receiver.flavor {
            Flavor::Chan(chan) => Some((chan.addr(), &chan.lock)),
            Flavor::Timer(..) => None,
        }
    }

    fn poll_locked(&mut self, wake: &mut Woken) -> bool {
        match &self.receiver.flavor {
            Flavor::Chan(chan) => {
                // SAFETY: the engine holds this channel's lock (pass 1).
                self.result = recv_locked(unsafe { chan.state_locked() }, wake);
                self.result.is_some()
            }
            Flavor::Timer(timer, make) => {
                self.result = timer.try_fire().map(|instant| Ok(make(instant)));
                self.result.is_some()
            }
        }
    }

    fn enqueue_locked(&mut self, waiter: &Arc<Waiter>, case: usize) {
        if let Flavor::Chan(chan) = &self.receiver.flavor {
            let elem = Elem::new(&self.slot);
            // SAFETY: the engine holds this channel's lock (pass 2).
            unsafe { chan.state_locked() }.recvq.enqueue(Sudog { waiter: Arc::clone(waiter), case, elem });
        }
    }

    fn dequeue_locked(&mut self, waiter: &Arc<Waiter>) {
        if let Flavor::Chan(chan) = &self.receiver.flavor {
            // SAFETY: the engine holds this channel's lock (pass 3).
            unsafe { chan.state_locked() }.recvq.remove(waiter);
        }
    }

    fn finish(&mut self) {
        // No value: the channel closed.
        self.result = Some(self.slot.get_mut().take().ok_or(RecvError));
    }

    fn deadline(&self) -> Option<Instant> {
        match &self.receiver.flavor {
            Flavor::Chan(_) => None,
            Flavor::Timer(timer, _) => timer.deadline(),
        }
    }
}

/// A send case.
#[doc(hidden)]
pub struct SendCase<'a, T> {
    sender: &'a Sender<T>,
    /// The value to send; Go `sudog.elem` while queued.
    value: UnsafeCell<Option<T>>,
    result: Option<Result<(), SendError<T>>>,
}

impl<'a, T> SendCase<'a, T> {
    #[doc(hidden)]
    pub fn new(sender: &'a Sender<T>, value: T) -> Self {
        Self { sender, value: UnsafeCell::new(Some(value)), result: None }
    }

    /// The completed send.
    #[doc(hidden)]
    pub fn take(&mut self) -> Result<(), SendError<T>> {
        self.result.take().expect("the selected send completed")
    }
}

impl<'a, T> SelectCase<'a> for SendCase<'a, T> {
    fn chan_lock(&self) -> Option<(usize, &'a Mutex<()>)> {
        Some((self.sender.chan.addr(), &self.sender.chan.lock))
    }

    fn poll_locked(&mut self, wake: &mut Woken) -> bool {
        let value = self.value.get_mut().take().expect("an unsent value");
        // SAFETY: the engine holds this channel's lock (pass 1).
        match send_locked(unsafe { self.sender.chan.state_locked() }, value, wake) {
            Ok(Ok(())) => self.result = Some(Ok(())),
            Ok(Err(value)) => {
                *self.value.get_mut() = Some(value);
                return false;
            }
            Err(error) => self.result = Some(Err(error)),
        }
        true
    }

    fn enqueue_locked(&mut self, waiter: &Arc<Waiter>, case: usize) {
        let elem = Elem::new(&self.value);
        // SAFETY: the engine holds this channel's lock (pass 2).
        unsafe { self.sender.chan.state_locked() }.sendq.enqueue(Sudog { waiter: Arc::clone(waiter), case, elem });
    }

    fn dequeue_locked(&mut self, waiter: &Arc<Waiter>) {
        // SAFETY: the engine holds this channel's lock (pass 3).
        unsafe { self.sender.chan.state_locked() }.sendq.remove(waiter);
        // Not this case: the value stays in `value`.
    }

    fn finish(&mut self) {
        // The value still here: every receiver went away instead.
        self.result = Some(match self.value.get_mut().take() {
            None => Ok(()),
            Some(value) => Err(SendError(value)),
        });
    }

    fn deadline(&self) -> Option<Instant> {
        None
    }
}

/// The most cases one select takes ([`select!`](crate::select)'s limit).
const MAX_CASES: usize = 32;

/// The cases' channel locks, held (Go `sellock`) until dropped: small, so a
/// plain send or receive moves four words, not an array of guards.
struct Locked<'a> {
    _first: Option<MutexGuard<'a, ()>>,
    _rest: Vec<MutexGuard<'a, ()>>,
}

/// Locks the cases' channels in address order, each once (Go `sellock`).
fn lock_all<'a>(cases: &[&mut (dyn SelectCase<'a> + '_)]) -> Locked<'a> {
    if let [case] = cases {
        return Locked { _first: case.chan_lock().map(|(_, mutex)| lock(mutex)), _rest: Vec::new() };
    }
    assert!(cases.len() <= MAX_CASES, "a select takes at most {MAX_CASES} cases");
    let mut locks: [Option<(usize, &'a Mutex<()>)>; MAX_CASES] = [None; MAX_CASES];
    let mut len = 0;
    for case in cases {
        if let Some(chan_lock) = case.chan_lock() {
            locks[len] = Some(chan_lock);
            len += 1;
        }
    }
    let locks = &mut locks[..len];
    locks.sort_unstable_by_key(|entry| entry.map(|(addr, _)| addr));
    let mut rest = Vec::with_capacity(len);
    let mut previous = None;
    for (addr, mutex) in locks.iter().flatten() {
        if previous != Some(*addr) {
            rest.push(lock(mutex));
            previous = Some(*addr);
        }
    }
    Locked { _first: None, _rest: rest }
}

/// Go `cheaprandn`: the first case pass 1 polls, so no case starves.
fn poll_start(len: usize) -> usize {
    thread_local! {
        static STATE: std::cell::Cell<u32> = const { std::cell::Cell::new(0x9E37_79B9) };
    }
    STATE.with(|state| {
        let mut x = state.get();
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        state.set(x);
        (x as usize) % len
    })
}

/// Go `selectgo`: runs one ready case (or the default) and returns its
/// index, or [`select_default`]'s value for the default.
#[doc(hidden)]
#[track_caller]
pub fn select_cases<'a>(cases: &mut [&mut (dyn SelectCase<'a> + '_)], biased: bool, default: DefaultCase) -> usize {
    if !crate::block_profile::on() {
        return select_cases_inner(cases, biased, default);
    }
    let site = std::panic::Location::caller();
    let started = crate::proc::nanotime();
    let index = select_cases_inner(cases, biased, default);
    crate::block_profile::record(site, started);
    index
}

fn select_cases_inner<'a>(cases: &mut [&mut (dyn SelectCase<'a> + '_)], biased: bool, default: DefaultCase) -> usize {
    let len = cases.len();
    let start = if biased || len <= 1 { 0 } else { poll_start(len) };
    let timeout = match default {
        DefaultCase::After(duration) => Some(Instant::now() + duration),
        DefaultCase::None | DefaultCase::Now => None,
    };
    'select: loop {
        // Pass 1: a case that is ready now.
        let mut woken = None;
        let guards = lock_all(cases);
        for offset in 0..len {
            let index = (start + offset) % len;
            if cases[index].poll_locked(&mut woken) {
                drop(guards);
                wake(woken);
                return index;
            }
        }
        if matches!(default, DefaultCase::Now) {
            return DEFAULT;
        }
        // Pass 2: queue on every channel.
        let waiter = Waiter::take();
        for offset in 0..len {
            let index = (start + offset) % len;
            cases[index].enqueue_locked(&waiter, index);
        }
        drop(guards);

        loop {
            let deadline = cases.iter().filter_map(|case| case.deadline()).chain(timeout).min();
            if waiter.wait(deadline) {
                break;
            }
            // A deadline passed: a timer case, or the timeout, claims the
            // waiter unless a channel completed it first.
            let now = Instant::now();
            let due = (0..len)
                .map(|offset| (start + offset) % len)
                .find(|&index| cases[index].deadline().is_some_and(|due| due <= now))
                .or_else(|| timeout.is_some_and(|timeout| timeout <= now).then_some(DEFAULT));
            let Some(due) = due else { continue };
            if !waiter.claim(due) {
                // Completed concurrently: it publishes `done` shortly.
                waiter.wait(None);
                break;
            }
            let guards = lock_all(cases);
            for case in cases.iter_mut() {
                case.dequeue_locked(&waiter);
            }
            drop(guards);
            waiter.recycle();
            if due == DEFAULT {
                return DEFAULT;
            }
            // Fire the timer (pass 1 does it); another receiver of the
            // same timer may have taken this tick.
            continue 'select;
        }

        // Pass 3: off every other queue (a lone case has none: the side
        // that completed it popped its entry).
        let selected = waiter.selected.load(Ordering::Acquire);
        if len > 1 {
            let guards = lock_all(cases);
            for (index, case) in cases.iter_mut().enumerate() {
                if index != selected {
                    case.dequeue_locked(&waiter);
                }
            }
            drop(guards);
        }
        cases[selected].finish();
        waiter.recycle();
        return selected;
    }
}

/// The index [`select_cases`] returns for the default case.
#[doc(hidden)]
#[must_use]
pub const fn select_default() -> usize {
    DEFAULT
}

/// Go `select` (crossbeam's syntax): the ready cases are polled in random
/// order.
///
/// ```ignore
/// select! {
///     recv(rx) -> value => ...,
///     send(tx, value) -> result => ...,
///     default => ...,              // or default(timeout) => ...
/// }
/// ```
#[macro_export]
macro_rules! select {
    ($($tokens:tt)*) => {
        $crate::__chan_select!(@parse false [] []
            [(0 __case0) (1 __case1) (2 __case2) (3 __case3) (4 __case4) (5 __case5) (6 __case6) (7 __case7)
              (8 __case8) (9 __case9) (10 __case10) (11 __case11) (12 __case12) (13 __case13) (14 __case14) (15 __case15)
              (16 __case16) (17 __case17) (18 __case18) (19 __case19) (20 __case20) (21 __case21) (22 __case22) (23 __case23)
              (24 __case24) (25 __case25) (26 __case26) (27 __case27) (28 __case28) (29 __case29) (30 __case30) (31 __case31)]
            $($tokens)*)
    };
}

/// [`select!`] polling the cases in the order written.
#[macro_export]
macro_rules! select_biased {
    ($($tokens:tt)*) => {
        $crate::__chan_select!(@parse true [] []
            [(0 __case0) (1 __case1) (2 __case2) (3 __case3) (4 __case4) (5 __case5) (6 __case6) (7 __case7)
              (8 __case8) (9 __case9) (10 __case10) (11 __case11) (12 __case12) (13 __case13) (14 __case14) (15 __case15)
              (16 __case16) (17 __case17) (18 __case18) (19 __case19) (20 __case20) (21 __case21) (22 __case22) (23 __case23)
              (24 __case24) (25 __case25) (26 __case26) (27 __case27) (28 __case28) (29 __case29) (30 __case30) (31 __case31)]
            $($tokens)*)
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __chan_select {
    // Case heads.
    (@parse $b:tt $cases:tt $d:tt [($i:tt $c:ident) $($free:tt)*] recv($rx:expr) -> $p:pat => $($rest:tt)*) => {
        $crate::__chan_select!(@body $b $cases $d [$($free)*] (recv $i $c $p ($rx)) $($rest)*)
    };
    (@parse $b:tt $cases:tt $d:tt [($i:tt $c:ident) $($free:tt)*] send($tx:expr, $value:expr) -> $p:pat => $($rest:tt)*) => {
        $crate::__chan_select!(@body $b $cases $d [$($free)*] (send $i $c $p ($tx) ($value)) $($rest)*)
    };
    (@parse $b:tt $cases:tt $d:tt $free:tt default($timeout:expr) => $($rest:tt)*) => {
        $crate::__chan_select!(@body $b $cases $d $free (after ($timeout)) $($rest)*)
    };
    (@parse $b:tt $cases:tt $d:tt $free:tt default => $($rest:tt)*) => {
        $crate::__chan_select!(@body $b $cases $d $free (now) $($rest)*)
    };
    (@parse $b:tt $cases:tt $d:tt $free:tt) => {
        $crate::__chan_select!(@emit $b $cases $d)
    };
    // Bodies: a block with or without a comma, or an expression.
    (@body $b:tt $cases:tt $d:tt $free:tt $head:tt $body:block, $($rest:tt)*) => {
        $crate::__chan_select!(@push $b $cases $d $free $head ($body) $($rest)*)
    };
    (@body $b:tt $cases:tt $d:tt $free:tt $head:tt $body:block $($rest:tt)*) => {
        $crate::__chan_select!(@push $b $cases $d $free $head ($body) $($rest)*)
    };
    (@body $b:tt $cases:tt $d:tt $free:tt $head:tt $body:expr, $($rest:tt)*) => {
        $crate::__chan_select!(@push $b $cases $d $free $head ($body) $($rest)*)
    };
    (@body $b:tt $cases:tt $d:tt $free:tt $head:tt $body:expr) => {
        $crate::__chan_select!(@push $b $cases $d $free $head ($body))
    };
    // Collect.
    (@push $b:tt [$($cases:tt)*] $d:tt $free:tt (recv $i:tt $c:ident $p:tt $rx:tt) $body:tt $($rest:tt)*) => {
        $crate::__chan_select!(@parse $b [$($cases)* (recv $i $c $p $body $rx)] $d $free $($rest)*)
    };
    (@push $b:tt [$($cases:tt)*] $d:tt $free:tt (send $i:tt $c:ident $p:tt $tx:tt $value:tt) $body:tt $($rest:tt)*) => {
        $crate::__chan_select!(@parse $b [$($cases)* (send $i $c $p $body $tx $value)] $d $free $($rest)*)
    };
    (@push $b:tt $cases:tt [] $free:tt $head:tt $body:tt $($rest:tt)*) => {
        $crate::__chan_select!(@parse $b $cases [$head $body] $free $($rest)*)
    };
    (@push $b:tt $cases:tt [$($d:tt)+] $free:tt $head:tt $body:tt $($rest:tt)*) => {
        ::core::compile_error!("a select has at most one default case")
    };
    // Emit.
    (@emit $b:tt [$(($kind:ident $i:tt $c:ident $p:tt $body:tt $($ctor:tt)*))*] [$($d:tt)*]) => {{
        $( $crate::__chan_select!(@decl $kind $c $($ctor)*); )*
        let __selected = $crate::chan::select_cases(
            &mut [$( &mut $c as &mut dyn $crate::chan::SelectCase<'_> ),*],
            $b,
            $crate::__chan_select!(@default $($d)*),
        );
        match __selected {
            $( $i => {
                let $p = $c.take();
                $body
            } )*
            _ => $crate::__chan_select!(@default_body $($d)*),
        }
    }};
    // `let x = &expr` keeps a temporary channel (`recv(after(d))`) alive
    // for the whole select.
    (@decl recv $c:ident ($rx:expr)) => {
        let $c = &$rx;
        #[allow(unused_mut)]
        let mut $c = $crate::chan::RecvCase::new($c);
    };
    (@decl send $c:ident ($tx:expr) ($value:expr)) => {
        let $c = &$tx;
        #[allow(unused_mut)]
        let mut $c = $crate::chan::SendCase::new($c, $value);
    };
    (@default) => { $crate::chan::DefaultCase::None };
    (@default (now) $body:tt) => { $crate::chan::DefaultCase::Now };
    (@default (after ($timeout:expr)) $body:tt) => { $crate::chan::DefaultCase::After($timeout) };
    (@default_body) => { ::core::unreachable!("a select without a default returns a case") };
    (@default_body $head:tt $body:tt) => { $body };
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proc;
    use std::time::{Duration, Instant};

    const STACK: usize = 256 * 1024;

    /// A lone waiter allocates nothing, as in Go: whether the peer answers
    /// before or after the wait begins does not change what a call costs,
    /// nor does a peer that lets go of the waiter after its owner woke.
    #[test]
    fn a_lone_wait_allocates_nothing() {
        let (senders, receivers): (Vec<_>, Vec<_>) = (0..8).map(|_| bounded::<usize>(1)).unzip();
        let sent = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&sent);
        let peer = std::thread::spawn(move || {
            for (value, sender) in senders.into_iter().enumerate() {
                while sender.chan.with_locked(|state, _| state.recvq.first.is_none()) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                sender.send(value).unwrap();
                counted.fetch_add(1, Ordering::Release);
            }
        });
        // The first wait makes the thread's waiter.
        assert_eq!(receivers[0].recv(), Ok(0));
        let before = tidb_jemalloc::thread_allocations();
        for (value, receiver) in receivers.iter().enumerate().skip(1) {
            while sent.load(Ordering::Acquire) < value {
                std::thread::yield_now();
            }
            assert_eq!(receiver.recv(), Ok(value));
        }
        assert_eq!(tidb_jemalloc::thread_allocations() - before, 0);
        peer.join().unwrap();
    }

    /// A goroutine waiting on an empty channel lets the goroutine that fills
    /// it (on the same worker) run; a full channel likewise.
    #[test]
    fn goroutines_on_one_worker_hand_values_through_a_channel() {
        let total = proc::spawn(STACK, || {
            let (sender, receiver) = bounded::<u32>(1);
            let producer = proc::spawn_local(STACK, move || {
                for value in 0..1000 {
                    sender.send(value).unwrap();
                }
            })
            .unwrap();
            let mut total = 0;
            while let Ok(value) = receiver.recv() {
                total += value;
            }
            producer.join().unwrap();
            total
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(total, (0..1000).sum::<u32>());
    }

    #[test]
    fn threads_and_goroutines_share_a_channel() {
        let (sender, receiver) = bounded::<u32>(4);
        let thread_receiver = receiver.clone();
        let goroutine = proc::spawn(STACK, move || {
            let mut taken = 0;
            while receiver.recv().is_ok() {
                taken += 1;
            }
            taken
        })
        .unwrap();
        let thread = std::thread::spawn(move || {
            let mut taken = 0;
            while thread_receiver.recv().is_ok() {
                taken += 1;
            }
            taken
        });
        for value in 0..10_000 {
            sender.send(value).unwrap();
        }
        drop(sender);
        assert_eq!(goroutine.join().unwrap() + thread.join().unwrap(), 10_000);
    }

    /// Go `close`-by-last-sender: a goroutine waiting on an empty channel
    /// wakes when the last senders are dropped, even when two of them drop
    /// at once on other threads.
    #[test]
    fn a_waiting_goroutine_sees_the_last_senders_drop_together() {
        for _ in 0..2_000 {
            let (sender, receiver) = bounded::<u32>(1);
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let waiting = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let flag = std::sync::Arc::clone(&waiting);
            drop(
                proc::spawn(STACK, move || {
                    flag.store(true, std::sync::atomic::Ordering::Release);
                    let _ = done_tx.send(receiver.recv().is_err());
                })
                .unwrap(),
            );
            while !waiting.load(std::sync::atomic::Ordering::Acquire) {
                std::thread::yield_now();
            }
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
            let other = sender.clone();
            let gate = std::sync::Arc::clone(&barrier);
            let thread = std::thread::spawn(move || {
                gate.wait();
                drop(other);
            });
            barrier.wait();
            drop(sender);
            thread.join().unwrap();
            assert_eq!(
                done_rx.recv_timeout(std::time::Duration::from_secs(5)),
                Ok(true),
                "the waiting goroutine missed the channel's disconnection"
            );
        }
    }

    /// Go's unbuffered channel: a send waits for the receiver, and the
    /// receiver gets the value the sender gave.
    #[test]
    fn an_unbuffered_send_waits_for_its_receiver() {
        let (sender, receiver) = bounded::<u32>(0);
        assert!(matches!(sender.try_send(1), Err(TrySendError::Full(1))), "no receiver is waiting");
        let sent = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = std::sync::Arc::clone(&sent);
        let goroutine = proc::spawn(STACK, move || {
            sender.send(7).unwrap();
            flag.store(true, std::sync::atomic::Ordering::Release);
        })
        .unwrap();
        std::thread::sleep(Duration::from_millis(20));
        assert!(!sent.load(std::sync::atomic::Ordering::Acquire), "the send completed without a receiver");
        assert_eq!(receiver.recv(), Ok(7));
        goroutine.join().unwrap();
        assert!(sent.load(std::sync::atomic::Ordering::Acquire));
    }

    /// Go `select { case ch <- v: case <-done: }` on an unbuffered channel
    /// nobody receives from: the send never fires, the other case does, and
    /// the value comes back unsent.
    #[test]
    fn an_unbuffered_select_send_fires_only_with_a_receiver() {
        let (sender, receiver) = bounded::<String>(0);
        let (done_tx, done_rx) = bounded::<()>(0);
        let goroutine = proc::spawn(STACK, move || {
            crate::select! {
                send(sender, "unsent".to_owned()) -> _ => "sent",
                recv(done_rx) -> _ => "done",
            }
        })
        .unwrap();
        std::thread::sleep(Duration::from_millis(20));
        drop(done_tx);
        assert_eq!(goroutine.join().unwrap(), "done");
        assert!(receiver.try_recv().is_err(), "the cancelled send left no value behind");
    }

    /// A select over channels of different element types takes whichever is
    /// ready, from a goroutine and from a thread, and its default and
    /// timeout fire when none is.
    #[test]
    fn select_takes_the_ready_case_and_its_default() {
        let (int_tx, int_rx) = bounded::<u32>(1);
        let (str_tx, str_rx) = bounded::<&'static str>(1);
        let picked = crate::select! {
            recv(int_rx) -> _ => 0,
            recv(str_rx) -> _ => 1,
            default => 2,
        };
        assert_eq!(picked, 2);
        let started = Instant::now();
        let picked = crate::select! {
            recv(int_rx) -> _ => 0,
            default(Duration::from_millis(20)) => 2,
        };
        assert_eq!(picked, 2);
        assert!(started.elapsed() >= Duration::from_millis(20));
        str_tx.send("x").unwrap();
        let goroutine = proc::spawn(STACK, move || {
            crate::select_biased! {
                recv(int_rx) -> value => value.map(|_| 0),
                recv(str_rx) -> value => value.map(|text| text.len() as u32 + 10),
            }
        })
        .unwrap();
        assert_eq!(goroutine.join().unwrap(), Ok(11));
        drop(int_tx);
    }

    /// A select waiting on several channels is completed by exactly one of
    /// them; the others keep their values for the next receive.
    #[test]
    fn a_waiting_select_is_completed_by_one_case_only() {
        for _ in 0..200 {
            let (a_tx, a_rx) = bounded::<u32>(1);
            let (b_tx, b_rx) = bounded::<u32>(1);
            let (a_rx2, b_rx2) = (a_rx.clone(), b_rx.clone());
            let goroutine = proc::spawn(STACK, move || {
                crate::select! {
                    recv(a_rx) -> value => value.unwrap(),
                    recv(b_rx) -> value => value.unwrap(),
                }
            })
            .unwrap();
            let senders = [std::thread::spawn(move || a_tx.send(1).unwrap()), std::thread::spawn(move || b_tx.send(2).unwrap())];
            for sender in senders {
                sender.join().unwrap();
            }
            let taken = goroutine.join().unwrap();
            let left: Vec<u32> = a_rx2.try_iter().chain(b_rx2.try_iter()).collect();
            assert_eq!(left.len(), 1, "one value is left for the next receive");
            assert_eq!(taken + left[0], 3);
        }
    }

    /// Go `time.After` and `time.Tick` in a select, and a nil channel.
    #[test]
    fn timers_fire_in_a_select() {
        let nil = never::<u32>();
        let started = Instant::now();
        let fired = crate::select! {
            recv(nil) -> _ => false,
            recv(after(Duration::from_millis(15))) -> _ => true,
        };
        assert!(fired && started.elapsed() >= Duration::from_millis(15));
        let ticker = tick(Duration::from_millis(5));
        for _ in 0..3 {
            ticker.recv().unwrap();
        }
        assert!(started.elapsed() >= Duration::from_millis(30));
    }

    /// A send waiting on a full channel fails once every receiver is gone.
    #[test]
    fn a_waiting_send_fails_when_the_receivers_go() {
        let (sender, receiver) = bounded::<u32>(1);
        sender.send(1).unwrap();
        let goroutine = proc::spawn(STACK, move || sender.send(2)).unwrap();
        std::thread::sleep(Duration::from_millis(10));
        drop(receiver);
        assert_eq!(goroutine.join().unwrap(), Err(SendError(2)));
    }

    /// Two goroutines on one worker handing values back and forth, for a
    /// profiler (run with `--ignored`).
    #[test]
    #[ignore = "a profiling load"]
    fn profile_same_worker_ping_pong() {
        let rounds: u32 = std::env::var("ROUNDS").ok().and_then(|v| v.parse().ok()).unwrap_or(5_000_000);
        let per_round = proc::spawn(STACK, move || {
            let (a_tx, a_rx) = bounded::<u32>(0);
            let (b_tx, b_rx) = bounded::<u32>(0);
            let peer = proc::spawn_local(STACK, move || {
                while let Ok(value) = a_rx.recv() {
                    b_tx.send(value).unwrap();
                }
            })
            .unwrap();
            let started = Instant::now();
            for i in 0..rounds {
                a_tx.send(i).unwrap();
                b_rx.recv().unwrap();
            }
            drop(a_tx);
            peer.join().unwrap();
            started.elapsed() / rounds
        })
        .unwrap()
        .join()
        .unwrap();
        println!("same-worker ping-pong round: {per_round:?}");
    }

    /// The scheduler alone: two goroutines on one worker yielding to each
    /// other (run with `--ignored --nocapture`).
    #[test]
    #[ignore = "a profiling load"]
    fn profile_same_worker_yield() {
        let rounds: u32 = std::env::var("ROUNDS").ok().and_then(|v| v.parse().ok()).unwrap_or(5_000_000);
        let per_yield = proc::spawn(STACK, move || {
            let other = proc::spawn_local(STACK, move || {
                for _ in 0..rounds {
                    proc::yield_now();
                }
            })
            .unwrap();
            let started = Instant::now();
            for _ in 0..rounds {
                proc::yield_now();
            }
            other.join().unwrap();
            started.elapsed() / (2 * rounds)
        })
        .unwrap()
        .join()
        .unwrap();
        println!("same-worker yield: {per_yield:?}");
    }

    /// Uncontended and ping-pong costs against crossbeam (run with
    /// `--ignored --nocapture`).
    #[test]
    #[ignore = "a benchmark"]
    fn bench_against_crossbeam() {
        const N: u32 = 1_000_000;
        let (tx, rx) = bounded::<u32>(1024);
        let started = Instant::now();
        for i in 0..N {
            tx.send(i).unwrap();
            rx.recv().unwrap();
        }
        let ours = started.elapsed();
        let (tx, rx) = crossbeam_channel::bounded::<u32>(1024);
        let started = Instant::now();
        for i in 0..N {
            tx.send(i).unwrap();
            rx.recv().unwrap();
        }
        let theirs = started.elapsed();
        println!("uncontended send+recv: chan {:?}/op, crossbeam {:?}/op", ours / N, theirs / N);

        const ROUNDS: u32 = 100_000;
        let ping_pong = |ours: bool| {
            let started = Instant::now();
            if ours {
                let (a_tx, a_rx) = bounded::<u32>(0);
                let (b_tx, b_rx) = bounded::<u32>(0);
                let peer = std::thread::spawn(move || {
                    while let Ok(value) = a_rx.recv() {
                        b_tx.send(value).unwrap();
                    }
                });
                for i in 0..ROUNDS {
                    a_tx.send(i).unwrap();
                    b_rx.recv().unwrap();
                }
                drop(a_tx);
                peer.join().unwrap();
            } else {
                let (a_tx, a_rx) = crossbeam_channel::bounded::<u32>(0);
                let (b_tx, b_rx) = crossbeam_channel::bounded::<u32>(0);
                let peer = std::thread::spawn(move || {
                    while let Ok(value) = a_rx.recv() {
                        b_tx.send(value).unwrap();
                    }
                });
                for i in 0..ROUNDS {
                    a_tx.send(i).unwrap();
                    b_rx.recv().unwrap();
                }
                drop(a_tx);
                peer.join().unwrap();
            }
            started.elapsed() / ROUNDS
        };
        println!("thread ping-pong round: chan {:?}, crossbeam {:?}", ping_pong(true), ping_pong(false));

        let goroutine_ping_pong = |same_worker: bool| {
            proc::spawn(STACK, move || {
                let (a_tx, a_rx) = bounded::<u32>(0);
                let (b_tx, b_rx) = bounded::<u32>(0);
                let echo = move || {
                    while let Ok(value) = a_rx.recv() {
                        b_tx.send(value).unwrap();
                    }
                };
                let started = Instant::now();
                let peer: Box<dyn FnOnce()> = if same_worker {
                    let handle = proc::spawn_local(STACK, echo).unwrap();
                    Box::new(move || handle.join().unwrap())
                } else {
                    let handle = std::thread::spawn(echo);
                    Box::new(move || handle.join().unwrap())
                };
                for i in 0..ROUNDS {
                    a_tx.send(i).unwrap();
                    b_rx.recv().unwrap();
                }
                drop(a_tx);
                peer();
                started.elapsed() / ROUNDS
            })
            .unwrap()
            .join()
            .unwrap()
        };
        println!(
            "goroutine ping-pong round: same worker {:?}, with a thread {:?}",
            goroutine_ping_pong(true),
            goroutine_ping_pong(false)
        );
    }

    /// Go `Ticker`: a reset ends the old period and its unread tick; a stopped
    /// ticker never ticks.
    #[test]
    fn a_reset_ticker_keeps_its_new_period() {
        let ticker = Ticker::new(None);
        assert!(ticker.c.recv_timeout(Duration::from_millis(20)).is_err());

        ticker.reset(Duration::from_millis(1));
        for _ in 0..3 {
            ticker.c.recv().unwrap();
        }

        let reset = Instant::now();
        ticker.reset(Duration::from_millis(50));
        ticker.c.recv().unwrap();
        assert!(reset.elapsed() >= Duration::from_millis(50));

        ticker.reset(Duration::from_millis(1));
        crate::proc::sleep(Duration::from_millis(10));
        ticker.stop();
        assert!(ticker.c.recv_timeout(Duration::from_millis(20)).is_err());
    }
}
