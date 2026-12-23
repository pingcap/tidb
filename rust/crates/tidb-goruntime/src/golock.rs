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

//! The raw locks under [`crate::sync`]: Go's `sync.Mutex` and `RWMutex`
//! semantics on goroutines that cannot move between threads.
//!
//! Go's mutex lets an arriving goroutine take a free lock ahead of a woken
//! waiter (normal mode), spins before it parks, and hands the lock to a
//! starving waiter by running that waiter on the unlocker's P, which costs
//! no thread wake. Here a woken waiter's worker thread must be woken
//! (~10-30 us): a lock that handed itself to waiters in FIFO order (as
//! async-lock does once one waited 500 us) passed at most once per thread
//! wake, so a lock taken by every statement convoyed (a 1.2 ms wait per
//! statement at 64 connections). These locks therefore never wait for a
//! woken waiter: unlocking frees the lock and wakes one waiter to compete
//! for it, and only once per [`HANDOFF_EVERY_NS`] does an unlock with
//! waiters hand the lock to the oldest of them, so no waiter starves.

use std::panic::Location;
use std::sync::atomic::{AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering};

use event_listener::Event;

use crate::proc::{block_on_at, nanotime};

/// How often an unlock with waiters hands the lock to the oldest waiter
/// instead of freeing it (parking_lot's eventual fairness; Go's starvation
/// mode starts after a waiter waited 1 ms).
const HANDOFF_EVERY_NS: u64 = 1_000_000;

/// How long a waiter spins before it parks (Go `lockSlow`'s spin, longer
/// because parking here costs a thread wake to undo).
const SPIN_NS: u64 = 20_000;

/// Retries `try_acquire` while this worker has nothing else to run (Go
/// `sync_runtime_canSpin`), up to [`SPIN_NS`].
pub(crate) fn spin_for(mut try_acquire: impl FnMut() -> bool) -> bool {
    let started = nanotime();
    let mut backoff = 1u32;
    loop {
        if !crate::proc::can_spin() || nanotime().saturating_sub(started) >= SPIN_NS {
            return false;
        }
        for _ in 0..backoff {
            std::hint::spin_loop();
        }
        backoff = (backoff * 2).min(64);
        if try_acquire() {
            return true;
        }
    }
}

/// Contended acquisitions, and those of them that parked.
pub(crate) static SPINS: AtomicU64 = AtomicU64::new(0);
pub(crate) static PARKS: AtomicU64 = AtomicU64::new(0);

/// The two sides of a full barrier between "store mine, then load yours" on
/// two threads, where one side runs far more often than the other: Linux's
/// `membarrier` makes every running thread of the process pass a full
/// barrier, so the frequent side only keeps the compiler from reordering.
/// Without it (another system, a sandbox that refuses the call) both sides
/// use a fence.
mod barrier {
    use std::sync::atomic::{compiler_fence, fence, AtomicU8, Ordering};

    /// No waiter asked yet: holders use a fence.
    const UNKNOWN: u8 = 0;
    /// Every waiter calls `membarrier`; holders need no fence.
    const REGISTERED: u8 = 1;
    const UNSUPPORTED: u8 = 2;
    static MEMBARRIER: AtomicU8 = AtomicU8::new(UNKNOWN);

    /// The frequent side, between its store and its load.
    #[inline]
    pub(super) fn holder() {
        if MEMBARRIER.load(Ordering::Relaxed) == REGISTERED {
            compiler_fence(Ordering::SeqCst);
        } else {
            fence(Ordering::SeqCst);
        }
    }

    /// The rare side, between its store and its load. A holder skips its
    /// fence only once a waiter found `membarrier` to work, and from then on
    /// every waiter calls it.
    pub(super) fn waiter() {
        fence(Ordering::SeqCst);
        if MEMBARRIER.load(Ordering::SeqCst) == UNKNOWN {
            // The first waiters may race here: registering twice is allowed,
            // and the first answer stands.
            let state = if sys::register() { REGISTERED } else { UNSUPPORTED };
            let _ = MEMBARRIER.compare_exchange(UNKNOWN, state, Ordering::SeqCst, Ordering::SeqCst);
        }
        if MEMBARRIER.load(Ordering::SeqCst) == REGISTERED {
            assert!(sys::synchronize(), "membarrier failed after its registration: {}", std::io::Error::last_os_error());
        }
    }

    #[cfg(target_os = "linux")]
    mod sys {
        fn membarrier(command: libc::c_int) -> bool {
            // SAFETY: `membarrier` takes no pointers and changes no memory.
            unsafe { libc::syscall(libc::SYS_membarrier, command, 0, 0) == 0 }
        }

        pub(super) fn register() -> bool {
            membarrier(libc::MEMBARRIER_CMD_REGISTER_PRIVATE_EXPEDITED)
        }

        pub(super) fn synchronize() -> bool {
            membarrier(libc::MEMBARRIER_CMD_PRIVATE_EXPEDITED)
        }
    }

    #[cfg(not(target_os = "linux"))]
    mod sys {
        pub(super) fn register() -> bool {
            false
        }

        pub(super) fn synchronize() -> bool {
            false
        }
    }
}

const FREE: u8 = 0;
const LOCKED: u8 = 1;
/// Held for the waiter an unlock handed the lock to.
const HANDED_OFF: u8 = 2;

/// Go `sync.Mutex`'s state.
///
/// Taking the lock is one atomic exchange, freeing it a plain store: the
/// holder frees the lock and then looks for waiters, a waiter announces
/// itself and then looks at the lock, and one of the two must see the other.
/// That takes a full barrier on both sides, which every unlock would pay for
/// the few that have a waiter, so the waiter pays for both ([`barrier`]).
pub struct RawMutex {
    held: AtomicU8,
    /// Goroutines past their spin, parked or about to.
    waiters: AtomicU32,
    event: Event,
    last_handoff: AtomicU64,
}

impl RawMutex {
    fn try_acquire(&self) -> bool {
        self.held.compare_exchange(FREE, LOCKED, Ordering::Acquire, Ordering::Relaxed).is_ok()
    }

    /// A waiter's attempt: a free lock, or one an unlock handed to the
    /// waiters (any waiter may claim it, so no hand-off waits on the one
    /// notification that announced it).
    fn try_acquire_waiting(&self) -> bool {
        self.try_acquire()
            || self.held.compare_exchange(HANDED_OFF, LOCKED, Ordering::Acquire, Ordering::Relaxed).is_ok()
    }

    /// Go `Mutex.lockSlow`.
    pub(crate) fn lock_at(&self, site: &'static Location<'static>) {
        #[cfg(feature = "lock-count")]
        count::note(site, std::ptr::from_ref(self).addr());
        if self.try_acquire() {
            return;
        }
        self.lock_slow(site);
    }

    #[cold]
    #[inline(never)]
    fn lock_slow(&self, site: &'static Location<'static>) {
        SPINS.fetch_add(1, Ordering::Relaxed);
        if spin_for(|| self.try_acquire()) {
            return;
        }
        self.lock_parking(site);
    }

    /// Waits without a first spin.
    fn lock_parking(&self, site: &'static Location<'static>) {
        PARKS.fetch_add(1, Ordering::Relaxed);
        loop {
            // An unlock that frees the lock after the barrier sees this
            // waiter and notifies the listener that already exists; one that
            // freed it before is seen by the attempt below.
            let listener = self.event.listen();
            self.waiters.fetch_add(1, Ordering::SeqCst);
            barrier::waiter();
            let acquired = self.try_acquire_waiting();
            if !acquired {
                block_on_at(site, listener);
            }
            self.waiters.fetch_sub(1, Ordering::Relaxed);
            if acquired {
                return;
            }
            if self.try_acquire_waiting() || spin_for(|| self.try_acquire_waiting()) {
                return;
            }
        }
    }

    /// Wakes one waiter to compete for the lock.
    #[cold]
    #[inline(never)]
    fn notify_waiter(&self) {
        self.event.notify_additional(1);
    }

    /// Whether this unlock hands the lock to its waiters.
    #[cold]
    #[inline(never)]
    fn hands_off(&self) -> bool {
        Self::handoff_due(&self.last_handoff)
    }

    fn handoff_due(last: &AtomicU64) -> bool {
        let now = nanotime();
        let previous = last.load(Ordering::Relaxed);
        now.saturating_sub(previous) >= HANDOFF_EVERY_NS
            && last.compare_exchange(previous, now, Ordering::Relaxed, Ordering::Relaxed).is_ok()
    }
}

// SAFETY: `held` grants the lock to exactly one holder: a CAS from FREE, or
// from HANDED_OFF by a waiter; only the holder stores to it.
unsafe impl lock_api::RawMutex for RawMutex {
    #[allow(clippy::declare_interior_mutable_const)]
    const INIT: Self = Self {
        held: AtomicU8::new(FREE),
        waiters: AtomicU32::new(0),
        event: Event::new(),
        last_handoff: AtomicU64::new(0),
    };

    type GuardMarker = lock_api::GuardSend;

    #[inline]
    #[track_caller]
    fn lock(&self) {
        #[cfg(feature = "lock-count")]
        count::note(Location::caller(), std::ptr::from_ref(self).addr());
        if self.try_acquire() {
            return;
        }
        self.lock_slow(Location::caller());
    }

    #[inline]
    #[track_caller]
    fn try_lock(&self) -> bool {
        #[cfg(feature = "lock-count")]
        count::note(Location::caller(), std::ptr::from_ref(self).addr());
        self.try_acquire()
    }

    #[inline]
    unsafe fn unlock(&self) {
        let hand_off = self.waiters.load(Ordering::Relaxed) != 0 && self.hands_off();
        self.held.store(if hand_off { HANDED_OFF } else { FREE }, Ordering::Release);
        barrier::holder();
        if self.waiters.load(Ordering::Relaxed) != 0 {
            self.notify_waiter();
        }
    }

    #[inline]
    fn is_locked(&self) -> bool {
        self.held.load(Ordering::Relaxed) == LOCKED
    }
}

/// The writer holds the lock.
const WRITER: usize = 1 << (usize::BITS - 1);
/// A writer waits: new readers wait behind it (Go `RWMutex`).
const WRITER_WAITING: usize = 1 << (usize::BITS - 2);
/// The lock was handed to a waiting writer.
const WRITER_HANDED_OFF: usize = 1 << (usize::BITS - 3);
const READERS: usize = WRITER_HANDED_OFF - 1;

/// Go `sync.RWMutex`'s state.
pub struct RawRwLock {
    state: AtomicUsize,
    waiting_writers: AtomicU32,
    waiting_readers: AtomicU32,
    writers: Event,
    readers: Event,
    last_handoff: AtomicU64,
}

impl RawRwLock {
    fn try_shared(&self) -> bool {
        let mut state = self.state.load(Ordering::Relaxed);
        loop {
            if state & (WRITER | WRITER_WAITING | WRITER_HANDED_OFF) != 0 || state & READERS == READERS {
                return false;
            }
            match self.state.compare_exchange_weak(state, state + 1, Ordering::Acquire, Ordering::Relaxed) {
                Ok(_) => return true,
                Err(current) => state = current,
            }
        }
    }

    /// A waiting writer's attempt: a free lock, or one an unlock handed to
    /// the waiting writers.
    fn try_exclusive_waiting(&self) -> bool {
        self.try_exclusive()
            || self
                .state
                .try_update(Ordering::Acquire, Ordering::Relaxed, |state| {
                    (state & WRITER_HANDED_OFF != 0).then_some((state & !WRITER_HANDED_OFF) | WRITER)
                })
                .is_ok()
    }

    fn try_exclusive(&self) -> bool {
        let mut state = self.state.load(Ordering::Relaxed);
        loop {
            if state & (WRITER | WRITER_HANDED_OFF | READERS) != 0 {
                return false;
            }
            match self.state.compare_exchange_weak(state, state | WRITER, Ordering::Acquire, Ordering::Relaxed) {
                Ok(_) => return true,
                Err(current) => state = current,
            }
        }
    }

    /// Go `RWMutex.RLock`'s wait.
    pub(crate) fn lock_shared_at(&self, site: &'static Location<'static>) {
        #[cfg(feature = "lock-count")]
        count::note(site, std::ptr::from_ref(self).addr());
        if self.try_shared() {
            return;
        }
        self.lock_shared_slow(site);
    }

    #[cold]
    #[inline(never)]
    fn lock_shared_slow(&self, site: &'static Location<'static>) {
        SPINS.fetch_add(1, Ordering::Relaxed);
        if spin_for(|| self.try_shared()) {
            return;
        }
        PARKS.fetch_add(1, Ordering::Relaxed);
        loop {
            let listener = self.readers.listen();
            self.waiting_readers.fetch_add(1, Ordering::SeqCst);
            if self.try_shared() {
                self.waiting_readers.fetch_sub(1, Ordering::SeqCst);
                return;
            }
            block_on_at(site, listener);
            self.waiting_readers.fetch_sub(1, Ordering::SeqCst);
            if self.try_shared() || spin_for(|| self.try_shared()) {
                return;
            }
        }
    }

    /// Go `RWMutex.Lock`'s wait: new readers wait behind a waiting writer.
    pub(crate) fn lock_exclusive_at(&self, site: &'static Location<'static>) {
        #[cfg(feature = "lock-count")]
        count::note(site, std::ptr::from_ref(self).addr());
        if self.try_exclusive() {
            return;
        }
        self.lock_exclusive_slow(site);
    }

    #[cold]
    #[inline(never)]
    fn lock_exclusive_slow(&self, site: &'static Location<'static>) {
        SPINS.fetch_add(1, Ordering::Relaxed);
        if spin_for(|| self.try_exclusive()) {
            return;
        }
        PARKS.fetch_add(1, Ordering::Relaxed);
        loop {
            let listener = self.writers.listen();
            if self.waiting_writers.fetch_add(1, Ordering::SeqCst) == 0 {
                self.state.fetch_or(WRITER_WAITING, Ordering::SeqCst);
            }
            let acquired = self.try_exclusive_waiting();
            if !acquired {
                block_on_at(site, listener);
            }
            if self.waiting_writers.fetch_sub(1, Ordering::SeqCst) == 1 {
                self.state.fetch_and(!WRITER_WAITING, Ordering::SeqCst);
                // Readers held back by this writer may go when it is done;
                // with none holding the lock now they may go at once.
                self.notify_readers();
            }
            if acquired || self.try_exclusive_waiting() || spin_for(|| self.try_exclusive_waiting()) {
                return;
            }
        }
    }

    fn notify_readers(&self) {
        if self.waiting_readers.load(Ordering::SeqCst) != 0 {
            self.readers.notify(usize::MAX);
        }
    }

    fn notify_writer(&self) {
        if self.waiting_writers.load(Ordering::SeqCst) != 0 {
            self.writers.notify_additional(1);
        }
    }
}

// SAFETY: a writer is admitted only by a CAS from a state without a writer,
// a hand-off or readers; a reader only by a CAS from a state without a
// writer, a waiting writer or a hand-off.
unsafe impl lock_api::RawRwLock for RawRwLock {
    #[allow(clippy::declare_interior_mutable_const)]
    const INIT: Self = Self {
        state: AtomicUsize::new(0),
        waiting_writers: AtomicU32::new(0),
        waiting_readers: AtomicU32::new(0),
        writers: Event::new(),
        readers: Event::new(),
        last_handoff: AtomicU64::new(0),
    };

    type GuardMarker = lock_api::GuardSend;

    #[track_caller]
    fn lock_shared(&self) {
        self.lock_shared_at(Location::caller());
    }

    #[track_caller]
    fn try_lock_shared(&self) -> bool {
        #[cfg(feature = "lock-count")]
        count::note(Location::caller(), std::ptr::from_ref(self).addr());
        self.try_shared()
    }

    unsafe fn unlock_shared(&self) {
        let previous = self.state.fetch_sub(1, Ordering::SeqCst);
        if previous & READERS == 1 {
            self.notify_writer();
        }
    }

    #[track_caller]
    fn lock_exclusive(&self) {
        self.lock_exclusive_at(Location::caller());
    }

    #[track_caller]
    fn try_lock_exclusive(&self) -> bool {
        #[cfg(feature = "lock-count")]
        count::note(Location::caller(), std::ptr::from_ref(self).addr());
        self.try_exclusive()
    }

    unsafe fn unlock_exclusive(&self) {
        if self.waiting_writers.load(Ordering::SeqCst) != 0 && RawMutex::handoff_due(&self.last_handoff) {
            let _ = self.state.try_update(Ordering::SeqCst, Ordering::Relaxed, |state| {
                Some((state & !WRITER) | WRITER_HANDED_OFF)
            });
            self.writers.notify_additional(1);
            return;
        }
        self.state.fetch_and(!WRITER, Ordering::SeqCst);
        self.notify_writer();
        self.notify_readers();
    }

    fn is_locked(&self) -> bool {
        self.state.load(Ordering::Relaxed) & (WRITER | WRITER_HANDED_OFF | READERS) != 0
    }

    fn is_locked_exclusive(&self) -> bool {
        self.state.load(Ordering::Relaxed) & (WRITER | WRITER_HANDED_OFF) != 0
    }
}

/// Locks `mutex`, charging a wait to `site` in the block profile.
pub(crate) fn lock_mutex_at<'a, T: ?Sized>(
    mutex: &'a lock_api::Mutex<RawMutex, T>,
    site: &'static Location<'static>,
) -> lock_api::MutexGuard<'a, RawMutex, T> {
    // SAFETY: `lock_at` returns holding the lock, which the guard releases.
    unsafe {
        mutex.raw().lock_at(site);
        mutex.make_guard_unchecked()
    }
}

/// Read-locks `lock`, charging a wait to `site`.
pub(crate) fn read_at<'a, T: ?Sized>(
    lock: &'a lock_api::RwLock<RawRwLock, T>,
    site: &'static Location<'static>,
) -> lock_api::RwLockReadGuard<'a, RawRwLock, T> {
    // SAFETY: `lock_shared_at` returns holding a read lock, which the guard
    // releases.
    unsafe {
        lock.raw().lock_shared_at(site);
        lock.make_read_guard_unchecked()
    }
}

/// Write-locks `lock`, charging a wait to `site`.
pub(crate) fn write_at<'a, T: ?Sized>(
    lock: &'a lock_api::RwLock<RawRwLock, T>,
    site: &'static Location<'static>,
) -> lock_api::RwLockWriteGuard<'a, RawRwLock, T> {
    // SAFETY: `lock_exclusive_at` returns holding the write lock, which the
    // guard releases.
    unsafe {
        lock.raw().lock_exclusive_at(site);
        lock.make_write_guard_unchecked()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use lock_api::{RawMutex as _, RawRwLock as _};

    use super::*;

    /// Runs `lock` on a thread; fails if it does not return within 5 s.
    fn returns_soon(lock: impl FnOnce() + Send + 'static) {
        let (done, finished) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            lock();
            let _ = done.send(());
        });
        finished
            .recv_timeout(Duration::from_secs(5))
            .expect("a handed-off lock was never claimed");
    }

    /// An unlock reads the waiter count while its only waiter is between a
    /// wake and its next wait; that waiter decrements the count, misses the
    /// hand-off's notification (it is not listening) and waits again. Its
    /// next attempt must claim the hand-off, or nobody ever will.
    #[test]
    fn a_waiter_that_missed_the_handoff_notification_claims_it() {
        let mutex = Arc::new(<RawMutex as lock_api::RawMutex>::INIT);
        mutex.lock();
        mutex.waiters.fetch_add(1, Ordering::SeqCst);
        // SAFETY: held above.
        unsafe { mutex.unlock() };
        assert_eq!(mutex.held.load(Ordering::SeqCst), HANDED_OFF);
        mutex.waiters.fetch_sub(1, Ordering::SeqCst);
        let waiter = Arc::clone(&mutex);
        returns_soon(move || waiter.lock());
        assert_eq!(mutex.held.load(Ordering::SeqCst), LOCKED);
    }

    /// Freeing the lock is a plain store followed by a look for waiters: an
    /// unlock that misses a waiter leaves it parked on a free lock. Each round
    /// frees the lock while the other thread is about to park, and the next
    /// round starts only once that thread had the lock, so no later unlock
    /// makes up for a missed waiter. What the holder writes last is in the
    /// waiter's cache, which keeps the store that frees the lock waiting
    /// behind it while the holder already looks for waiters.
    #[test]
    fn an_unlock_never_misses_a_waiter_about_to_park() {
        const ROUNDS: u64 = 300_000;
        #[repr(align(128))]
        struct Line(AtomicU64);
        struct Shared {
            mutex: RawMutex,
            /// The round whose lock is held, and the last whose waiter had it.
            held: Line,
            passed: Line,
            data: [Line; 16],
        }
        let shared = Arc::new(Shared {
            mutex: <RawMutex as lock_api::RawMutex>::INIT,
            held: Line(AtomicU64::new(0)),
            passed: Line(AtomicU64::new(0)),
            data: std::array::from_fn(|_| Line(AtomicU64::new(0))),
        });
        let waiter = Arc::clone(&shared);
        std::thread::spawn(move || {
            for round in 1..=ROUNDS {
                while waiter.held.0.load(Ordering::Acquire) != round {
                    std::hint::spin_loop();
                }
                for line in &waiter.data {
                    line.0.fetch_add(1, Ordering::Relaxed);
                }
                // Straight to the park: no spin to hide a missed waiter.
                waiter.mutex.lock_parking(Location::caller());
                // SAFETY: acquired above.
                unsafe { waiter.mutex.unlock() };
                waiter.passed.0.store(round, Ordering::Release);
            }
        });
        for round in 1..=ROUNDS {
            shared.mutex.lock();
            shared.held.0.store(round, Ordering::Release);
            for _ in 0..round % 512 {
                std::hint::spin_loop();
            }
            for line in &shared.data {
                line.0.store(round, Ordering::Relaxed);
            }
            // SAFETY: acquired above.
            unsafe { shared.mutex.unlock() };
            let freed = std::time::Instant::now();
            while shared.passed.0.load(Ordering::Acquire) != round {
                std::hint::spin_loop();
                assert!(freed.elapsed() < Duration::from_secs(20), "round {round}: a waiter stayed parked on a free lock");
            }
        }
        assert_eq!(shared.mutex.waiters.load(Ordering::SeqCst), 0);
    }

    /// The same interleaving for a writer of an `RwLock`.
    #[test]
    fn a_writer_that_missed_the_handoff_notification_claims_it() {
        let lock = Arc::new(<RawRwLock as lock_api::RawRwLock>::INIT);
        lock.lock_exclusive();
        lock.waiting_writers.store(1, Ordering::SeqCst);
        // SAFETY: held above.
        unsafe { lock.unlock_exclusive() };
        assert_ne!(lock.state.load(Ordering::SeqCst) & WRITER_HANDED_OFF, 0);
        lock.waiting_writers.store(0, Ordering::SeqCst);
        let writer = Arc::clone(&lock);
        returns_soon(move || writer.lock_exclusive());
        assert_eq!(lock.state.load(Ordering::SeqCst) & (WRITER | WRITER_HANDED_OFF | WRITER_WAITING), WRITER);
    }
}

/// Lock acquisitions by the calling thread, in builds with the `lock-count`
/// feature (the test builds): what a statement's lock budget counts
/// (tidb-session's `statements_stay_within_their_lock_budgets`).
///
/// Go takes no lock to reach state its goroutine owns; here interior
/// mutability behind `&self` is a `Mutex`, and every acquisition is two
/// atomic writes whether or not anyone else wants the lock (4.8% of a
/// write transaction's CPU on the testbed, over hundreds of sites none of
/// which shows in a profile). The count makes them visible per statement.
#[cfg(feature = "lock-count")]
pub mod count {
    use std::cell::{Cell, RefCell};
    use std::collections::HashMap;
    use std::panic::Location;

    thread_local! {
        static LOCKS: Cell<u64> = const { Cell::new(0) };
        static TRACING: Cell<bool> = const { Cell::new(false) };
        static SITES: RefCell<HashMap<&'static Location<'static>, u64>> = RefCell::new(HashMap::new());
        /// Sites (`file:line` parts) whose call chains [`sites_with_chains`] records.
        static CHAIN_FILTER: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
        static CHAINS: RefCell<HashMap<String, u64>> = RefCell::new(HashMap::new());
        /// The locks traced, by address, with the first site that took each.
        static ADDRESSES: RefCell<HashMap<usize, &'static Location<'static>>> = RefCell::new(HashMap::new());
    }

    // Not inlined: the count must not grow the frames of the functions
    // that take locks (the stack budgets measure the same test builds).
    #[inline(never)]
    pub(crate) fn note(site: &'static Location<'static>, lock: usize) {
        LOCKS.with(|locks| locks.set(locks.get() + 1));
        if TRACING.with(Cell::get) {
            note_site(site, lock);
        }
    }

    #[cold]
    #[inline(never)]
    fn note_site(site: &'static Location<'static>, lock: usize) {
        SITES.with(|sites| {
            if let Ok(mut sites) = sites.try_borrow_mut() {
                *sites.entry(site).or_default() += 1;
            }
        });
        ADDRESSES.with(|addresses| {
            if let Ok(mut addresses) = addresses.try_borrow_mut() {
                addresses.entry(lock).or_insert(site);
            }
        });
        let name = format!("{}:{}", site.file(), site.line());
        let wanted = CHAIN_FILTER.with(|filter| filter.borrow().iter().any(|part| name.contains(part.as_str())));
        if wanted {
            let chain = first_party_chain(&std::backtrace::Backtrace::force_capture().to_string());
            CHAINS.with(|chains| {
                if let Ok(mut chains) = chains.try_borrow_mut() {
                    *chains.entry(format!("{name}\n{chain}")).or_default() += 1;
                }
            });
        }
    }

    /// The TiDB and client frames of a captured backtrace, innermost first,
    /// past the lock machinery: who took the lock.
    fn first_party_chain(backtrace: &str) -> String {
        backtrace
            .lines()
            .filter_map(|line| line.trim_start().split_once(": ").map(|(_, symbol)| symbol))
            .filter(|symbol| symbol.contains("tidb_") || symbol.contains("tikv_client"))
            .filter(|symbol| !symbol.contains("golock") && !symbol.contains("lock_count"))
            .map(|symbol| symbol.rsplit_once("::h").filter(|(_, hash)| hash.len() == 16).map_or(symbol, |(name, _)| name))
            .take(10)
            .map(|symbol| format!("    <- {symbol}"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// [`sites`], also returning the call chains of the sites whose
    /// `file:line` contains one of `filter`, by how often each chain took
    /// the lock.
    pub fn sites_with_chains<R>(
        filter: &[&str],
        run: impl FnOnce() -> R,
    ) -> (R, Vec<(String, u64)>, Vec<(String, u64)>) {
        CHAIN_FILTER.with(|wanted| *wanted.borrow_mut() = filter.iter().map(|part| (*part).to_owned()).collect());
        CHAINS.with(|chains| chains.borrow_mut().clear());
        let (result, sites) = sites(run);
        CHAIN_FILTER.with(|wanted| wanted.borrow_mut().clear());
        let mut chains: Vec<(String, u64)> = CHAINS.with(|chains| std::mem::take(&mut *chains.borrow_mut())).into_iter().collect();
        chains.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        (result, sites, chains)
    }

    /// The locks this thread has taken so far (read, write and try locks
    /// included).
    #[must_use]
    pub fn thread_locks() -> u64 {
        LOCKS.with(Cell::get)
    }

    /// Replaces this thread's lock count with `count` and returns the one it
    /// held: [`crate::proc`] swaps a goroutine's own count in while it runs,
    /// so a goroutine's count is its own and not its worker's.
    pub(crate) fn exchange_thread_locks(count: u64) -> u64 {
        LOCKS.with(|locks| locks.replace(count))
    }

    /// Runs `run` and returns the address of every lock this thread took in
    /// it, with the source line that first took each: run it over two
    /// sessions' statements, and the addresses both returned are locks the
    /// sessions share (their counts are lines every core writes).
    pub fn addresses<R>(run: impl FnOnce() -> R) -> (R, HashMap<usize, String>) {
        ADDRESSES.with(|addresses| addresses.borrow_mut().clear());
        let (result, _) = sites(run);
        let taken = ADDRESSES.with(|addresses| std::mem::take(&mut *addresses.borrow_mut()));
        (result, taken.into_iter().map(|(lock, site)| (lock, format!("{}:{}", site.file(), site.line()))).collect())
    }

    /// Runs `run` and returns the locks this thread took in it by the source
    /// line that took them, most first.
    pub fn sites<R>(run: impl FnOnce() -> R) -> (R, Vec<(String, u64)>) {
        SITES.with(|sites| sites.borrow_mut().clear());
        TRACING.with(|tracing| tracing.set(true));
        let result = run();
        TRACING.with(|tracing| tracing.set(false));
        let taken = SITES.with(|sites| std::mem::take(&mut *sites.borrow_mut()));
        let mut taken: Vec<(String, u64)> =
            taken.into_iter().map(|(site, count)| (format!("{}:{}", site.file(), site.line()), count)).collect();
        taken.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        (result, taken)
    }
}

/// A [`RwLock`] whose readers each take one of [`SHARDED_RWLOCK_SHARDS`]
/// shard locks (by thread) and whose writers take them all: a read writes
/// only its thread's shard, not a reader count every core shares. For a
/// value read on every statement and written rarely (Go reads such data
/// lock-free through an atomic copy-on-write pointer).
pub struct ShardedRwLock<T: ?Sized> {
    shards: Box<[ShardLock]>,
    value: std::cell::UnsafeCell<T>,
}

/// One shard on its own cache lines.
#[repr(align(128))]
struct ShardLock(crate::sync::RwLock<()>);

/// How many shard locks a [`ShardedRwLock`] spreads its readers over.
pub const SHARDED_RWLOCK_SHARDS: usize = 32;

// SAFETY: the value is reached only through the guards, which hold a shard's
// read lock (shared access) or every shard's write lock (exclusive access),
// as an `RwLock<T>` would.
unsafe impl<T: ?Sized + Send> Send for ShardedRwLock<T> {}
// SAFETY: as above; readers on several threads share `&T`, so `T: Sync`.
unsafe impl<T: ?Sized + Send + Sync> Sync for ShardedRwLock<T> {}

fn sharded_rwlock_shard() -> usize {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    thread_local! {
        static SHARD: usize = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % SHARDED_RWLOCK_SHARDS;
    }
    SHARD.try_with(|shard| *shard).unwrap_or(0)
}

impl<T> ShardedRwLock<T> {
    /// A lock over `value`.
    pub fn new(value: T) -> Self {
        Self {
            shards: (0..SHARDED_RWLOCK_SHARDS).map(|_| ShardLock(crate::sync::RwLock::new(()))).collect(),
            value: std::cell::UnsafeCell::new(value),
        }
    }
}

impl<T: Default> Default for ShardedRwLock<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T: ?Sized> std::fmt::Debug for ShardedRwLock<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("ShardedRwLock").finish_non_exhaustive()
    }
}

impl<T: ?Sized> ShardedRwLock<T> {
    /// Go `RWMutex.RLock`: this thread's shard, shared.
    ///
    /// # Errors
    ///
    /// Never (no poisoning).
    #[track_caller]
    pub fn read(&self) -> std::sync::LockResult<ShardedRwLockReadGuard<'_, T>> {
        let shard = self.shards[sharded_rwlock_shard()].0.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        // SAFETY: a shard's read lock excludes every writer (a writer holds
        // all shards), so shared access is sound while the guard lives.
        Ok(ShardedRwLockReadGuard { _shard: shard, value: unsafe { &*self.value.get() } })
    }

    /// Go `RWMutex.Lock`: every shard, in order.
    ///
    /// # Errors
    ///
    /// Never (no poisoning).
    #[track_caller]
    pub fn write(&self) -> std::sync::LockResult<ShardedRwLockWriteGuard<'_, T>> {
        let shards = self
            .shards
            .iter()
            .map(|shard| shard.0.write().unwrap_or_else(std::sync::PoisonError::into_inner))
            .collect();
        // SAFETY: every shard's write lock excludes every reader and writer.
        Ok(ShardedRwLockWriteGuard { _shards: shards, value: unsafe { &mut *self.value.get() } })
    }
}

/// [`ShardedRwLock::read`]'s guard.
pub struct ShardedRwLockReadGuard<'a, T: ?Sized> {
    _shard: crate::sync::RwLockReadGuard<'a, ()>,
    value: &'a T,
}

impl<T: ?Sized> std::ops::Deref for ShardedRwLockReadGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.value
    }
}

/// [`ShardedRwLock::write`]'s guard.
pub struct ShardedRwLockWriteGuard<'a, T: ?Sized> {
    _shards: Vec<crate::sync::RwLockWriteGuard<'a, ()>>,
    value: &'a mut T,
}

impl<T: ?Sized> std::ops::Deref for ShardedRwLockWriteGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.value
    }
}

impl<T: ?Sized> std::ops::DerefMut for ShardedRwLockWriteGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        self.value
    }
}

#[cfg(test)]
mod sharded_rwlock_tests {
    use super::ShardedRwLock;
    use std::sync::Arc;

    /// Readers on many threads see a writer's whole update or none of it.
    #[test]
    fn readers_never_see_half_a_write() {
        let lock = Arc::new(ShardedRwLock::new((0u64, 0u64)));
        let writer = {
            let lock = Arc::clone(&lock);
            std::thread::spawn(move || {
                for i in 1..=2000 {
                    let mut value = lock.write().unwrap();
                    value.0 = i;
                    value.1 = i;
                }
            })
        };
        let readers: Vec<_> = (0..8)
            .map(|_| {
                let lock = Arc::clone(&lock);
                std::thread::spawn(move || {
                    for _ in 0..20000 {
                        let value = lock.read().unwrap();
                        assert_eq!(value.0, value.1);
                    }
                })
            })
            .collect();
        writer.join().unwrap();
        for reader in readers {
            reader.join().unwrap();
        }
        assert_eq!(*lock.read().unwrap(), (2000, 2000));
    }
}
