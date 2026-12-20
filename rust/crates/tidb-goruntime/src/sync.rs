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

//! Go's `sync` locks with `std::sync`'s API.
//!
//! A goroutine ([`crate::proc`]) that waits for a lock suspends, so the lock's
//! holder, possibly a goroutine suspended on the same worker while it holds
//! the lock across a TiKV read, runs and releases it. A std lock would block
//! the worker thread instead and never let the holder run. On a plain thread
//! these park the thread, as std's do.
//!
//! As in Go there is no poisoning: a panic while a lock is held releases it,
//! and `lock` always returns `Ok` (std's `LockResult`, so callers written for
//! std keep compiling).

use std::fmt;
use std::panic::Location;
use std::sync::{LockResult, TryLockError, TryLockResult};
use std::time::{Duration, Instant};

use crate::golock::{lock_mutex_at, read_at, write_at, RawMutex, RawRwLock};
use crate::proc::{block_on, block_on_at, block_on_until};

/// Go `sync.Mutex`, with `std::sync::Mutex`'s API.
pub struct Mutex<T: ?Sized> {
    inner: lock_api::Mutex<RawMutex, T>,
}

/// A held [`Mutex`].
pub type MutexGuard<'a, T> = lock_api::MutexGuard<'a, RawMutex, T>;

impl<T> Mutex<T> {
    /// A new unlocked mutex.
    pub const fn new(value: T) -> Self {
        Self { inner: lock_api::Mutex::const_new(<RawMutex as lock_api::RawMutex>::INIT, value) }
    }

    /// The value, consuming the mutex.
    ///
    /// # Errors
    ///
    /// Never (no poisoning).
    pub fn into_inner(self) -> LockResult<T> {
        Ok(self.inner.into_inner())
    }
}

impl<T: Default> Default for Mutex<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T: ?Sized> Mutex<T> {
    /// Go `Mutex.Lock`: waits until the mutex is free.
    ///
    /// # Errors
    ///
    /// Never (no poisoning).
    #[track_caller]
    pub fn lock(&self) -> LockResult<MutexGuard<'_, T>> {
        Ok(lock_mutex_at(&self.inner, Location::caller()))
    }

    /// Go `Mutex.TryLock`.
    ///
    /// # Errors
    ///
    /// `WouldBlock` while another holder has it.
    pub fn try_lock(&self) -> TryLockResult<MutexGuard<'_, T>> {
        self.inner.try_lock().ok_or(TryLockError::WouldBlock)
    }

    /// The value through a unique reference.
    ///
    /// # Errors
    ///
    /// Never (no poisoning).
    pub fn get_mut(&mut self) -> LockResult<&mut T> {
        Ok(self.inner.get_mut())
    }

    /// Always `false`: Go's locks are never poisoned.
    pub fn is_poisoned(&self) -> bool {
        false
    }

    /// Nothing to clear (no poisoning).
    pub fn clear_poison(&self) {}
}

// As std's: a panic while a lock is held leaves no broken invariant visible
// through it that Go code would not also see.
impl<T: ?Sized> std::panic::UnwindSafe for Mutex<T> {}
impl<T: ?Sized> std::panic::RefUnwindSafe for Mutex<T> {}
impl<T: ?Sized> std::panic::UnwindSafe for RwLock<T> {}
impl<T: ?Sized> std::panic::RefUnwindSafe for RwLock<T> {}
impl std::panic::UnwindSafe for Condvar {}
impl std::panic::RefUnwindSafe for Condvar {}

impl<T> From<T> for Mutex<T> {
    fn from(value: T) -> Self {
        Self::new(value)
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for Mutex<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("Mutex");
        match self.inner.try_lock() {
            Some(guard) => debug.field("data", &&*guard),
            None => debug.field("data", &format_args!("<locked>")),
        };
        debug.finish_non_exhaustive()
    }
}

/// Go `sync.RWMutex`, with `std::sync::RwLock`'s API. A waiting writer holds
/// back new readers, as Go's does.
pub struct RwLock<T: ?Sized> {
    inner: lock_api::RwLock<RawRwLock, T>,
}

/// A [`RwLock`] held for reading.
pub type RwLockReadGuard<'a, T> = lock_api::RwLockReadGuard<'a, RawRwLock, T>;
/// A [`RwLock`] held for writing.
pub type RwLockWriteGuard<'a, T> = lock_api::RwLockWriteGuard<'a, RawRwLock, T>;

impl<T> RwLock<T> {
    /// A new unlocked lock.
    pub const fn new(value: T) -> Self {
        Self { inner: lock_api::RwLock::const_new(<RawRwLock as lock_api::RawRwLock>::INIT, value) }
    }

    /// The value, consuming the lock.
    ///
    /// # Errors
    ///
    /// Never (no poisoning).
    pub fn into_inner(self) -> LockResult<T> {
        Ok(self.inner.into_inner())
    }
}

impl<T: Default> Default for RwLock<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T: ?Sized> RwLock<T> {
    /// Go `RWMutex.RLock`.
    ///
    /// # Errors
    ///
    /// Never (no poisoning).
    #[track_caller]
    pub fn read(&self) -> LockResult<RwLockReadGuard<'_, T>> {
        Ok(read_at(&self.inner, Location::caller()))
    }

    /// Go `RWMutex.Lock`.
    ///
    /// # Errors
    ///
    /// Never (no poisoning).
    #[track_caller]
    pub fn write(&self) -> LockResult<RwLockWriteGuard<'_, T>> {
        Ok(write_at(&self.inner, Location::caller()))
    }

    /// Go `RWMutex.TryRLock`.
    ///
    /// # Errors
    ///
    /// `WouldBlock` while a writer holds or waits for it.
    pub fn try_read(&self) -> TryLockResult<RwLockReadGuard<'_, T>> {
        self.inner.try_read().ok_or(TryLockError::WouldBlock)
    }

    /// Go `RWMutex.TryLock`.
    ///
    /// # Errors
    ///
    /// `WouldBlock` while it is held.
    pub fn try_write(&self) -> TryLockResult<RwLockWriteGuard<'_, T>> {
        self.inner.try_write().ok_or(TryLockError::WouldBlock)
    }

    /// The value through a unique reference.
    ///
    /// # Errors
    ///
    /// Never (no poisoning).
    pub fn get_mut(&mut self) -> LockResult<&mut T> {
        Ok(self.inner.get_mut())
    }

    /// Always `false`: Go's locks are never poisoned.
    pub fn is_poisoned(&self) -> bool {
        false
    }

    /// Nothing to clear (no poisoning).
    pub fn clear_poison(&self) {}
}

impl<T> From<T> for RwLock<T> {
    fn from(value: T) -> Self {
        Self::new(value)
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for RwLock<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("RwLock");
        match self.inner.try_read() {
            Some(guard) => debug.field("data", &&*guard),
            None => debug.field("data", &format_args!("<locked>")),
        };
        debug.finish_non_exhaustive()
    }
}

/// Whether a [`Condvar`] wait ended by its timeout (`std`'s type cannot be
/// built outside std).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WaitTimeoutResult(bool);

impl WaitTimeoutResult {
    /// Whether the wait timed out.
    #[must_use]
    pub fn timed_out(&self) -> bool {
        self.0
    }
}

/// Go `sync.Cond`, with `std::sync::Condvar`'s API: a notification wakes only
/// waiters already waiting.
#[derive(Default)]
pub struct Condvar {
    event: event_listener::Event,
}

impl Condvar {
    /// A new condition variable.
    #[must_use]
    pub const fn new() -> Self {
        Self { event: event_listener::Event::new() }
    }

    /// Go `Cond.Wait`: releases the lock, waits for a notification, and
    /// takes the lock again. May wake spuriously.
    ///
    /// # Errors
    ///
    /// Never (no poisoning).
    #[track_caller]
    pub fn wait<'a, T: ?Sized>(&self, guard: MutexGuard<'a, T>) -> LockResult<MutexGuard<'a, T>> {
        // Listening before the release: a notification after it is not lost.
        let listener = self.event.listen();
        let mutex = lock_api::MutexGuard::mutex(&guard);
        drop(guard);
        let site = Location::caller();
        block_on_at(site, listener);
        Ok(lock_mutex_at(mutex, site))
    }

    /// Waits while `condition` holds.
    ///
    /// # Errors
    ///
    /// Never (no poisoning).
    pub fn wait_while<'a, T: ?Sized, F: FnMut(&mut T) -> bool>(
        &self,
        mut guard: MutexGuard<'a, T>,
        mut condition: F,
    ) -> LockResult<MutexGuard<'a, T>> {
        while condition(&mut *guard) {
            guard = self.wait(guard)?;
        }
        Ok(guard)
    }

    /// [`Condvar::wait`] for at most `timeout`.
    ///
    /// # Errors
    ///
    /// Never (no poisoning).
    #[track_caller]
    pub fn wait_timeout<'a, T: ?Sized>(
        &self,
        guard: MutexGuard<'a, T>,
        timeout: Duration,
    ) -> LockResult<(MutexGuard<'a, T>, WaitTimeoutResult)> {
        let deadline = Instant::now().checked_add(timeout);
        let listener = self.event.listen();
        let mutex = lock_api::MutexGuard::mutex(&guard);
        drop(guard);
        let notified = match deadline {
            Some(deadline) => block_on_until(listener, deadline).is_some(),
            None => {
                block_on(listener);
                true
            }
        };
        Ok((lock_mutex_at(mutex, Location::caller()), WaitTimeoutResult(!notified)))
    }

    /// Waits while `condition` holds, for at most `timeout` in all.
    ///
    /// # Errors
    ///
    /// Never (no poisoning).
    pub fn wait_timeout_while<'a, T: ?Sized, F: FnMut(&mut T) -> bool>(
        &self,
        mut guard: MutexGuard<'a, T>,
        timeout: Duration,
        mut condition: F,
    ) -> LockResult<(MutexGuard<'a, T>, WaitTimeoutResult)> {
        let deadline = Instant::now().checked_add(timeout);
        loop {
            if !condition(&mut *guard) {
                return Ok((guard, WaitTimeoutResult(false)));
            }
            let left = match deadline {
                Some(deadline) => match deadline.checked_duration_since(Instant::now()) {
                    Some(left) if !left.is_zero() => left,
                    _ => return Ok((guard, WaitTimeoutResult(true))),
                },
                None => Duration::MAX,
            };
            guard = self.wait_timeout(guard, left)?.0;
        }
    }

    /// Go `Cond.Signal`.
    pub fn notify_one(&self) {
        // One more waiter per call, as Go's: `notify(1)` would do nothing
        // while an earlier notified waiter has not run yet.
        self.event.notify_additional(1);
    }

    /// Go `Cond.Broadcast`.
    pub fn notify_all(&self) {
        self.event.notify(usize::MAX);
    }
}

impl fmt::Debug for Condvar {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Condvar").finish_non_exhaustive()
    }
}

/// `std::sync::Barrier`'s API over Go-style locks: a goroutine waiting at the
/// barrier suspends, so the others (on its worker too) can arrive.
pub struct Barrier {
    state: Mutex<(usize, usize)>,
    arrived: Condvar,
    parties: usize,
}

/// Whether this [`Barrier::wait`] call was the one that released the others.
#[derive(Debug)]
pub struct BarrierWaitResult(bool);

impl BarrierWaitResult {
    /// Exactly one waiter per generation is the leader.
    #[must_use]
    pub fn is_leader(&self) -> bool {
        self.0
    }
}

impl Barrier {
    /// A barrier that releases every `parties` waiters.
    #[must_use]
    pub const fn new(parties: usize) -> Self {
        Self { state: Mutex::new((0, 0)), arrived: Condvar::new(), parties }
    }

    /// Waits until `parties` callers have arrived.
    pub fn wait(&self) -> BarrierWaitResult {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let generation = state.1;
        state.0 += 1;
        if state.0 < self.parties {
            let _released = self
                .arrived
                .wait_while(state, |state| state.1 == generation)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            BarrierWaitResult(false)
        } else {
            state.0 = 0;
            state.1 = state.1.wrapping_add(1);
            self.arrived.notify_all();
            BarrierWaitResult(true)
        }
    }
}

impl fmt::Debug for Barrier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Barrier").finish_non_exhaustive()
    }
}

/// Goroutine-aware `std::sync::OnceLock`.
///
/// Fast-path reads (`get`, already-initialized `get_or_init`) delegate directly
/// to `std::sync::OnceLock::get` without locking. When two goroutines race to
/// initialize the cell, serialization happens on a goroutine-aware [`Mutex`]
/// and `f()` runs BEFORE writing to the inner `std::sync::OnceLock`, so a
/// waiter suspends its goroutine instead of blocking the OS worker thread in a
/// futex while an initializer suspends on another goroutine-aware lock or I/O.
pub struct OnceLock<T> {
    init_lock: Mutex<()>,
    cell: std::sync::OnceLock<T>,
}

impl<T> OnceLock<T> {
    /// Creates a new empty cell.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            init_lock: Mutex::new(()),
            cell: std::sync::OnceLock::new(),
        }
    }

    /// Gets the reference to the underlying value if initialized.
    #[inline]
    pub fn get(&self) -> Option<&T> {
        self.cell.get()
    }

    /// Sets the contents of this cell to `value`, returning `Err(value)` if already full.
    pub fn set(&self, value: T) -> Result<(), T> {
        if self.cell.get().is_some() {
            return Err(value);
        }
        let _guard = self.init_lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        self.cell.set(value)
    }

    /// Gets the contents of the cell, initializing it with `f` if empty.
    #[inline]
    pub fn get_or_init<F>(&self, f: F) -> &T
    where
        F: FnOnce() -> T,
    {
        if let Some(value) = self.cell.get() {
            return value;
        }
        self.get_or_init_slow(f)
    }

    #[cold]
    fn get_or_init_slow<F>(&self, f: F) -> &T
    where
        F: FnOnce() -> T,
    {
        let _guard = self.init_lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(value) = self.cell.get() {
            return value;
        }
        let value = f();
        let _ = self.cell.set(value);
        self.cell.get().expect("OnceLock initialized under init_lock")
    }

    /// Takes the value out of this cell, moving it back to an uninitialized state.
    pub fn take(&mut self) -> Option<T> {
        self.cell.take()
    }
}

impl<T> Default for OnceLock<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Clone> Clone for OnceLock<T> {
    fn clone(&self) -> Self {
        let copy = Self::new();
        if let Some(value) = self.get() {
            let _ = copy.cell.set(value.clone());
        }
        copy
    }
}

impl<T: fmt::Debug> fmt::Debug for OnceLock<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.cell, f)
    }
}

#[cfg(test)]
mod tests {

    /// Writers that hold the lock past the hand-off interval get it handed
    /// to them while they leave the waiting count: none is left waiting on a
    /// hand-off nobody claims.
    #[test]
    fn handed_off_write_locks_are_always_claimed() {
        let lock = Arc::new(RwLock::new(0u64));
        let (done, finished) = crate::chan::bounded(8);
        for _ in 0..8 {
            let lock = Arc::clone(&lock);
            let done = done.clone();
            std::thread::spawn(move || {
                for round in 0..300u32 {
                    let mut value = lock.write().unwrap();
                    *value += 1;
                    if round % 4 == 0 {
                        let held = Instant::now();
                        while held.elapsed() < Duration::from_micros(300) {
                            std::hint::spin_loop();
                        }
                    }
                    drop(value);
                    let _ = lock.read().unwrap();
                }
                let _ = done.send(());
            });
        }
        for _ in 0..8 {
            finished.recv_timeout(Duration::from_secs(30)).expect("a writer waits on a hand-off forever");
        }
        assert_eq!(*lock.read().unwrap(), 2_400);
    }

    /// Go `Cond.Signal` wakes one more waiter per call: two signals given
    /// before either waiter ran wake both.
    #[test]
    fn two_signals_wake_two_waiters() {
        let state = Arc::new((Mutex::new(0u32), Condvar::new()));
        let waiters: Vec<_> = (0..2)
            .map(|_| {
                let state = Arc::clone(&state);
                std::thread::spawn(move || {
                    let (tokens, cond) = &*state;
                    let mut tokens = cond.wait_while(tokens.lock().unwrap(), |tokens| *tokens == 0).unwrap();
                    *tokens -= 1;
                })
            })
            .collect();
        // Both waiting.
        while state.0.lock().unwrap().eq(&0) && Arc::strong_count(&state) == 3 {
            std::thread::sleep(Duration::from_millis(20));
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
        {
            let mut tokens = state.0.lock().unwrap();
            *tokens = 2;
            state.1.notify_one();
            state.1.notify_one();
        }
        let (done, finished) = crate::chan::bounded(2);
        for waiter in waiters {
            let done = done.clone();
            std::thread::spawn(move || {
                waiter.join().unwrap();
                let _ = done.send(());
            });
        }
        for _ in 0..2 {
            finished.recv_timeout(Duration::from_secs(10)).expect("a signalled waiter never woke");
        }
    }

    /// A woken waiter that loses the lock to an arriving one waits again and
    /// is woken by the next unlock: many contenders never hang.
    #[test]
    fn a_contended_mutex_never_loses_a_wakeup() {
        let mutex = Arc::new(Mutex::new(0u64));
        let (done, finished) = crate::chan::bounded(16);
        for _ in 0..16 {
            let mutex = Arc::clone(&mutex);
            let done = done.clone();
            std::thread::spawn(move || {
                for round in 0..2_000u32 {
                    let mut value = mutex.lock().unwrap();
                    *value += 1;
                    // Now and then the holder outlasts the waiters' spin, so
                    // they park and race arriving lockers when woken.
                    if round % 8 == 0 {
                        let held = Instant::now();
                        while held.elapsed() < Duration::from_micros(30) {
                            std::hint::spin_loop();
                        }
                    }
                }
                let _ = done.send(());
            });
        }
        for _ in 0..16 {
            finished.recv_timeout(Duration::from_secs(30)).expect("a waiter was never woken");
        }
        assert_eq!(*mutex.lock().unwrap(), 32_000);
    }

    /// Readers never see a writer's half-done update and no update is lost,
    /// with threads and goroutines on several workers contending.
    #[test]
    fn an_rwlock_keeps_writers_exclusive_and_readers_consistent() {
        let lock = Arc::new(RwLock::new((0u64, 0u64)));
        let mut joins = Vec::new();
        for writer in 0..4 {
            let lock = Arc::clone(&lock);
            joins.push(std::thread::spawn(move || {
                for _ in 0..5_000 {
                    let mut guard = lock.write().unwrap();
                    guard.0 += 1;
                    if writer % 2 == 0 {
                        std::hint::spin_loop();
                    }
                    guard.1 += 1;
                }
            }));
        }
        for _ in 0..4 {
            let lock = Arc::clone(&lock);
            joins.push(std::thread::spawn(move || {
                for _ in 0..20_000 {
                    let guard = lock.read().unwrap();
                    assert_eq!(guard.0, guard.1, "a reader saw a half-done write");
                }
            }));
        }
        let goroutines: Vec<_> = (0..4)
            .map(|_| {
                let lock = Arc::clone(&lock);
                proc::spawn(STACK, move || {
                    for _ in 0..5_000 {
                        let mut guard = lock.write().unwrap();
                        guard.0 += 1;
                        guard.1 += 1;
                    }
                })
                .unwrap()
            })
            .collect();
        for join in joins {
            join.join().unwrap();
        }
        for goroutine in goroutines {
            goroutine.join().unwrap();
        }
        assert_eq!(*lock.read().unwrap(), (40_000, 40_000));
    }

    /// Go `Mutex.lockSlow` spins before it parks: threads contending a lock
    /// held for a few instructions mostly take it while spinning. Parking on
    /// every miss (each later woken) convoyed a per-statement lock.
    #[test]
    fn a_briefly_held_lock_is_taken_by_spinning_not_parking() {
        let mutex = std::sync::Arc::new(Mutex::new(0u64));
        let (spins, parks) = (crate::golock::SPINS.load(std::sync::atomic::Ordering::Relaxed), crate::golock::PARKS.load(std::sync::atomic::Ordering::Relaxed));
        let contended = || crate::golock::SPINS.load(std::sync::atomic::Ordering::Relaxed) - spins;
        // The threads start together, and rounds repeat until they have
        // contended: on a loaded machine one thread's whole loop can run
        // before the next is scheduled, which contends nothing.
        let mut rounds = 0;
        while rounds < 50 && (rounds == 0 || contended() < 100) {
            let start = std::sync::Arc::new(std::sync::Barrier::new(4));
            let threads: Vec<_> = (0..4)
                .map(|_| {
                    let (mutex, start) = (std::sync::Arc::clone(&mutex), std::sync::Arc::clone(&start));
                    std::thread::spawn(move || {
                        start.wait();
                        for _ in 0..20_000 {
                            *mutex.lock().unwrap() += 1;
                        }
                    })
                })
                .collect();
            for thread in threads {
                thread.join().unwrap();
            }
            rounds += 1;
        }
        assert_eq!(*mutex.lock().unwrap(), 80_000 * rounds);
        let contended = contended();
        let parked = crate::golock::PARKS.load(std::sync::atomic::Ordering::Relaxed) - parks;
        assert!(contended > 0, "the lock was never contended");
        assert!(parked * 2 < contended, "{parked} of {contended} contended acquisitions parked");
    }
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::proc;

    const STACK: usize = 256 * 1024;

    /// Go's motivating case: a goroutine holds the lock across a wait, and
    /// another goroutine on the same worker wants it. The waiter suspends,
    /// the holder resumes and releases it.
    #[test]
    fn a_lock_held_across_a_wait_does_not_block_its_worker() {
        let order = proc::spawn(STACK, || {
            let lock = Arc::new(Mutex::new(Vec::new()));
            let (release, released) = tokio::sync::oneshot::channel::<()>();
            let holder = {
                let lock = Arc::clone(&lock);
                proc::spawn_local(STACK, move || {
                    let mut held = lock.lock().unwrap();
                    held.push("holder");
                    proc::block_on(released).unwrap();
                    held.push("released");
                })
                .unwrap()
            };
            proc::yield_now();
            let waiter = {
                let lock = Arc::clone(&lock);
                proc::spawn_local(STACK, move || lock.lock().unwrap().push("waiter")).unwrap()
            };
            proc::yield_now();
            release.send(()).unwrap();
            holder.join().unwrap();
            waiter.join().unwrap();
            let order = lock.lock().unwrap().clone();
            order
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(order, ["holder", "released", "waiter"]);
    }

    /// Mutual exclusion under threads and goroutines together.
    #[test]
    fn threads_and_goroutines_exclude_each_other() {
        const ROUNDS: usize = 20_000;
        let lock = Arc::new(Mutex::new((0_usize, false)));
        let bump = |lock: Arc<Mutex<(usize, bool)>>| {
            move || {
                for _ in 0..ROUNDS {
                    let mut held = lock.lock().unwrap();
                    assert!(!held.1, "two holders");
                    held.1 = true;
                    held.0 += 1;
                    if held.0 % 97 == 0 {
                        proc::yield_now();
                    }
                    held.1 = false;
                }
            }
        };
        let threads: Vec<_> = (0..4).map(|_| std::thread::spawn(bump(Arc::clone(&lock)))).collect();
        let goroutines: Vec<_> = (0..8).map(|_| proc::spawn(STACK, bump(Arc::clone(&lock))).unwrap()).collect();
        threads.into_iter().for_each(|thread| thread.join().unwrap());
        goroutines.into_iter().for_each(|goroutine| goroutine.join().unwrap());
        assert_eq!(lock.lock().unwrap().0, 12 * ROUNDS);
    }

    /// Goroutines on one worker meet at a barrier: the first suspends, the
    /// others arrive, one leads.
    #[test]
    fn goroutines_on_one_worker_meet_at_a_barrier() {
        let leaders = proc::spawn(STACK, || {
            let barrier = Arc::new(Barrier::new(3));
            let others: Vec<_> = (0..2)
                .map(|_| {
                    let barrier = Arc::clone(&barrier);
                    proc::spawn_local(STACK, move || barrier.wait().is_leader()).unwrap()
                })
                .collect();
            let mine = barrier.wait().is_leader();
            others.into_iter().map(|other| usize::from(other.join().unwrap())).sum::<usize>() + usize::from(mine)
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(leaders, 1);
    }

    #[test]
    fn rwlock_readers_share_and_a_writer_excludes() {
        let lock = Arc::new(RwLock::new(0));
        let first = lock.read().unwrap();
        let second = lock.try_read().unwrap();
        assert!(lock.try_write().is_err());
        drop((first, second));
        let writer = {
            let lock = Arc::clone(&lock);
            proc::spawn(STACK, move || {
                let read = lock.read().unwrap();
                let blocked = lock.try_write().is_err();
                drop(read);
                *lock.write().unwrap() += 1;
                blocked
            })
            .unwrap()
        };
        assert!(writer.join().unwrap());
        assert_eq!(*lock.read().unwrap(), 1);
    }

    #[test]
    fn condvar_wakes_waiters_and_times_out() {
        let pair = Arc::new((Mutex::new(false), Condvar::new()));
        let waiter = {
            let pair = Arc::clone(&pair);
            proc::spawn(STACK, move || {
                let (lock, ready) = &*pair;
                let guard = ready.wait_while(lock.lock().unwrap(), |ready| !*ready).unwrap();
                *guard
            })
            .unwrap()
        };
        std::thread::sleep(Duration::from_millis(20));
        *pair.0.lock().unwrap() = true;
        pair.1.notify_all();
        assert!(waiter.join().unwrap());

        let (lock, cvar) = &*pair;
        let started = Instant::now();
        let (_guard, timeout) = cvar.wait_timeout(lock.lock().unwrap(), Duration::from_millis(20)).unwrap();
        assert!(timeout.timed_out());
        assert!(started.elapsed() >= Duration::from_millis(20));
        let on_goroutine = proc::spawn(STACK, || {
            let pair = (Mutex::new(()), Condvar::new());
            let timed_out = pair.1.wait_timeout(pair.0.lock().unwrap(), Duration::from_millis(20)).unwrap().1.timed_out();
            timed_out
        })
        .unwrap();
        assert!(on_goroutine.join().unwrap());
    }

    #[test]
    fn statics_and_std_shaped_callers_compile() {
        static COUNT: Mutex<u32> = Mutex::new(0);
        static TABLE: RwLock<u32> = RwLock::new(0);
        *COUNT.lock().unwrap_or_else(std::sync::PoisonError::into_inner) += 1;
        *TABLE.write().unwrap() += 1;
        assert_eq!(*COUNT.lock().unwrap(), 1);
        assert!(matches!(COUNT.try_lock(), Ok(_)));
        assert_eq!(*TABLE.read().unwrap(), 1);
    }

    /// A goroutine initializing a [`OnceLock`] may suspend on another
    /// goroutine-aware lock; a second goroutine on the same worker calling
    /// `get_or_init` suspends rather than blocking the worker thread.
    #[test]
    fn once_lock_suspends_same_worker_waiter_during_init() {
        let cell = Arc::new(OnceLock::<u64>::new());
        let gate = Arc::new(Mutex::new(()));
        let held = gate.lock().unwrap();
        let (done_tx, done_rx) = crate::chan::bounded(1);

        let c1 = Arc::clone(&cell);
        let c2 = Arc::clone(&cell);
        let g = Arc::clone(&gate);
        let _driver = proc::spawn(STACK, move || {
            let first = proc::spawn_local(STACK, move || {
                *c1.get_or_init(|| {
                    let _g = g.lock().unwrap();
                    42
                })
            })
            .unwrap();
            let second = proc::spawn_local(STACK, move || *c2.get_or_init(|| 99)).unwrap();
            let a = first.join().unwrap();
            let b = second.join().unwrap();
            assert_eq!(a, 42);
            assert_eq!(b, 42);
            let _ = done_tx.send(());
        })
        .unwrap();

        std::thread::sleep(Duration::from_millis(50));
        drop(held);
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("OnceLock deadlocked same-worker goroutines");
        assert_eq!(cell.get(), Some(&42));
    }
}


pub use crate::golock::{ShardedRwLock, ShardedRwLockReadGuard, ShardedRwLockWriteGuard, SHARDED_RWLOCK_SHARDS};
