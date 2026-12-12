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
use std::sync::{LockResult, TryLockError, TryLockResult};
use std::time::{Duration, Instant};

use crate::proc::{block_on, block_on_until};

/// Go `sync.Mutex`, with `std::sync::Mutex`'s API.
#[derive(Default)]
pub struct Mutex<T: ?Sized> {
    inner: async_lock::Mutex<T>,
}

/// A held [`Mutex`].
pub type MutexGuard<'a, T> = async_lock::MutexGuard<'a, T>;

impl<T> Mutex<T> {
    /// A new unlocked mutex.
    pub const fn new(value: T) -> Self {
        Self { inner: async_lock::Mutex::new(value) }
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

fn lock_mutex<T: ?Sized>(mutex: &async_lock::Mutex<T>) -> MutexGuard<'_, T> {
    match mutex.try_lock() {
        Some(guard) => guard,
        None => block_on(mutex.lock()),
    }
}

impl<T: ?Sized> Mutex<T> {
    /// Go `Mutex.Lock`: waits until the mutex is free.
    ///
    /// # Errors
    ///
    /// Never (no poisoning).
    pub fn lock(&self) -> LockResult<MutexGuard<'_, T>> {
        Ok(lock_mutex(&self.inner))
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
#[derive(Default)]
pub struct RwLock<T: ?Sized> {
    inner: async_lock::RwLock<T>,
}

/// A [`RwLock`] held for reading.
pub type RwLockReadGuard<'a, T> = async_lock::RwLockReadGuard<'a, T>;
/// A [`RwLock`] held for writing.
pub type RwLockWriteGuard<'a, T> = async_lock::RwLockWriteGuard<'a, T>;

impl<T> RwLock<T> {
    /// A new unlocked lock.
    pub const fn new(value: T) -> Self {
        Self { inner: async_lock::RwLock::new(value) }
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

impl<T: ?Sized> RwLock<T> {
    /// Go `RWMutex.RLock`.
    ///
    /// # Errors
    ///
    /// Never (no poisoning).
    pub fn read(&self) -> LockResult<RwLockReadGuard<'_, T>> {
        Ok(match self.inner.try_read() {
            Some(guard) => guard,
            None => block_on(self.inner.read()),
        })
    }

    /// Go `RWMutex.Lock`.
    ///
    /// # Errors
    ///
    /// Never (no poisoning).
    pub fn write(&self) -> LockResult<RwLockWriteGuard<'_, T>> {
        Ok(match self.inner.try_write() {
            Some(guard) => guard,
            None => block_on(self.inner.write()),
        })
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
    pub fn wait<'a, T: ?Sized>(&self, guard: MutexGuard<'a, T>) -> LockResult<MutexGuard<'a, T>> {
        // Listening before the release: a notification after it is not lost.
        let listener = self.event.listen();
        let mutex = async_lock::MutexGuard::source(&guard);
        drop(guard);
        block_on(listener);
        Ok(lock_mutex(mutex))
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
    pub fn wait_timeout<'a, T: ?Sized>(
        &self,
        guard: MutexGuard<'a, T>,
        timeout: Duration,
    ) -> LockResult<(MutexGuard<'a, T>, WaitTimeoutResult)> {
        let deadline = Instant::now().checked_add(timeout);
        let listener = self.event.listen();
        let mutex = async_lock::MutexGuard::source(&guard);
        drop(guard);
        let notified = match deadline {
            Some(deadline) => block_on_until(listener, deadline).is_some(),
            None => {
                block_on(listener);
                true
            }
        };
        Ok((lock_mutex(mutex), WaitTimeoutResult(!notified)))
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
        self.event.notify(1);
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

#[cfg(test)]
mod tests {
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
}
