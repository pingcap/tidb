// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! What a background reload loop waits on: Go's
//! `select { case <-exit: case <-watchCh: case <-ticker.C: }` of `SyncLoop`,
//! `LoadPrivilegeLoop` and `LoadSysVarCacheLoop`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use tidb_goruntime::proc::JoinHandle;
use tidb_goruntime::sync::{Condvar, Mutex};

#[derive(Debug, Default)]
struct State<E> {
    stopping: bool,
    /// The watch events since the last pass, merged. One slot rather than a
    /// queue: events that arrive during one pass are satisfied by the next.
    pending: Option<E>,
}

/// Which arm of the loop's `select` fired.
#[derive(Debug, Eq, PartialEq)]
pub enum ReloadWake<E> {
    /// The loop must end.
    Stop,
    /// A watch event, or several merged.
    Event(E),
    /// The interval passed without an event.
    Tick,
}

/// The loop's side: waits, and is stopped by its owner.
#[derive(Debug)]
pub struct ReloadSignal<E = ()>(Arc<(Mutex<State<E>>, Condvar)>);

/// The watch's side: wakes the loop before its tick. Inert once the loop is
/// gone.
#[derive(Debug)]
pub struct ReloadWaker<E = ()>(Arc<(Mutex<State<E>>, Condvar)>);

impl<E> Clone for ReloadSignal<E> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<E> Clone for ReloadWaker<E> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

fn update<E>(shared: &(Mutex<State<E>>, Condvar), change: impl FnOnce(&mut State<E>)) {
    change(&mut shared.0.lock().unwrap_or_else(PoisonError::into_inner));
    shared.1.notify_all();
}

impl<E: Default> Default for ReloadSignal<E> {
    fn default() -> Self {
        Self(Arc::new((Mutex::new(State::default()), Condvar::new())))
    }
}

impl<E> ReloadSignal<E> {
    /// A handle for the watch.
    #[must_use]
    pub fn waker(&self) -> ReloadWaker<E> {
        ReloadWaker(Arc::clone(&self.0))
    }

    /// Ends the loop at its next [`Self::wait`], without waiting out the
    /// interval.
    pub fn stop(&self) {
        update(&self.0, |state| state.stopping = true);
    }

    /// Waits for a stop, an event or the end of `interval`. The event is taken
    /// before the pass it causes, so one that lands during the pass causes
    /// another: it may describe a change the pass read too early to see.
    #[must_use]
    pub fn wait(&self, interval: Duration) -> ReloadWake<E> {
        let (lock, condvar) = &*self.0;
        let state = lock.lock().unwrap_or_else(PoisonError::into_inner);
        let (mut state, _) = condvar
            .wait_timeout_while(state, interval, |state| !state.stopping && state.pending.is_none())
            .unwrap_or_else(PoisonError::into_inner);
        if state.stopping {
            return ReloadWake::Stop;
        }
        state.pending.take().map_or(ReloadWake::Tick, ReloadWake::Event)
    }
}

impl<E: Default> ReloadWaker<E> {
    /// Asks for one pass for what `merge` adds to the events not yet reloaded.
    pub fn nudge_with(&self, merge: impl FnOnce(&mut E)) {
        update(&self.0, |state| merge(state.pending.get_or_insert_with(E::default)));
    }
}

impl ReloadWaker {
    /// Asks for one reload pass as soon as the loop can run it.
    pub fn nudge(&self) {
        self.nudge_with(|()| ());
    }
}

/// What a reload loop has done so far, for tests and for operators.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReloadStats {
    /// Passes that ran to a decision, successful or not.
    pub passes: u64,
    /// Passes that published something new.
    pub reloads: u64,
    /// Passes whose read failed; what was published stays in force.
    pub failures: u64,
}

/// The counters behind [`ReloadStats`].
#[derive(Debug, Default)]
pub struct ReloadCounters {
    passes: AtomicU64,
    reloads: AtomicU64,
    failures: AtomicU64,
}

impl ReloadCounters {
    /// Counts one pass: whether it published, or its failure.
    pub fn record<T>(&self, published: &Result<bool, T>) {
        self.passes.fetch_add(1, Ordering::AcqRel);
        match published {
            Ok(true) => self.reloads.fetch_add(1, Ordering::AcqRel),
            Ok(false) => 0,
            Err(_) => self.failures.fetch_add(1, Ordering::AcqRel),
        };
    }

    /// The counts so far.
    #[must_use]
    pub fn snapshot(&self) -> ReloadStats {
        ReloadStats {
            passes: self.passes.load(Ordering::Acquire),
            reloads: self.reloads.load(Ordering::Acquire),
            failures: self.failures.load(Ordering::Acquire),
        }
    }
}

/// Why the named reload loop could not be started or stopped.
#[derive(Debug)]
pub enum ReloadError {
    /// A zero interval would spin the loop without pause.
    ZeroInterval(&'static str),
    /// Its goroutine could not be created.
    Spawn(&'static str, std::io::Error),
    /// Its goroutine panicked.
    WorkerPanicked(&'static str),
    /// The first load, before the loop starts, failed.
    Load(&'static str, String),
}

impl std::fmt::Display for ReloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ZeroInterval(name) => write!(f, "{name}: the interval must be nonzero"),
            Self::Spawn(name, error) => write!(f, "failed to spawn {name}: {error}"),
            Self::WorkerPanicked(name) => write!(f, "{name} panicked"),
            Self::Load(name, error) => write!(f, "{name}: the first load failed: {error}"),
        }
    }
}

impl std::error::Error for ReloadError {}

/// A running reload loop. Dropping it stops and joins its goroutine, so a
/// node cannot outlive its own loops or leak them.
#[derive(Debug)]
pub struct ReloadLoop<E = (), C = ReloadCounters> {
    name: &'static str,
    signal: ReloadSignal<E>,
    counters: Arc<C>,
    worker: Option<JoinHandle<()>>,
}

impl<E: Default, C: Default> ReloadLoop<E, C> {
    /// A guard with no goroutine, for a loop Go does not start.
    #[must_use]
    pub fn disabled(name: &'static str) -> Self {
        Self { name, signal: ReloadSignal::default(), counters: Arc::default(), worker: None }
    }

    /// Starts the loop `start` spawns, which waits on the signal and records
    /// its passes.
    ///
    /// # Errors
    /// A zero `interval`, or `start`'s failure.
    pub fn spawn(
        name: &'static str,
        interval: Duration,
        start: impl FnOnce(ReloadSignal<E>, Arc<C>) -> std::io::Result<JoinHandle<()>>,
    ) -> Result<Self, ReloadError> {
        if interval.is_zero() {
            return Err(ReloadError::ZeroInterval(name));
        }
        let mut this = Self::disabled(name);
        let worker = start(this.signal.clone(), Arc::clone(&this.counters))
            .map_err(|error| ReloadError::Spawn(name, error))?;
        this.worker = Some(worker);
        Ok(this)
    }
}

impl<E, C> ReloadLoop<E, C> {
    /// A handle the etcd watch uses to wake the loop.
    #[must_use]
    pub fn waker(&self) -> ReloadWaker<E> {
        self.signal.waker()
    }

    /// What the loop counts.
    #[must_use]
    pub fn counters(&self) -> &Arc<C> {
        &self.counters
    }

    /// Stops the loop and waits for it. Idempotent: dropping calls it, so an
    /// explicit call is only needed to observe the failure.
    ///
    /// # Errors
    /// A panicked goroutine.
    pub fn shutdown(&mut self) -> Result<(), ReloadError> {
        self.signal.stop();
        match self.worker.take() {
            Some(worker) => worker.join().map_err(|_| ReloadError::WorkerPanicked(self.name)),
            None => Ok(()),
        }
    }
}

impl<E, C> Drop for ReloadLoop<E, C> {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

impl<E> ReloadLoop<E> {
    /// What the loop has done so far.
    #[must_use]
    pub fn stats(&self) -> ReloadStats {
        self.counters.snapshot()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_merge_into_one_wake_and_a_stop_wins() {
        let signal = ReloadSignal::<Vec<u8>>::default();
        assert_eq!(signal.wait(Duration::from_millis(1)), ReloadWake::Tick);
        let waker = signal.waker();
        waker.nudge_with(|events| events.push(1));
        waker.nudge_with(|events| events.push(2));
        assert_eq!(signal.wait(Duration::from_secs(60)), ReloadWake::Event(vec![1, 2]));
        assert_eq!(signal.wait(Duration::from_millis(1)), ReloadWake::Tick);
        waker.nudge_with(|events| events.push(3));
        signal.stop();
        assert_eq!(signal.wait(Duration::from_secs(60)), ReloadWake::Stop);
    }
}
