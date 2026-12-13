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

//! `std::thread::scope` whose waits park a goroutine.
//!
//! Go has no scoped threads: the port's scoped workers stand for goroutines
//! joined through a `sync.WaitGroup`. std's scope joins by parking the
//! calling OS thread, which on a goroutine stalls every goroutine on its
//! worker. This scope tracks each thread it starts through a channel whose
//! sender the thread drops as it ends (also when it panics), so
//! [`ScopedJoinHandle::join`] and the end of [`scope`] wait through
//! [`crate::chan`]; std's own join then finds the threads done.

use std::io;
use std::thread::Builder;

use crate::chan::{self, Receiver, Sender};

/// `std::thread::scope`: runs `f` with a scope for spawning threads that
/// borrow from the caller, and returns once every one of them ended.
///
/// # Panics
///
/// As std's: if a thread spawned in the scope panicked and was not joined.
pub fn scope<'env, F, T>(f: F) -> T
where
    F: for<'scope> FnOnce(&Scope<'scope, 'env>) -> T,
{
    std::thread::scope(|inner| {
        let (alive, ended) = chan::unbounded::<()>();
        let scope = Scope { inner, alive };
        let result = f(&scope);
        drop(scope);
        // Every spawned thread holds a clone of `alive`: the channel closes
        // when the last one ends.
        while ended.recv().is_ok() {}
        result
    })
}

/// `std::thread::Scope`, counting the threads it starts.
pub struct Scope<'scope, 'env: 'scope> {
    inner: &'scope std::thread::Scope<'scope, 'env>,
    alive: Sender<()>,
}

impl<'scope, 'env> Scope<'scope, 'env> {
    /// `std::thread::Scope::spawn`.
    pub fn spawn<F, T>(&self, f: F) -> ScopedJoinHandle<'scope, T>
    where
        F: FnOnce() -> T + Send + 'scope,
        T: Send + 'scope,
    {
        self.spawn_with(Builder::new(), f).expect("failed to spawn thread")
    }

    /// `std::thread::Builder::spawn_scoped` on this scope.
    ///
    /// # Errors
    ///
    /// The OS refused the thread.
    pub fn spawn_with<F, T>(&self, builder: Builder, f: F) -> io::Result<ScopedJoinHandle<'scope, T>>
    where
        F: FnOnce() -> T + Send + 'scope,
        T: Send + 'scope,
    {
        let (finished, done) = chan::unbounded::<()>();
        let alive = self.alive.clone();
        let inner = builder.spawn_scoped(self.inner, move || {
            // Dropped when `f` returns or unwinds: the joins' signal.
            let _signals = (finished, alive);
            f()
        })?;
        Ok(ScopedJoinHandle { inner, done })
    }
}

/// `std::thread::ScopedJoinHandle`, joined by parking a goroutine.
pub struct ScopedJoinHandle<'scope, T> {
    inner: std::thread::ScopedJoinHandle<'scope, T>,
    done: Receiver<()>,
}

impl<T> ScopedJoinHandle<'_, T> {
    /// `std::thread::ScopedJoinHandle::join`.
    ///
    /// # Errors
    ///
    /// The thread panicked; the payload comes back.
    pub fn join(self) -> std::thread::Result<T> {
        // Closes when the thread's closure returns or unwinds.
        while self.done.recv().is_ok() {}
        self.inner.join()
    }

    /// `std::thread::ScopedJoinHandle::is_finished`.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.inner.is_finished()
    }

    /// `std::thread::ScopedJoinHandle::thread`.
    #[must_use]
    pub fn thread(&self) -> &std::thread::Thread {
        self.inner.thread()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::proc;

    const STACK: usize = 256 * 1024;

    /// A goroutine joining scoped threads leaves its worker to the others: a
    /// goroutine on the same worker runs (and here releases the threads)
    /// while the scope waits.
    #[test]
    fn a_goroutine_waiting_on_a_scope_leaves_its_worker_to_the_others() {
        let total = proc::spawn(STACK, || {
            let (release_tx, release_rx) = chan::bounded::<()>(0);
            let releaser = proc::spawn_local(STACK, move || {
                proc::sleep(Duration::from_millis(10));
                drop(release_tx);
            })
            .unwrap();
            let count = AtomicU32::new(0);
            scope(|s| {
                for _ in 0..4 {
                    let (count, release_rx) = (&count, release_rx.clone());
                    s.spawn(move || {
                        let _ = release_rx.recv();
                        count.fetch_add(1, Ordering::Relaxed);
                    });
                }
                let handle = s.spawn(|| 7);
                assert_eq!(handle.join().unwrap(), 7);
            });
            releaser.join().unwrap();
            count.load(Ordering::Relaxed)
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(total, 4);
    }

    #[test]
    fn a_panicking_scoped_thread_is_reported_by_its_join() {
        let joined = Arc::new(AtomicU32::new(0));
        scope(|s| {
            let handle = s.spawn_with(Builder::new().name("scoped".to_owned()), || -> u8 { panic!("boom") }).unwrap();
            assert!(handle.join().is_err());
            joined.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(joined.load(Ordering::Relaxed), 1);
    }
}
