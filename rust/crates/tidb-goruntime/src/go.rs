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

//! Go's `go f()` for the background loops the port first started as OS
//! threads (owner campaigns, watchers, reloaders, workers), with
//! `std::thread::Builder`'s shape so a call site changes only its path.
//!
//! A goroutine waits through the runtime's primitives ([`crate::sync`],
//! [`crate::chan`], [`crate::proc::sleep`]), which suspend it instead of its
//! worker thread (`scripts/go-blocking-audit.py` keeps production code on
//! them); Go's background goroutines share the Ps the same way.

use std::io;

use crate::proc::{self, JoinHandle};

/// A background goroutine's stack: reserved address space, committed as
/// touched: the 32 MiB every thread gets here (`tidb-worker-stack`), since
/// a loop may run internal SQL.
pub const DEFAULT_STACK: usize = 32 << 20;

/// `std::thread::Builder` for a goroutine.
#[derive(Clone, Debug)]
pub struct Builder {
    stack_size: usize,
}

impl Default for Builder {
    fn default() -> Self {
        Self { stack_size: DEFAULT_STACK }
    }
}

impl Builder {
    /// A goroutine with [`DEFAULT_STACK`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Go's goroutines have no names; the name stays at the call site as
    /// what the loop is.
    pub fn name(self, _name: String) -> Self {
        self
    }

    /// The goroutine's stack size.
    pub fn stack_size(mut self, bytes: usize) -> Self {
        self.stack_size = bytes;
        self
    }

    /// Starts `f` on a goroutine.
    #[track_caller]
    pub fn spawn<F, T>(self, f: F) -> io::Result<JoinHandle<T>>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        proc::go(self.stack_size, f)
    }
}

/// `std::thread::spawn` for a goroutine.
///
/// # Panics
///
/// When the goroutine cannot be started, as `std::thread::spawn` panics.
#[track_caller]
pub fn spawn<F, T>(f: F) -> JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    Builder::new().spawn(f).expect("failed to start a goroutine")
}

/// `std::thread::spawn` for work that keeps an OS thread, with a
/// goroutine-aware handle ([`proc::spawn_thread`]).
///
/// # Panics
///
/// When the thread cannot be started, as `std::thread::spawn` panics.
pub fn spawn_os_thread<F, T>(f: F) -> JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    proc::spawn_thread(std::thread::Builder::new(), f).expect("failed to spawn thread")
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::{chan, proc};

    /// A goroutine joins an OS thread that finishes only after a goroutine
    /// pinned to the joiner's worker runs (a DXF manager joining a task
    /// thread that waits on a session goroutine). The join must suspend the
    /// goroutine, not block its worker.
    #[test]
    fn a_goroutine_joining_a_thread_leaves_its_worker_to_others() {
        let (done_tx, done_rx) = chan::bounded(1);
        proc::spawn(1 << 20, move || {
            let (tx, rx) = chan::bounded::<u32>(0);
            let thread = proc::spawn_thread(std::thread::Builder::new(), move || rx.recv().unwrap()).unwrap();
            proc::spawn_local(1 << 20, move || tx.send(7).unwrap()).unwrap();
            let _ = done_tx.send(thread.join().unwrap());
        })
        .unwrap();
        assert_eq!(done_rx.recv_timeout(Duration::from_secs(10)), Ok(7), "the joiner blocked the worker the sender needed");
    }
}
