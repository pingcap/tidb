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

//! Go `sync.WaitGroup`.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::task::{Poll, Waker};

/// Go `sync.WaitGroup`: `wait` returns once every `add` has its `done`.
///
/// As Go's, the counter is one atomic word and only waiting takes more: an
/// `add` or a `done` that does not reach zero is a single atomic add (it was
/// a lock and, at zero, a condvar broadcast under it), `wait` on a group
/// already at zero is a load, and a `done` reaching zero locks the waiter
/// list only when someone waits. Waiters park as Go's do on the group's
/// semaphore: a goroutine suspends, a thread parks.
#[derive(Debug, Default)]
pub struct WaitGroup {
    count: AtomicUsize,
    /// Bumped each time `done` reaches zero with waiters registered: a
    /// waiter whose generation passed returns even if a later `add` raised
    /// the count again before it ran.
    generation: AtomicU64,
    /// Whether `waiters` may be non-empty (read without its lock).
    waiting: AtomicUsize,
    waiters: parking_lot::Mutex<Vec<Waker>>,
}

impl WaitGroup {
    /// An empty group.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `Add(n)`.
    pub fn add(&self, n: usize) {
        self.count.fetch_add(n, Ordering::SeqCst);
    }

    /// Go `Done`.
    ///
    /// # Panics
    ///
    /// As Go's "negative WaitGroup counter", on a `done` without its `add`.
    pub fn done(&self) {
        match self.count.fetch_sub(1, Ordering::SeqCst) {
            0 => {
                self.count.fetch_add(1, Ordering::SeqCst);
                panic!("sync: negative WaitGroup counter");
            }
            1 if self.waiting.load(Ordering::SeqCst) != 0 => self.release(),
            _ => {}
        }
    }

    /// The count reached zero with waiters registered: wakes them all.
    #[cold]
    fn release(&self) {
        let woken = {
            let mut waiters = self.waiters.lock();
            if waiters.is_empty() {
                return;
            }
            self.generation.fetch_add(1, Ordering::SeqCst);
            self.waiting.store(0, Ordering::SeqCst);
            std::mem::take(&mut *waiters)
        };
        woken.into_iter().for_each(Waker::wake);
    }

    /// Whether [`Self::wait`] would return at once.
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.count.load(Ordering::SeqCst) == 0
    }

    /// Go `Wait`.
    #[track_caller]
    pub fn wait(&self) {
        if self.count.load(Ordering::SeqCst) == 0 {
            return;
        }
        let mut registered = None;
        crate::proc::block_on(std::future::poll_fn(|cx| {
            if self.count.load(Ordering::SeqCst) == 0 {
                return Poll::Ready(());
            }
            if let Some(generation) = registered {
                // Registered: only a release (which wakes this waiter) ends
                // the wait; any other poll is spurious.
                return if self.generation.load(Ordering::SeqCst) == generation { Poll::Pending } else { Poll::Ready(()) };
            }
            let mut waiters = self.waiters.lock();
            // Announced before the count is read again: a `done` reaching
            // zero after that read sees `waiting` and takes the lock, which
            // it gets only after this registration.
            self.waiting.store(1, Ordering::SeqCst);
            if self.count.load(Ordering::SeqCst) == 0 {
                return Poll::Ready(());
            }
            waiters.push(cx.waker().clone());
            registered = Some(self.generation.load(Ordering::SeqCst));
            Poll::Pending
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::WaitGroup;
    use std::sync::Arc;

    #[test]
    fn wait_returns_after_every_done() {
        let group = Arc::new(WaitGroup::new());
        group.add(3);
        let workers: Vec<_> = (0..3)
            .map(|_| {
                let group = Arc::clone(&group);
                std::thread::spawn(move || group.done())
            })
            .collect();
        group.wait();
        for worker in workers {
            worker.join().unwrap();
        }
        group.wait();
    }

    #[test]
    #[should_panic(expected = "negative WaitGroup counter")]
    fn done_without_add_panics() {
        WaitGroup::new().done();
    }
}
