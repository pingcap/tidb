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

use std::sync::{Condvar, Mutex, PoisonError};

/// Go `sync.WaitGroup`: `wait` returns once every `add` has its `done`.
#[derive(Debug, Default)]
pub struct WaitGroup {
    count: Mutex<usize>,
    zero: Condvar,
}

impl WaitGroup {
    /// An empty group.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `Add(n)`.
    pub fn add(&self, n: usize) {
        *self.count.lock().unwrap_or_else(PoisonError::into_inner) += n;
    }

    /// Go `Done`.
    ///
    /// # Panics
    ///
    /// As Go's "negative WaitGroup counter", on a `done` without its `add`.
    pub fn done(&self) {
        let mut count = self.count.lock().unwrap_or_else(PoisonError::into_inner);
        *count = count
            .checked_sub(1)
            .expect("sync: negative WaitGroup counter");
        if *count == 0 {
            self.zero.notify_all();
        }
    }

    /// Go `Wait`.
    pub fn wait(&self) {
        let mut count = self.count.lock().unwrap_or_else(PoisonError::into_inner);
        while *count > 0 {
            count = self
                .zero
                .wait(count)
                .unwrap_or_else(PoisonError::into_inner);
        }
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
