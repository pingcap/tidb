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

//! Go's `go f()`.
//!
//! A goroutine started by a goroutine is one of the runtime's
//! ([`crate::proc::go`]): it blocks through this crate's channels and locks,
//! which park it and free its worker. One started from a plain thread (a DDL
//! job's or an import's, whose client blocks in the OS) has an OS thread of
//! its own for its whole life, so it may block there; a thread whose
//! goroutine ended waits in a cache for the next one.
//!
//! A thread is reused, so thread-local state a goroutine leaves behind is
//! seen by the next one on that thread; scoped guards (spans, accumulators)
//! must restore what they set, as they do on the per-core pool.

use std::any::Any;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{channel, Sender};
use std::sync::PoisonError;
use crate::sync::Mutex;

/// Idle threads beyond this many exit instead of waiting.
const MAX_IDLE_THREADS: usize = 256;

type Job = Box<dyn FnOnce() + Send>;

/// The idle threads, each waiting on its own job channel.
static IDLE: Mutex<Vec<Sender<Job>>> = Mutex::new(Vec::new());

/// A started goroutine: [`GoHandle::join`] waits for it, as Go code waits on
/// a `sync.WaitGroup` or a done channel.
/// Dropping the handle detaches the goroutine, as a Go `go` statement does.
pub struct GoHandle<T> {
    result: tokio::sync::oneshot::Receiver<std::thread::Result<T>>,
}

impl<T> GoHandle<T> {
    /// Waits for the goroutine and returns its result, or the payload it
    /// panicked with (as `std::thread::JoinHandle::join`).
    ///
    /// # Errors
    ///
    /// The goroutine panicked.
    pub fn join(self) -> std::thread::Result<T> {
        // A session on this worker may need to commit before the job can finish.
        // Poll just this one completion without charging an enclosing Tokio
        // task's budget: a plain thread cannot yield back to it inside join.
        crate::proc::block_on(tokio::task::unconstrained(self.result))
            .unwrap_or_else(|_| Err(Box::new("goroutine ended without a result") as Box<dyn Any + Send>))
    }
}

/// Go `go f()`: runs `f` on a goroutine of its own.
///
/// # Errors
///
/// Off a goroutine, no idle thread was free and a new one could not be
/// created (Go's runtime aborts there; callers report it as their own
/// failure).
#[track_caller]
pub fn go<F, T>(f: F) -> std::io::Result<GoHandle<T>>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let (result_tx, result) = tokio::sync::oneshot::channel();
    run(Box::new(move || {
        // A panic ends the goroutine, not its thread: the payload goes to
        // whoever joins it, and the panic hook has already reported it.
        let _ = result_tx.send(catch_unwind(AssertUnwindSafe(f)));
    }))?;
    Ok(GoHandle { result })
}

/// [`go`] for a caller that cannot go on without its goroutine: like
/// `std::thread::spawn`, it panics when no thread can be had (Go's runtime
/// aborts there).
#[track_caller]
pub fn spawn<F, T>(f: F) -> GoHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    go(f).expect("start a goroutine")
}

#[track_caller]
fn run(mut job: Job) -> std::io::Result<()> {
    if crate::proc::is_goroutine() {
        return crate::proc::go_detached(crate::worker_pool::LANE_STACK_BYTES, job);
    }
    loop {
        let idle = IDLE.lock().unwrap_or_else(PoisonError::into_inner).pop();
        let Some(thread) = idle else {
            return start_thread(job);
        };
        match thread.send(job) {
            Ok(()) => return Ok(()),
            // The thread is gone; try the next one.
            Err(returned) => job = returned.0,
        }
    }
}

fn start_thread(first: Job) -> std::io::Result<()> {
    std::thread::Builder::new()
        .name("goroutine".to_owned())
        .spawn(move || {
            let (jobs_tx, jobs) = channel::<Job>();
            let mut job = first;
            loop {
                job();
                {
                    let mut idle = IDLE.lock().unwrap_or_else(PoisonError::into_inner);
                    if idle.len() >= MAX_IDLE_THREADS {
                        return;
                    }
                    idle.push(jobs_tx.clone());
                }
                // Exactly one `run` takes the sender just offered.
                match jobs.recv() {
                    Ok(next) => job = next,
                    Err(_) => return,
                }
            }
        })
        .map(drop)
}

/// Go's handoff of a value to the goroutine that uses it, returned when
/// the goroutine ends (`go func() { defer func() { back <- v }(); ... }()`):
/// the goroutine's hold on `T`. Dropping the hold, however the goroutine
/// ends (or when it never starts), gives `T` back. The owner takes it back
/// from its channel at `Close`, as Go's owner does after waiting for the
/// goroutine, so no lock guards `T` while the goroutine uses it.
pub struct GiveBack<T> {
    item: Option<T>,
    back: Option<Box<dyn FnOnce(T) + Send>>,
}

impl<T> GiveBack<T> {
    /// Holds `item` until the hold drops, then calls `back` with it.
    pub fn new(item: T, back: impl FnOnce(T) + Send + 'static) -> Self {
        Self {
            item: Some(item),
            back: Some(Box::new(back)),
        }
    }

    /// The held value.
    pub fn get(&self) -> &T {
        self.item.as_ref().expect("held until dropped")
    }

    /// The held value.
    pub fn get_mut(&mut self) -> &mut T {
        self.item.as_mut().expect("held until dropped")
    }
}

impl<T> Drop for GiveBack<T> {
    fn drop(&mut self) {
        if let (Some(item), Some(back)) = (self.item.take(), self.back.take()) {
            back(item);
        }
    }
}

#[cfg(test)]
mod join_progress;

#[cfg(test)]
mod tests {
    #[test]
    fn a_give_back_returns_its_value_however_the_goroutine_ends() {
        let (tx, rx) = std::sync::mpsc::channel();
        let held = GiveBack::new(7, move |v| tx.send(v).unwrap());
        let ended = go(move || {
            let mut held = held;
            *held.get_mut() += 1;
            panic!("the goroutine fails");
        })
        .unwrap()
        .join();
        assert!(ended.is_err());
        assert_eq!(rx.recv().unwrap(), 8);

        let (tx, rx) = std::sync::mpsc::channel();
        drop(GiveBack::new("never started", move |v| tx.send(v).unwrap()));
        assert_eq!(rx.recv().unwrap(), "never started");
    }

    use super::{go, GiveBack};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[test]
    fn a_goroutine_returns_its_result_to_join() {
        assert_eq!(go(|| 6 * 7).unwrap().join().unwrap(), 42);
    }

    #[test]
    fn a_panic_reaches_join_and_the_thread_runs_the_next_goroutine() {
        let panicked = go(|| -> () { panic!("goroutine panic") }).unwrap().join();
        let payload = panicked.unwrap_err();
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"goroutine panic"));
        assert_eq!(go(|| 1).unwrap().join().unwrap(), 1);
    }

    #[test]
    fn blocked_goroutines_do_not_starve_each_other() {
        // Go's producer/consumer pair: each blocks on the other, which a
        // fixed-size pool of one would deadlock on.
        let (to_consumer, from_producer) = std::sync::mpsc::sync_channel::<u32>(0);
        let (to_producer, from_consumer) = std::sync::mpsc::sync_channel::<u32>(0);
        let consumer = go(move || {
            let mut sum = 0;
            for value in from_producer {
                sum += value;
                to_producer.send(value).unwrap();
            }
            sum
        })
        .unwrap();
        let producer = go(move || {
            for value in 1..=10 {
                to_consumer.send(value).unwrap();
                assert_eq!(from_consumer.recv().unwrap(), value);
            }
        })
        .unwrap();
        producer.join().unwrap();
        assert_eq!(consumer.join().unwrap(), 55);
    }

    #[test]
    fn ended_goroutines_leave_their_threads_for_later_ones() {
        let threads = Arc::new(crate::sync::Mutex::new(std::collections::HashSet::new()));
        let started = Arc::new(AtomicUsize::new(0));
        for _ in 0..50 {
            let (threads, started) = (Arc::clone(&threads), Arc::clone(&started));
            go(move || {
                started.fetch_add(1, Ordering::SeqCst);
                threads.lock().unwrap().insert(std::thread::current().id());
            })
            .unwrap()
            .join()
            .unwrap();
        }
        assert_eq!(started.load(Ordering::SeqCst), 50);
        // One goroutine at a time: the cache hands each the same few threads
        // (other tests in this binary may hold some).
        assert!(threads.lock().unwrap().len() < 50);
    }
}
