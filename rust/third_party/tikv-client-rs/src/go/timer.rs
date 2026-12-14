// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Go's runtime timers for the client's microsecond waits. Tokio's timer
//! wheel ticks once per millisecond, so a 100µs `tokio::time::sleep` (the
//! `BatchPolicyStandard` wait of `fetchMorePendingRequests`) sleeps a whole
//! tick. Go's timers fire at their deadline; one thread holding a deadline
//! heap stands in for them.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::task::{Context, Poll, Waker};
use crate::util::monotonic::Instant;

/// One armed timer: its waker until it fires or its sleep is dropped.
struct Slot {
    waker: Mutex<Option<Waker>>,
}

struct Armed {
    deadline: Instant,
    seq: u64,
    slot: Arc<Slot>,
}

impl PartialEq for Armed {
    fn eq(&self, other: &Self) -> bool {
        (self.deadline, self.seq) == (other.deadline, other.seq)
    }
}
impl Eq for Armed {}
impl PartialOrd for Armed {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Armed {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.deadline, self.seq).cmp(&(other.deadline, other.seq))
    }
}

#[derive(Default)]
struct Heap {
    armed: BinaryHeap<Reverse<Armed>>,
    seq: u64,
    /// The deadline the timer thread sleeps until (`None`: indefinitely).
    sleeping_until: Option<Instant>,
}

struct Timers {
    heap: Mutex<Heap>,
    wake: Condvar,
}

fn timers() -> &'static Timers {
    static TIMERS: OnceLock<&'static Timers> = OnceLock::new();
    TIMERS.get_or_init(|| {
        let timers: &'static Timers = Box::leak(Box::new(Timers {
            heap: Mutex::new(Heap::default()),
            wake: Condvar::new(),
        }));
        std::thread::Builder::new()
            .name("go-timers".to_owned())
            .spawn(move || timers.run())
            .expect("start the timer thread");
        timers
    })
}

impl Timers {
    fn run(&self) {
        let mut heap = self.heap.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            let now = Instant::now();
            while heap.armed.peek().is_some_and(|top| top.0.deadline <= now) {
                let Reverse(fired) = heap.armed.pop().expect("peeked");
                let waker = fired.slot.waker.lock().unwrap_or_else(|e| e.into_inner()).take();
                if let Some(waker) = waker {
                    waker.wake();
                }
            }
            let next = heap.armed.peek().map(|top| top.0.deadline);
            heap.sleeping_until = next;
            heap = match next {
                Some(deadline) => {
                    self.wake
                        .wait_timeout(heap, deadline.saturating_duration_since(now))
                        .unwrap_or_else(|e| e.into_inner())
                        .0
                }
                None => self.wake.wait(heap).unwrap_or_else(|e| e.into_inner()),
            };
        }
    }

    fn arm(&self, deadline: Instant, slot: Arc<Slot>) {
        let mut heap = self.heap.lock().unwrap_or_else(|e| e.into_inner());
        heap.seq += 1;
        let seq = heap.seq;
        heap.armed.push(Reverse(Armed { deadline, seq, slot }));
        // The thread needs waking only to sleep less.
        if heap.sleeping_until.is_none_or(|until| deadline < until) {
            heap.sleeping_until = Some(deadline);
            self.wake.notify_one();
        }
    }
}

/// Go `time.NewTimer(d).C` received once: ready at `deadline`.
pub fn sleep_until(deadline: Instant) -> Sleep {
    Sleep { deadline, slot: None }
}

/// The future [`sleep_until`] returns.
pub struct Sleep {
    deadline: Instant,
    slot: Option<Arc<Slot>>,
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if Instant::now() >= self.deadline {
            return Poll::Ready(());
        }
        match &self.slot {
            Some(slot) => {
                let mut waker = slot.waker.lock().unwrap_or_else(|e| e.into_inner());
                match waker.as_mut() {
                    Some(waker) => waker.clone_from(cx.waker()),
                    // Fired: the deadline passed between the check above
                    // and here.
                    None => return Poll::Ready(()),
                }
            }
            None => {
                let slot = Arc::new(Slot {
                    waker: Mutex::new(Some(cx.waker().clone())),
                });
                timers().arm(self.deadline, Arc::clone(&slot));
                self.slot = Some(slot);
            }
        }
        Poll::Pending
    }
}

impl Drop for Sleep {
    // Go `Timer.Stop`: a stopped timer wakes nobody; its heap entry expires
    // unseen.
    fn drop(&mut self) {
        if let Some(slot) = &self.slot {
            slot.waker.lock().unwrap_or_else(|e| e.into_inner()).take();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn a_microsecond_sleep_ends_well_inside_a_millisecond() {
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let mut waits = Vec::new();
        for _ in 0..200 {
            let started = Instant::now();
            runtime.block_on(sleep_until(started + Duration::from_micros(100)));
            waits.push(started.elapsed());
        }
        waits.sort();
        let median = waits[waits.len() / 2];
        assert!(median >= Duration::from_micros(100), "woke early: {median:?}");
        assert!(median < Duration::from_micros(600), "median wait {median:?} is a timer-wheel tick");
    }

    #[test]
    fn timers_fire_in_deadline_order_and_dropped_ones_never_wake() {
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        runtime.block_on(async {
            let start = Instant::now();
            let late = sleep_until(start + Duration::from_millis(20));
            let dropped = sleep_until(start + Duration::from_millis(1));
            let mut dropped = Box::pin(dropped);
            // Arm it, then stop it.
            assert!(futures::poll!(dropped.as_mut()).is_pending());
            drop(dropped);
            sleep_until(start + Duration::from_millis(2)).await;
            assert!(start.elapsed() < Duration::from_millis(20));
            late.await;
            assert!(start.elapsed() >= Duration::from_millis(20));
        });
    }
}
