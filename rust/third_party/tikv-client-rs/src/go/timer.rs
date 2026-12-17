// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Go's runtime timers for the client's microsecond waits and per-request
//! deadlines. Tokio's timer wheel ticks once per millisecond, so a 100µs
//! `tokio::time::sleep` (the `BatchPolicyStandard` wait of
//! `fetchMorePendingRequests`) sleeps a whole tick, and a timer armed as the
//! wheel's earliest wakes the runtime's driver (a kernel call) even while it
//! runs, which a per-request timeout armed between idle periods always is.
//! Go's timers fire at their deadline and arming one is a heap push; one
//! thread holding a deadline heap stands in for them: arming wakes it only
//! when it sleeps past the new deadline.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use parking_lot::{Condvar, Mutex};
use std::task::{Context, Poll, Waker};
use crate::util::monotonic::Instant;

/// Deadlines further out than this (all per-RPC timeouts, typically 20-40s)
/// live in per-thread-sharded coarse tables instead of the single global
/// microsecond heap, eliminating cross-core lock contention, `Arc<Slot>`
/// allocations, and heap rebuilds on every RPC.
const COARSE_THRESHOLD: Duration = Duration::from_millis(200);
const COARSE_SWEEP_INTERVAL: Duration = Duration::from_millis(50);
const COARSE_SHARDS: usize = 16;

/// One armed timer: its waker until it fires or its sleep is dropped.
struct Slot {
    waker: crate::util::sync::Mutex<Option<Waker>>,
    /// Stopped before it fired (Go `Timer.Stop`): its heap entry is dead.
    stopped: AtomicBool,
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

struct CoarseEntry {
    id: u64,
    deadline: Instant,
    waker: Waker,
}

#[derive(Default)]
struct CoarseShard {
    next_id: u64,
    entries: Vec<CoarseEntry>,
}

struct Timers {
    heap: Mutex<Heap>,
    wake: Condvar,
    /// Heap entries of stopped timers (Go `p.deletedTimers`).
    stopped: AtomicUsize,
    coarse: [Mutex<CoarseShard>; COARSE_SHARDS],
    coarse_live: AtomicUsize,
}

/// Go `adjusttimers`' threshold: dead entries are swept once they are a
/// quarter of the heap (and not merely a few).
const SWEEP_MIN: usize = 1024;

fn coarse_shard_index() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static SHARD: usize = NEXT.fetch_add(1, Ordering::Relaxed) % COARSE_SHARDS;
    }
    SHARD.with(|s| *s)
}

fn timers() -> &'static Timers {
    static TIMERS: OnceLock<&'static Timers> = OnceLock::new();
    TIMERS.get_or_init(|| {
        let timers: &'static Timers = Box::leak(Box::new(Timers {
            heap: Mutex::new(Heap::default()),
            wake: Condvar::new(),
            stopped: AtomicUsize::new(0),
            coarse: std::array::from_fn(|_| Mutex::new(CoarseShard::default())),
            coarse_live: AtomicUsize::new(0),
        }));
        std::thread::Builder::new()
            .name("go-timers".to_owned())
            .spawn(move || timers.run())
            .expect("start the timer thread");
        timers
    })
}

impl Timers {
    fn sweep_coarse(&self, now: Instant) -> Option<Instant> {
        let mut earliest: Option<Instant> = None;
        let mut due_wakers: Vec<Waker> = Vec::new();
        for shard in &self.coarse {
            let mut guard = shard.lock();
            if guard.entries.is_empty() {
                continue;
            }
            let mut i = 0;
            while i < guard.entries.len() {
                if guard.entries[i].deadline <= now {
                    let entry = guard.entries.swap_remove(i);
                    self.coarse_live.fetch_sub(1, Ordering::Relaxed);
                    due_wakers.push(entry.waker);
                } else {
                    let d = guard.entries[i].deadline;
                    earliest = Some(match earliest {
                        Some(prev) => prev.min(d),
                        None => d,
                    });
                    i += 1;
                }
            }
        }
        for waker in due_wakers {
            waker.wake();
        }
        earliest
    }

    fn run(&self) {
        let mut next_coarse_sweep = Instant::now();
        let mut heap = self.heap.lock();
        loop {
            let now = Instant::now();
            while heap.armed.peek().is_some_and(|top| top.0.deadline <= now) {
                let Reverse(fired) = heap.armed.pop().expect("peeked");
                if fired.slot.stopped.load(Ordering::Relaxed) {
                    self.forget_stopped(1);
                    continue;
                }
                let waker = fired.slot.waker.lock().unwrap_or_else(|never| match never {}).take();
                if let Some(waker) = waker {
                    waker.wake();
                }
            }
            let coarse_next = if self.coarse_live.load(Ordering::Acquire) > 0 {
                if now >= next_coarse_sweep {
                    drop(heap);
                    let earliest = self.sweep_coarse(now);
                    next_coarse_sweep = Instant::now() + COARSE_SWEEP_INTERVAL;
                    heap = self.heap.lock();
                    earliest.map(|e| e.min(next_coarse_sweep)).or(Some(next_coarse_sweep))
                } else {
                    Some(next_coarse_sweep)
                }
            } else {
                None
            };
            let heap_next = heap.armed.peek().map(|top| top.0.deadline);
            let next = match (heap_next, coarse_next) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            heap.sleeping_until = next;
            let now = Instant::now();
            match next {
                Some(deadline) => {
                    if deadline > now {
                        self.wake.wait_for(&mut heap, deadline.saturating_duration_since(now));
                    }
                }
                None => self.wake.wait(&mut heap),
            }
        }
    }

    fn arm(&self, deadline: Instant, slot: Arc<Slot>) {
        let mut heap = self.heap.lock();
        heap.seq += 1;
        let seq = heap.seq;
        heap.armed.push(Reverse(Armed { deadline, seq, slot }));
        let stopped = self.stopped.load(Ordering::Relaxed);
        if stopped >= SWEEP_MIN && stopped * 4 >= heap.armed.len() {
            let before = heap.armed.len();
            heap.armed
                .retain(|armed| !armed.0.slot.stopped.load(Ordering::Relaxed));
            self.forget_stopped(before - heap.armed.len());
        }
        // The thread needs waking only to sleep less.
        if heap.sleeping_until.is_none_or(|until| deadline < until) {
            heap.sleeping_until = Some(deadline);
            self.wake.notify_one();
        }
    }

    fn arm_coarse(&self, deadline: Instant, waker: Waker) -> (usize, u64) {
        let shard_idx = coarse_shard_index();
        let id = {
            let mut shard = self.coarse[shard_idx].lock();
            shard.next_id = shard.next_id.wrapping_add(1);
            let id = shard.next_id;
            shard.entries.push(CoarseEntry { id, deadline, waker });
            id
        };
        if self.coarse_live.fetch_add(1, Ordering::Release) == 0 {
            let heap = self.heap.lock();
            if heap.sleeping_until.is_none() {
                self.wake.notify_one();
            }
        }
        (shard_idx, id)
    }

    fn update_coarse(&self, shard_idx: usize, id: u64, waker: &Waker) -> bool {
        let mut shard = self.coarse[shard_idx].lock();
        if let Some(entry) = shard.entries.iter_mut().rev().find(|e| e.id == id) {
            entry.waker.clone_from(waker);
            true
        } else {
            false
        }
    }

    fn cancel_coarse(&self, shard_idx: usize, id: u64) {
        let mut shard = self.coarse[shard_idx].lock();
        if shard.entries.last().is_some_and(|e| e.id == id) {
            shard.entries.pop();
            self.coarse_live.fetch_sub(1, Ordering::Relaxed);
            return;
        }
        if let Some(pos) = shard.entries.iter().rposition(|e| e.id == id) {
            shard.entries.swap_remove(pos);
            self.coarse_live.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl Timers {
    fn forget_stopped(&self, count: usize) {
        let _ = self.stopped.try_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |stopped| Some(stopped.saturating_sub(count)),
        );
    }
}

/// The number of entries in the timer heap, live and dead.
#[cfg(test)]
fn armed_len() -> usize {
    timers().heap.lock().armed.len() + timers().coarse_live.load(Ordering::Relaxed)
}

/// Go's `select` on a result and `time.NewTimer(deadline).C`: `future`'s
/// output, or `None` once `deadline` passes first. The timer is stopped as
/// the result arrives.
pub async fn timeout_at<F: Future>(deadline: Instant, future: F) -> Option<F::Output> {
    let mut future = std::pin::pin!(future);
    let mut sleep = std::pin::pin!(sleep_until(deadline));
    std::future::poll_fn(|cx| {
        if let Poll::Ready(output) = future.as_mut().poll(cx) {
            return Poll::Ready(Some(output));
        }
        sleep.as_mut().poll(cx).map(|()| None)
    })
    .await
}

/// Go `time.NewTimer(d).C` received once: ready at `deadline`.
pub fn sleep_until(deadline: Instant) -> Sleep {
    Sleep {
        deadline,
        state: SleepState::Unarmed,
    }
}

enum SleepState {
    Unarmed,
    Precise(Arc<Slot>),
    Coarse { shard: usize, id: u64 },
}

/// The future [`sleep_until`] returns.
pub struct Sleep {
    deadline: Instant,
    state: SleepState,
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let now = Instant::now();
        if now >= self.deadline {
            return Poll::Ready(());
        }
        match &self.state {
            SleepState::Precise(slot) => {
                let mut waker = slot.waker.lock().unwrap_or_else(|never| match never {});
                match waker.as_mut() {
                    Some(waker) => waker.clone_from(cx.waker()),
                    // Fired: the deadline passed between the check above
                    // and here.
                    None => return Poll::Ready(()),
                }
            }
            SleepState::Coarse { shard, id } => {
                if !timers().update_coarse(*shard, *id, cx.waker()) {
                    return Poll::Ready(());
                }
            }
            SleepState::Unarmed => {
                if self.deadline.saturating_duration_since(now) >= COARSE_THRESHOLD {
                    let (shard, id) = timers().arm_coarse(self.deadline, cx.waker().clone());
                    self.state = SleepState::Coarse { shard, id };
                } else {
                    let slot = Arc::new(Slot {
                        waker: crate::util::sync::Mutex::new(Some(cx.waker().clone())),
                        stopped: AtomicBool::new(false),
                    });
                    timers().arm(self.deadline, Arc::clone(&slot));
                    self.state = SleepState::Precise(slot);
                }
            }
        }
        Poll::Pending
    }
}

impl Drop for Sleep {
    // Go `Timer.Stop`: a stopped timer wakes nobody; its heap entry is
    // dead, swept once dead entries are a quarter of the heap.
    fn drop(&mut self) {
        match &self.state {
            SleepState::Unarmed => {}
            SleepState::Precise(slot) => {
                if slot.waker.lock().unwrap_or_else(|never| match never {}).take().is_some() {
                    slot.stopped.store(true, Ordering::Relaxed);
                    timers().stopped.fetch_add(1, Ordering::Relaxed);
                }
            }
            SleepState::Coarse { shard, id } => {
                timers().cancel_coarse(*shard, *id);
            }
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

    /// Stopped timers do not pile up: a stream of per-request timeouts that
    /// all complete leaves a heap bounded by the sweep threshold, not one
    /// entry per request (Go's timers are deleted on Stop).
    #[test]
    fn stopped_timers_are_swept_from_the_heap() {
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        runtime.block_on(async {
            for _ in 0..20_000 {
                let deadline = Instant::now() + Duration::from_secs(600);
                assert_eq!(timeout_at(deadline, futures::future::ready(7)).await, Some(7));
                let mut pending = Box::pin(timeout_at(deadline, futures::future::pending::<()>()));
                assert!(futures::poll!(pending.as_mut()).is_pending());
            }
        });
        assert!(armed_len() < 4 * SWEEP_MIN, "{} entries", armed_len());
    }

    #[test]
    fn timeout_at_ends_at_the_deadline() {
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let started = Instant::now();
        let output = runtime.block_on(timeout_at(started + Duration::from_millis(5), futures::future::pending::<()>()));
        assert_eq!(output, None);
        assert!(started.elapsed() >= Duration::from_millis(5));
    }
}
