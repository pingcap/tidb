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

//! A wakeup for one waiting goroutine: Go's one-slot `chan struct{}` that a
//! notifier fills without blocking (`select { case ch <- struct{}{}: default: }`)
//! and the waiter drains, as a future so it composes with an I/O wait.
//!
//! It stands where `tokio::sync::Notify::notify_one` stood for one waiter:
//! a notification with nobody waiting is kept for the next wait, and several
//! before a wait are one. With a single waiter there is no waiter list to
//! link and unlink: the waiter's waker sits in one slot.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker};

use parking_lot::Mutex;

/// A one-permit wakeup with at most one waiter at a time.
#[derive(Default)]
pub struct Notify {
    permit: AtomicBool,
    waiter: Mutex<Option<Waker>>,
}

impl Notify {
    /// No permit, no waiter.
    pub fn new() -> Self {
        Self::default()
    }

    /// Wakes the waiter, or leaves the permit for the next wait.
    pub fn notify_one(&self) {
        self.permit.store(true, Ordering::SeqCst);
        let waiter = self.waiter.lock().take();
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }

    /// Completes once a notification comes, consuming its permit. One
    /// waiter at a time: a second concurrent wait would replace the first
    /// one's waker.
    pub fn notified(&self) -> Notified<'_> {
        Notified { notify: self, registered: false }
    }

    fn take_permit(&self) -> bool {
        self.permit.swap(false, Ordering::SeqCst)
    }
}

/// [`Notify::notified`]'s future.
pub struct Notified<'a> {
    notify: &'a Notify,
    registered: bool,
}

impl Future for Notified<'_> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let notify = self.notify;
        if notify.take_permit() {
            return Poll::Ready(());
        }
        {
            let mut waiter = notify.waiter.lock();
            match &mut *waiter {
                Some(waker) if waker.will_wake(cx.waker()) => {}
                slot => *slot = Some(cx.waker().clone()),
            }
        }
        self.registered = true;
        // A notification between the first check and the registration
        // stored its permit and found no waker: take it now.
        if notify.take_permit() {
            return Poll::Ready(());
        }
        Poll::Pending
    }
}

impl Drop for Notified<'_> {
    /// A wait that ends (notified or not) leaves no waker behind, so a later
    /// notification does not wake a goroutine that no longer waits.
    fn drop(&mut self) {
        if self.registered {
            self.notify.waiter.lock().take();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::proc::{block_on_until, WorkerSleep};

    #[test]
    fn a_notification_before_the_wait_completes_it_once() {
        let notify = Notify::new();
        notify.notify_one();
        notify.notify_one();
        block_on_until(notify.notified(), Instant::now() + Duration::from_secs(1)).expect("the kept permit");
        let second = block_on_until(notify.notified(), Instant::now() + Duration::from_millis(50));
        assert!(second.is_none(), "two notifications before a wait are one");
    }

    #[test]
    fn a_notification_wakes_a_waiting_goroutine() {
        let notify = Arc::new(Notify::new());
        let notifier = Arc::clone(&notify);
        let waiter = crate::proc::go(64 << 10, move || {
            crate::proc::block_on(notify.notified());
        })
        .unwrap();
        crate::proc::go(64 << 10, move || {
            crate::proc::block_on(WorkerSleep::new(Duration::from_millis(20)));
            notifier.notify_one();
        })
        .unwrap();
        waiter.join().unwrap();
    }

    #[test]
    fn an_ended_wait_leaves_no_waker() {
        let notify = Notify::new();
        let timed_out = block_on_until(notify.notified(), Instant::now() + Duration::from_millis(10));
        assert!(timed_out.is_none());
        assert!(notify.waiter.lock().is_none());
    }
}
