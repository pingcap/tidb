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

//! Go's channels: a crossbeam channel that a goroutine waits on by suspending
//! (a thread blocks in crossbeam as before). A goroutine blocked on a full or
//! empty channel must not hold its worker: the goroutine that would drain or
//! fill it may share that worker.

use std::sync::Arc;

pub use crossbeam_channel::{RecvError, SendError, TryRecvError, TrySendError};

use crate::proc::{block_on, is_goroutine};

/// Wakes goroutines waiting on the channel.
#[derive(Default)]
struct Signals {
    readable: tokio::sync::Notify,
    writable: tokio::sync::Notify,
}

/// Go `make(chan T, capacity)`.
#[must_use]
pub fn bounded<T>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    let (sender, receiver) = crossbeam_channel::bounded(capacity);
    let signals = Arc::new(Signals::default());
    (Sender { inner: sender, signals: Arc::clone(&signals), alive: Arc::new(()) }, Receiver { inner: receiver, signals })
}

/// The sending half (cloneable).
pub struct Sender<T> {
    inner: crossbeam_channel::Sender<T>,
    signals: Arc<Signals>,
    /// Counts the live senders, so the last one wakes waiting receivers.
    alive: Arc<()>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        Self { inner: self.inner.clone(), signals: Arc::clone(&self.signals), alive: Arc::clone(&self.alive) }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        if Arc::strong_count(&self.alive) == 1 {
            // The channel disconnects with this sender: waiting goroutines
            // see it (crossbeam wakes waiting threads itself).
            self.signals.readable.notify_waiters();
        }
    }
}

impl<T> Sender<T> {
    /// Go `ch <- value`: waits while the channel is full.
    ///
    /// # Errors
    ///
    /// Every receiver is gone; the value comes back.
    pub fn send(&self, value: T) -> Result<(), SendError<T>> {
        let mut value = value;
        if is_goroutine() {
            loop {
                let notified = self.signals.writable.notified();
                let mut notified = std::pin::pin!(notified);
                notified.as_mut().enable();
                match self.inner.try_send(value) {
                    Ok(()) => break,
                    Err(TrySendError::Disconnected(value)) => return Err(SendError(value)),
                    Err(TrySendError::Full(back)) => value = back,
                }
                block_on(notified);
            }
        } else {
            self.inner.send(value)?;
        }
        self.signals.readable.notify_one();
        Ok(())
    }

    /// Go `select { case ch <- value: default: }`.
    ///
    /// # Errors
    ///
    /// Full or disconnected; the value comes back.
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        self.inner.try_send(value)?;
        self.signals.readable.notify_one();
        Ok(())
    }
}

/// The receiving half (cloneable: Go channels have many receivers).
pub struct Receiver<T> {
    inner: crossbeam_channel::Receiver<T>,
    signals: Arc<Signals>,
}

impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        Self { inner: self.inner.clone(), signals: Arc::clone(&self.signals) }
    }
}

impl<T> Receiver<T> {
    /// Go `<-ch`: waits while the channel is empty.
    ///
    /// # Errors
    ///
    /// The channel is empty and every sender is gone.
    pub fn recv(&self) -> Result<T, RecvError> {
        let value = if is_goroutine() {
            loop {
                let notified = self.signals.readable.notified();
                let mut notified = std::pin::pin!(notified);
                notified.as_mut().enable();
                match self.inner.try_recv() {
                    Ok(value) => break value,
                    Err(TryRecvError::Disconnected) => return Err(RecvError),
                    Err(TryRecvError::Empty) => {}
                }
                block_on(notified);
            }
        } else {
            self.inner.recv()?
        };
        self.signals.writable.notify_one();
        Ok(value)
    }

    /// Go `len(ch)`: the values buffered now.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// Whether nothing is buffered now.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// Go `select { case v := <-ch: default: }`.
    ///
    /// # Errors
    ///
    /// Empty or disconnected.
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        let value = self.inner.try_recv()?;
        self.signals.writable.notify_one();
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proc;

    const STACK: usize = 256 * 1024;

    /// A goroutine waiting on an empty channel lets the goroutine that fills
    /// it (on the same worker) run; a full channel likewise.
    #[test]
    fn goroutines_on_one_worker_hand_values_through_a_channel() {
        let total = proc::spawn(STACK, || {
            let (sender, receiver) = bounded::<u32>(1);
            let producer = proc::spawn_local(STACK, move || {
                for value in 0..1000 {
                    sender.send(value).unwrap();
                }
            })
            .unwrap();
            let mut total = 0;
            while let Ok(value) = receiver.recv() {
                total += value;
            }
            producer.join().unwrap();
            total
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(total, (0..1000).sum::<u32>());
    }

    #[test]
    fn threads_and_goroutines_share_a_channel() {
        let (sender, receiver) = bounded::<u32>(4);
        let thread_receiver = receiver.clone();
        let goroutine = proc::spawn(STACK, move || {
            let mut taken = 0;
            while receiver.recv().is_ok() {
                taken += 1;
            }
            taken
        })
        .unwrap();
        let thread = std::thread::spawn(move || {
            let mut taken = 0;
            while thread_receiver.recv().is_ok() {
                taken += 1;
            }
            taken
        });
        for value in 0..10_000 {
            sender.send(value).unwrap();
        }
        drop(sender);
        assert_eq!(goroutine.join().unwrap() + thread.join().unwrap(), 10_000);
    }
}
