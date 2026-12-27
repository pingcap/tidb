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

//! Go `pkg/statistics/handle/usage/collector`.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tidb_goruntime::time::Instant;

use tidb_goruntime::proc;
use tidb_goruntime::sync::Mutex;
use tokio::sync::{mpsc, watch};

const DEFAULT_CHANNEL_SIZE: usize = 10;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5 * 60);
/// The merge worker's stack (Go's goroutine).
const WORKER_STACK_BYTES: usize = 1 << 20;

/// The receiving side the workers share (Go's channels have many readers).
struct Receivers<T> {
    normal: mpsc::Receiver<T>,
    high_priority: mpsc::Receiver<T>,
}

struct Shared<T> {
    normal: mpsc::Sender<T>,
    high_priority: mpsc::Sender<T>,
    receivers: Mutex<Receivers<T>>,
    closed: watch::Receiver<bool>,
    close_once: Mutex<Option<watch::Sender<bool>>>,
    /// The merge worker's deferred wakes, once it runs.
    worker: OnceLock<proc::DeferredWakes>,
}

/// Go `GlobalCollector` and `globalCollector`.
pub struct GlobalCollector<T> {
    shared: Arc<Shared<T>>,
    merge: Arc<dyn Fn(T) + Send + Sync>,
    workers: Mutex<Vec<proc::JoinHandle<()>>>,
}

impl<T: Send + 'static> GlobalCollector<T> {
    /// Go `NewGlobalCollector`.
    pub fn new<F>(merge: F) -> Self
    where
        F: Fn(T) + Send + Sync + 'static,
    {
        let (normal, normal_rx) = mpsc::channel(DEFAULT_CHANNEL_SIZE);
        let (high_priority, high_priority_rx) = mpsc::channel(DEFAULT_CHANNEL_SIZE);
        let (close, closed) = watch::channel(false);
        Self {
            shared: Arc::new(Shared {
                normal,
                high_priority,
                receivers: Mutex::new(Receivers { normal: normal_rx, high_priority: high_priority_rx }),
                closed,
                close_once: Mutex::new(Some(close)),
                worker: OnceLock::new(),
            }),
            merge: Arc::new(merge),
            workers: Mutex::new(Vec::new()),
        }
    }

    /// Go `GlobalCollector.SpawnSession`.
    pub fn spawn_session(&self) -> SessionCollector<T> {
        SessionCollector {
            shared: Arc::clone(&self.shared),
            last_update: Instant::now(),
            timeout: DEFAULT_TIMEOUT,
        }
    }

    /// Go `GlobalCollector.StartWorker`: the merge loop on a goroutine, so a
    /// session's send wakes a goroutine, not a parked thread.
    pub fn start_worker(&self) {
        let shared = Arc::clone(&self.shared);
        let merge = Arc::clone(&self.merge);
        let worker = proc::spawn(WORKER_STACK_BYTES, move || {
            // Every statement's session sends a delta: in Go the send readies
            // this goroutine on the sender's P; here it would wake this
            // worker's thread through the kernel each time.
            let _ = shared.worker.set(proc::defer_remote_wakes());
            let mut closed = shared.closed.clone();
            let mut receivers = shared.receivers.lock().expect("collector receivers lock");
            let Receivers { normal, high_priority } = &mut *receivers;
            loop {
                // Go's outer select prioritizes high-priority data over
                // entering the ordinary, blocking three-way select.
                if let Ok(item) = high_priority.try_recv() {
                    merge(item);
                    continue;
                }
                if *closed.borrow() {
                    break;
                }
                let next = proc::block_on(async {
                    tokio::select! {
                        biased;
                        item = high_priority.recv() => item,
                        _ = closed.wait_for(|closed| *closed) => None,
                        item = normal.recv() => item,
                    }
                });
                match next {
                    Some(item) => merge(item),
                    None => break,
                }
            }
            // Close stops admission to the worker, not the data channels.
            // Like Go flush, drain accepted deltas before joining.
            loop {
                if let Ok(item) = high_priority.try_recv() {
                    merge(item);
                } else if let Ok(item) = normal.try_recv() {
                    merge(item);
                } else {
                    break;
                }
            }
        })
        .expect("collector worker goroutine");
        self.workers.lock().expect("collector worker lock poisoned").push(worker);
    }

    /// Go `GlobalCollector.Close`.
    pub fn close(&self) {
        let mut closed = self
            .shared
            .close_once
            .lock()
            .expect("collector close lock poisoned");
        let Some(close) = closed.take() else {
            return;
        };
        // The stop signal reaches every worker. Keep the close lock until
        // they join, matching Go sync.Once + WaitGroup.
        let _ = close.send(true);
        let workers =
            std::mem::take(&mut *self.workers.lock().expect("collector worker lock poisoned"));
        for worker in workers {
            worker.join().expect("collector worker panicked");
        }
    }
}

/// Go `SessionCollector` and `sessionCollector`.
pub struct SessionCollector<T> {
    shared: Arc<Shared<T>>,
    last_update: Instant,
    timeout: Duration,
}

impl<T: Send + 'static> SessionCollector<T> {
    /// Go `SessionCollector.SendDelta`.
    pub fn send_delta(&mut self, data: T) -> bool {
        if self.last_update.elapsed() > self.timeout {
            return self.send_delta_sync(data);
        }
        if self.shared.normal.try_send(data).is_err() {
            return false;
        }
        self.last_update = Instant::now();
        true
    }

    /// Go `SessionCollector.SendDeltaSync`.
    pub fn send_delta_sync(&mut self, data: T) -> bool {
        // Pinned Go `SpawnSession` leaves `sessionCollector.closeCh` nil, so
        // this synchronous path cannot observe `GlobalCollector.Close` and
        // still enqueues while the high-priority channel has capacity.
        if let Err(full) = self.shared.high_priority.try_send(data) {
            // This sender waits for the worker, whose wakes are deferred.
            if let Some(worker) = self.shared.worker.get() {
                worker.wake();
            }
            proc::block_on(self.shared.high_priority.send(full.into_inner()))
                .unwrap_or_else(|_| panic!("retained receiver"));
        }
        self.last_update = Instant::now();
        true
    }
}
