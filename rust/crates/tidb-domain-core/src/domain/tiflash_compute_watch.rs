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

//! Go `Domain.WatchTiFlashComputeNodeChange`: the cached list of TiFlash
//! compute nodes is dropped every ten seconds, so that a new node takes
//! queries.

use std::sync::Arc;
use std::time::Duration;

use tidb_goruntime::chan::{RecvTimeoutError, Sender};

/// Go `tiflashComputeNodeKey`.
// TODO: tiflashComputeNodeKey is not put to etcd yet (Go's own note).
const TIFLASH_COMPUTE_NODE_KEY: &str = "/tiflash/new_tiflash_compute_nodes";
/// Go `WatchTiFlashComputeNodeChange`'s `duration`.
const INVALIDATE_INTERVAL: Duration = Duration::from_secs(10);

enum Event {
    /// The watched key changed.
    Changed,
    /// Go's `do.exit`.
    Exit,
}

/// The loop's goroutine, stopped when the domain is.
pub(crate) struct TiFlashComputeWatch {
    events: Sender<Event>,
    worker: Option<tidb_goruntime::proc::JoinHandle<()>>,
    /// Held for its watch.
    #[allow(dead_code)]
    watcher: Option<tidb_pd_client::EtcdWatcher>,
}

impl TiFlashComputeWatch {
    pub(crate) fn start(
        etcd: Option<&tidb_pd_client::EtcdClient>,
        invalidate: Arc<dyn Fn() + Send + Sync>,
    ) -> std::io::Result<Self> {
        let mut watch = Self::start_every(INVALIDATE_INTERVAL, invalidate)?;
        let changed = watch.events.clone();
        watch.watcher = etcd.and_then(|etcd| {
            etcd.watch_key(TIFLASH_COMPUTE_NODE_KEY, 0, move |_| {
                let _ = changed.send(Event::Changed);
            })
            .ok()
        });
        Ok(watch)
    }

    fn start_every(interval: Duration, invalidate: Arc<dyn Fn() + Send + Sync>) -> std::io::Result<Self> {
        let (events, received) = tidb_goruntime::chan::unbounded::<Event>();
        let worker = tidb_goruntime::go::Builder::new()
            .name("watch-tiflash-compute-node".to_owned())
            .spawn(tidb_util::misc::recovered("domain", "WatchTiFlashComputeNodeChange", tidb_util::misc::logged_exit(tidb_logutil::bg_logger(), "WatchTiFlashComputeNodeChange exit", move || {
                while let Ok(Event::Changed) | Err(RecvTimeoutError::Timeout) = received.recv_timeout(interval) {
                    invalidate();
                }
            })))?;
        Ok(Self { events, worker: Some(worker), watcher: None })
    }
}

impl Drop for TiFlashComputeWatch {
    fn drop(&mut self) {
        let _ = self.events.send(Event::Exit);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    fn wait_for(count: &AtomicUsize, at_least: usize) {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while count.load(SeqCst) < at_least {
            assert!(std::time::Instant::now() < deadline, "{} of {at_least}", count.load(SeqCst));
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// The list is dropped at every interval and on every change of the key,
    /// until the domain closes.
    #[test]
    fn the_compute_node_list_is_dropped_periodically_and_on_a_change() {
        let count = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&count);
        let invalidate: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            counted.fetch_add(1, SeqCst);
        });
        let watch = TiFlashComputeWatch::start_every(Duration::from_millis(2), Arc::clone(&invalidate)).unwrap();
        wait_for(&count, 3);
        drop(watch);
        let stopped = count.load(SeqCst);
        assert_eq!(Arc::strong_count(&invalidate), 1);

        let watch = TiFlashComputeWatch::start(None, invalidate).unwrap();
        let _ = watch.events.send(Event::Changed);
        wait_for(&count, stopped + 1);
        drop(watch);
        assert_eq!(count.load(SeqCst), stopped + 1);
    }
}
