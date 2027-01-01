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

//! Go `Domain`'s two statistics loops: `loadStatsWorker`, which loads the
//! node's statistics once and then follows `mysql.stats_meta`, and
//! `asyncLoadHistogram`, which loads the histograms statements asked for.
//! Both are tick-only: no watch announces a statistics change.

use std::sync::Arc;
use tidb_goruntime::sync::{Condvar, Mutex};
use tidb_goruntime::proc::JoinHandle;
use std::time::{Duration, Instant};

use tidb_infoschema_issyncer::reload_signal::{ReloadCounters, ReloadError, ReloadLoop, ReloadWake};

/// Go `loadStatsWorker`: `init_stats`, then `update` every `interval`.
///
/// `initialized` (Go `InitStatsDone`) is released once `init_stats` returned
/// or panicked.
///
/// # Errors
/// A zero `interval`, or a goroutine that could not be created.
pub fn load_stats_worker(
    interval: Duration,
    init_stats: Box<dyn FnOnce() + Send>,
    mut update: Box<dyn FnMut() -> Result<(), String> + Send>,
    initialized: AsyncStatsLoaderInit,
) -> Result<ReloadLoop, ReloadError> {
    ReloadLoop::spawn("loadStatsWorker", interval, move |signal, counters: Arc<ReloadCounters>| {
        tidb_goruntime::go::Builder::new().name("stats-reloader".to_owned()).spawn(tidb_util::misc::recovered(
            "domain",
            "loadStatsWorker",
            tidb_util::misc::logged_exit(tidb_logutil::bg_logger(), "loadStatsWorker exited.", move || {
                // Go `initStats` recovers a panic and closes InitStatsDone
                // either way: the server must not wait for it forever.
                if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(init_stats)) {
                    tidb_logutil::bg_logger().error(
                        "panic when initiating stats",
                        &[tidb_logutil::panic_field("r", &*panic), tidb_logutil::zap_stack()],
                    );
                }
                initialized.finish();
                while signal.wait(interval) != ReloadWake::Stop {
                    let updated = update();
                    counters.record(&updated.as_ref().map(|()| true).map_err(String::as_str));
                    if let Err(error) = updated {
                        tidb_logutil::bg_logger()
                            .warn("update stats info failed", &[tidb_logutil::zap_error(error)]);
                    }
                }
            }),
        ))
    })
}

/// Lifecycle guard for Go Domain's independent asynchronous histogram loader.
#[derive(Debug)]
pub struct AsyncStatsLoader {
    signal: Arc<(Mutex<AsyncStatsLoadSignal>, Condvar)>,
    worker: Option<JoinHandle<()>>,
}

#[derive(Debug, Default)]
struct AsyncStatsLoadSignal {
    shutdown: bool,
    initialized: bool,
}

/// The completion side of Go's `InitStatsDone` boundary.
#[derive(Clone, Debug)]
pub struct AsyncStatsLoaderInit {
    signal: Arc<(Mutex<AsyncStatsLoadSignal>, Condvar)>,
}

impl AsyncStatsLoaderInit {
    /// Whether Go InitStatsDone has been released after initial publication.
    pub fn is_complete(&self) -> bool {
        self.signal
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .initialized
    }
    /// Go `<-InitStatsDone`, or until `stop` answers true at a [`Self::wake`].
    pub fn wait(&self, stop: impl Fn() -> bool) {
        let (lock, condvar) = &*self.signal;
        let mut state = lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        while !state.initialized && !stop() {
            state = condvar.wait(state).unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// Has the waiters look at their stop condition again.
    pub fn wake(&self) {
        // Under the lock, so a waiter between its check and its wait hears it.
        let _state = self.signal.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        self.signal.1.notify_all();
    }

    /// Releases the asynchronous histogram worker after the initial statistics
    /// pass finishes, fails, or is skipped.
    pub fn finish(&self) {
        let (lock, condvar) = &*self.signal;
        {
            let mut state = match lock.lock() {
                Ok(state) => state,
                Err(poisoned) => poisoned.into_inner(),
            };
            state.initialized = true;
        }
        condvar.notify_all();
    }
}

impl AsyncStatsLoader {
    /// Shares the existing initialization gate with other Domain workers.
    pub fn initialization(&self) -> AsyncStatsLoaderInit {
        AsyncStatsLoaderInit {
            signal: Arc::clone(&self.signal),
        }
    }
    /// A disabled guard when Go does not start this worker (a non-positive
    /// statistics lease).
    #[must_use]
    pub fn disabled() -> Self {
        Self {
            signal: Arc::new((Mutex::new(AsyncStatsLoadSignal::default()), Condvar::new())),
            worker: None,
        }
    }

    /// Starts Go `Domain.asyncLoadHistogram`'s independent lease ticker before
    /// waiting for `InitStatsDone`.
    ///
    /// `time.Ticker` retains one expired tick while Go waits for initialization,
    /// so the worker runs immediately after [`AsyncStatsLoaderInit::finish`] if
    /// an interval has already elapsed.
    pub fn spawn_waiting_for_init(
        interval: Duration,
        mut load: Box<dyn FnMut() + Send + 'static>,
    ) -> Result<(Self, AsyncStatsLoaderInit), ReloadError> {
        if interval.is_zero() {
            return Err(ReloadError::ZeroInterval("asyncLoadHistogram"));
        }
        let signal = Arc::new((Mutex::new(AsyncStatsLoadSignal::default()), Condvar::new()));
        let worker_signal = Arc::clone(&signal);
        let worker = tidb_goruntime::go::Builder::new()
            .name("async-stats-loader".to_owned())
            .spawn(tidb_util::misc::recovered("domain", "asyncLoadStats", tidb_util::misc::logged_exit(tidb_logutil::bg_logger(), "asyncLoadStats exited.", move || {
                let (lock, condvar) = &*worker_signal;
                let mut next_tick = Instant::now() + interval;
                let mut tick_pending = false;
                loop {
                    let mut state = match lock.lock() {
                        Ok(state) => state,
                        Err(poisoned) => poisoned.into_inner(),
                    };
                    while !state.shutdown {
                        let now = Instant::now();
                        if now >= next_tick {
                            tick_pending = true;
                            while next_tick <= now {
                                next_tick += interval;
                            }
                        }
                        if state.initialized && tick_pending {
                            break;
                        }
                        state = if tick_pending {
                            match condvar.wait(state) {
                                Ok(state) => state,
                                Err(poisoned) => poisoned.into_inner(),
                            }
                        } else {
                            let wait = next_tick.saturating_duration_since(Instant::now());
                            match condvar.wait_timeout(state, wait) {
                                Ok((state, _)) => state,
                                Err(poisoned) => poisoned.into_inner().0,
                            }
                        };
                    }
                    let stopping = state.shutdown;
                    drop(state);
                    if stopping {
                        return;
                    }
                    tick_pending = false;
                    load();
                }
            })))
            .map_err(|error| ReloadError::Spawn("asyncLoadHistogram", error))?;
        let init = AsyncStatsLoaderInit {
            signal: Arc::clone(&signal),
        };
        Ok((
            Self {
                signal,
                worker: Some(worker),
            },
            init,
        ))
    }

    /// Stops and joins the asynchronous loader.
    pub fn shutdown(&mut self) -> Result<(), ReloadError> {
        let (lock, condvar) = &*self.signal;
        {
            let mut state = match lock.lock() {
                Ok(state) => state,
                Err(poisoned) => poisoned.into_inner(),
            };
            state.shutdown = true;
        }
        condvar.notify_all();
        match self.worker.take() {
            Some(worker) => worker.join().map_err(|_| ReloadError::WorkerPanicked("asyncLoadHistogram")),
            None => Ok(()),
        }
    }
}

impl Drop for AsyncStatsLoader {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use tidb_goruntime::chan as mpsc;
    use tidb_infoschema_issyncer::reload_signal::ReloadStats;

    use super::*;

    const LIMIT: Duration = Duration::from_secs(5);

    fn no_wait() -> AsyncStatsLoaderInit {
        AsyncStatsLoader::disabled().initialization()
    }

    #[test]
    fn a_zero_interval_is_refused_rather_than_spinning() {
        let error = load_stats_worker(Duration::ZERO, Box::new(|| ()), Box::new(|| Ok(())), no_wait()).unwrap_err();
        assert!(matches!(error, ReloadError::ZeroInterval(_)));
    }

    #[test]
    fn a_negative_go_lease_has_no_reload_worker() {
        let mut reloader = ReloadLoop::<()>::disabled("loadStatsWorker");
        assert_eq!(reloader.stats(), ReloadStats::default());
        reloader.shutdown().unwrap();
        assert_eq!(reloader.stats(), ReloadStats::default());
    }

    #[test]
    fn async_histogram_loading_has_an_independent_ticker_and_shutdown() {
        let (sender, receiver) = mpsc::unbounded();
        let (mut loader, init) = AsyncStatsLoader::spawn_waiting_for_init(
            Duration::from_millis(5),
            Box::new(move || {
                let _ = sender.send(());
            }),
        )
        .unwrap();

        init.finish();
        receiver.recv_timeout(Duration::from_secs(1)).unwrap();
        loader.shutdown().unwrap();
        while receiver.try_recv().is_ok() {}
        assert!(matches!(
            receiver.recv_timeout(Duration::from_millis(20)),
            Err(mpsc::RecvTimeoutError::Disconnected)
        ));
    }

    #[test]
    fn async_histogram_ticker_retains_one_tick_while_init_is_running() {
        let (sender, receiver) = mpsc::unbounded();
        let (mut loader, init) = AsyncStatsLoader::spawn_waiting_for_init(
            Duration::from_millis(5),
            Box::new(move || {
                let _ = sender.send(());
            }),
        )
        .unwrap();

        tidb_goruntime::proc::sleep(Duration::from_millis(20));
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        init.finish();
        receiver.recv_timeout(Duration::from_millis(20)).unwrap();
        loader.shutdown().unwrap();
    }

    /// Go `initStats` recovers a panic and closes `InitStatsDone` either way,
    /// and `loadStatsWorker` goes on to its ticks, also after a failed one.
    #[test]
    fn the_worker_updates_after_a_panicking_init_and_after_a_failed_update() {
        let init = no_wait();
        let (sender, receiver) = mpsc::unbounded();
        let mut passes = 0;
        let mut reloader = load_stats_worker(
            Duration::from_millis(5),
            Box::new(|| panic!("initial pass")),
            Box::new({
                let init = init.clone();
                move || {
                    assert!(init.is_complete());
                    passes += 1;
                    let _ = sender.send(passes);
                    if passes == 1 { Err("read failed".to_owned()) } else { Ok(()) }
                }
            }),
            init,
        )
        .unwrap();
        assert_eq!(receiver.recv_timeout(LIMIT), Ok(1));
        assert_eq!(receiver.recv_timeout(LIMIT), Ok(2));
        reloader.shutdown().unwrap();
        assert_eq!(reloader.stats().failures, 1);
        assert!(reloader.stats().passes >= 2);
    }

    #[test]
    fn the_initial_load_does_not_wait_for_the_first_tick_nor_shutdown_for_the_next() {
        let (sender, receiver) = mpsc::unbounded();
        let mut reloader = load_stats_worker(
            Duration::from_secs(3600),
            Box::new(move || sender.send(()).unwrap()),
            Box::new(|| unreachable!("no tick within the test")),
            no_wait(),
        )
        .unwrap();
        receiver.recv_timeout(LIMIT).unwrap();
        reloader.shutdown().unwrap();
        assert_eq!(reloader.stats().passes, 0);
    }

    #[test]
    fn dropping_the_reloader_stops_its_goroutine() {
        let (sender, receiver) = mpsc::unbounded();
        let reloader = load_stats_worker(
            Duration::from_millis(5),
            Box::new(|| ()),
            Box::new(move || {
                let _ = sender.send(());
                Ok(())
            }),
            no_wait(),
        )
        .unwrap();
        receiver.recv_timeout(LIMIT).unwrap();
        drop(reloader);
        while receiver.try_recv().is_ok() {}
        assert_eq!(receiver.recv_timeout(LIMIT), Err(mpsc::RecvTimeoutError::Disconnected));
    }
}
