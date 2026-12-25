// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Go `ru_timeline.go`: a resource group's RRU and WRU by natural second,
//! reported with the token requests.

use std::sync::atomic::{AtomicI64, Ordering};

use prost::Message as _;

use crate::proto::resource_manager::{
    RuConsumptionBucket, RuConsumptionBySecond, TokenBucketRequest, TokenBucketsRequest,
};
use crate::util::sync::Mutex;

/// The number of closed seconds retained and replayed. The resource manager's
/// 60-second window ends 30 seconds ago, so a second is useless once it is 90
/// seconds old.
const RU_TIMELINE_SECONDS: i64 = 90;
/// Caps the serialized size of one token RPC: the 4 MiB gRPC receive limit
/// minus 128 KiB of transport headroom. The per-group request fields are part
/// of the same payload.
pub(super) const RU_TIMELINE_REQUEST_BUDGET: usize = (4 << 20) - (128 << 10);

static LAST_TRIM_WARN: AtomicI64 = AtomicI64::new(0);

/// Go `time.Now().Unix()`.
pub(super) fn unix_now() -> i64 {
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(since) => since.as_secs() as i64,
        Err(before) => -(before.duration().as_secs() as i64),
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) struct RuSecondBucket {
    second: i64,
    rru: f64,
    wru: f64,
}

/// What Go's `ruTimeline.mu` guards.
struct RuTimelineState {
    /// The retained closed seconds and the open one.
    buckets: [RuSecondBucket; RU_TIMELINE_SECONDS as usize + 1],
    /// The first second the next snapshot may report. It moves past the
    /// seconds of an acknowledged report, and past the latest observed second
    /// after a clock rollback.
    from: i64,
    /// Changes whenever the timeline starts over, so that a report taken
    /// before cannot acknowledge seconds of the new one.
    generation: u64,
}

/// Go `ruTimeline`. Each report carries the closed seconds that the resource
/// manager has not acknowledged, bounded by the retained window. A failed
/// report is resent from the same second and the receiver deduplicates the
/// overlap.
///
/// Both recording and snapshotting advance the clock. After a clock rollback,
/// consumption lands in seconds that may already hold earlier consumption, so
/// nothing is reported until the clock passes the latest second observed
/// before it; a reported second never overstates its consumption, and the
/// skipped seconds are never reported. A rollback past every retained second,
/// such as the correction of a large forward jump, starts the timeline over
/// instead of waiting for the clock to catch up. A forward step only relabels
/// later seconds, like clock skew between clients.
///
/// Go records every request under the timeline's lock. Here a request adds to
/// the open second of its thread's part of the group's cost ([`OpenSecond`]),
/// under the lock it holds anyway, and takes this lock only when the second
/// changes. [`RuTimeline::last`] is read without the lock for that; it is
/// advanced only by a clock read under it, so concurrent callers cannot
/// present seconds out of order and be mistaken for a clock rollback.
pub(crate) struct RuTimeline {
    /// The latest second observed.
    last: AtomicI64,
    state: Mutex<RuTimelineState>,
}

/// One thread's consumption of one second, not in the timeline yet.
#[derive(Default)]
pub(crate) struct OpenSecond(RuSecondBucket);

impl RuTimeline {
    pub(super) fn new(now: i64) -> Self {
        Self {
            last: AtomicI64::new(now),
            state: Mutex::new(RuTimelineState {
                buckets: [RuSecondBucket::default(); RU_TIMELINE_SECONDS as usize + 1],
                from: now,
                generation: 0,
            }),
        }
    }

    fn lock(&self) -> crate::util::sync::MutexGuard<'_, RuTimelineState> {
        self.state.lock().unwrap_or_else(|never| match never {})
    }

    /// Go `advanceLocked`.
    fn advance_locked(&self, state: &mut RuTimelineState, second: i64) {
        let last = self.last.load(Ordering::Relaxed);
        if second < last - RU_TIMELINE_SECONDS {
            // No retained second can be reused: start over. The resource
            // manager keeps one value per second, so for a second it already
            // holds from before the rollback, or from a report still in
            // flight, one of the values is kept and the other lost; they are
            // never added up.
            state.buckets.fill(RuSecondBucket::default());
            state.from = second;
            state.generation += 1;
        } else if second < last {
            // Clock rollback: the seconds recorded before the clock catches up
            // cannot be attributed safely and are skipped (never reported),
            // which loses up to the rollback span of RU, plus recorded seconds
            // that were not acknowledged yet.
            state.from = state.from.max(last + 1);
        }
        self.last.store(second, Ordering::Relaxed);
    }

    /// Go `record`, for the thread `open` belongs to.
    pub(super) fn record(&self, open: &mut OpenSecond, rru: f64, wru: f64) {
        let mut second = unix_now();
        if second != self.last.load(Ordering::Relaxed) {
            let mut state = self.lock();
            // Read again: another thread may have seen a later second since.
            second = unix_now();
            self.advance_locked(&mut state, second);
        }
        self.add(open, second, rru, wru);
    }

    /// Go `recordLocked`.
    #[cfg(test)]
    pub(super) fn record_at(&self, open: &mut OpenSecond, second: i64, rru: f64, wru: f64) {
        self.advance_locked(&mut self.lock(), second);
        self.add(open, second, rru, wru);
    }

    fn add(&self, open: &mut OpenSecond, second: i64, rru: f64, wru: f64) {
        if open.0.second != second {
            self.close(open);
            open.0.second = second;
        }
        open.0.rru += rru;
        open.0.wru += wru;
    }

    /// Moves a thread's second into the timeline. A second the timeline can no
    /// longer report is dropped: one before `from`, one a clock rollback left
    /// in the future, or one older than the window.
    pub(super) fn close(&self, open: &mut OpenSecond) {
        let closed = std::mem::take(&mut open.0);
        if closed.rru == 0.0 && closed.wru == 0.0 {
            return;
        }
        let mut state = self.lock();
        let last = self.last.load(Ordering::Relaxed);
        if closed.second < state.from.max(last - RU_TIMELINE_SECONDS) || closed.second > last {
            return;
        }
        let slot = slot(closed.second);
        let bucket = &mut state.buckets[slot];
        if bucket.second != closed.second {
            *bucket = closed;
        } else {
            bucket.rru += closed.rru;
            bucket.wru += closed.wru;
        }
    }

    /// Go `ack`: stops reporting the seconds before `end`, which a successful
    /// report of `generation` carried or trimmed. A report taken before the
    /// timeline started over acknowledges nothing.
    pub(super) fn ack(&self, end: i64, generation: u64) {
        let mut state = self.lock();
        if generation == state.generation {
            state.from = state.from.max(end);
        }
    }

    /// The first half of Go `snapshot`: advances the clock to the second that
    /// ends the report. Every thread's second is closed after it and before
    /// [`Self::snapshot_until`], so the report misses nothing recorded before.
    pub(super) fn advance(&self) -> i64 {
        let mut state = self.lock();
        let end = unix_now();
        self.advance_locked(&mut state, end);
        end
    }

    /// The second half of Go `snapshot`: copies the unacknowledged closed
    /// seconds as a sparse timeline. Only non-zero seconds are listed, and
    /// `end_unix_sec` is the watermark that tells the resource manager which
    /// seconds are covered by zeros. After a clock rollback it reports no
    /// seconds until the clock passes the seconds it can no longer attest to.
    /// It also returns the generation to acknowledge it with.
    pub(super) fn snapshot_until(&self, end: i64) -> (RuConsumptionBySecond, u64) {
        let state = self.lock();
        // `from` passes `end` after a clock rollback, which leaves the report
        // empty.
        let start = state.from.max(end - RU_TIMELINE_SECONDS).min(end);
        let listed = || {
            (start..end).filter_map(|second| {
                let bucket = state.buckets[slot(second)];
                (bucket.second == second && (bucket.rru != 0.0 || bucket.wru != 0.0)).then_some(bucket)
            })
        };
        // Count the seconds first, so the list takes one allocation.
        let mut buckets = Vec::with_capacity(listed().count());
        buckets.extend(listed().map(|bucket| RuConsumptionBucket {
            rru: bucket.rru,
            wru: bucket.wru,
            offset: (bucket.second - start) as u32,
        }));
        let seconds = RuConsumptionBySecond { start_unix_sec: start, buckets, end_unix_sec: end };
        (seconds, state.generation)
    }

    #[cfg(test)]
    pub(super) fn from(&self) -> i64 {
        self.lock().from
    }

    #[cfg(test)]
    pub(super) fn generation(&self) -> u64 {
        self.lock().generation
    }

    /// Makes this an empty timeline that begins at `second`.
    #[cfg(test)]
    pub(super) fn start_at(&self, second: i64) {
        self.set_last(second);
        self.lock().from = second;
    }

    #[cfg(test)]
    pub(super) fn start_over(&self) {
        self.lock().generation += 1;
    }

    #[cfg(test)]
    pub(super) fn set_last(&self, second: i64) {
        self.last.store(second, Ordering::Relaxed);
    }

    /// The sum of every retained second.
    #[cfg(test)]
    pub(super) fn totals(&self) -> (f64, f64) {
        let state = self.lock();
        state.buckets.iter().fold((0.0, 0.0), |(rru, wru), bucket| (rru + bucket.rru, wru + bucket.wru))
    }
}

fn slot(second: i64) -> usize {
    second.rem_euclid(RU_TIMELINE_SECONDS + 1) as usize
}

fn timeline_mut(request: &mut TokenBucketRequest) -> Option<&mut Option<RuConsumptionBySecond>> {
    request
        .consumption_since_last_request
        .as_mut()
        .map(|consumption| &mut consumption.ru_by_second)
}

/// Go `trimRUTimelines`: keeps the newest non-zero seconds of each request so
/// that the serialized `TokenBucketsRequest` fits `budget`. It sizes the whole
/// batch, because the per-group request fields, not only the buckets, can
/// exhaust the 4 MiB gRPC limit at a large group count. Trimmed seconds fall
/// outside the report's coverage and are unreported, not zeros. If even the
/// empty coverage metadata does not fit, the whole field is dropped (`None`):
/// those seconds are not acknowledged and the next request resends them. If the
/// requests without any timeline already exceed the limit, the original request
/// was over the limit; this path cannot make it fit.
pub(super) fn trim_ru_timelines(batch: &mut TokenBucketsRequest, budget: usize) {
    // Fast path: normal reports carry few seconds and fit without resizing.
    if batch.encoded_len() <= budget {
        return;
    }
    let saved: Vec<Option<RuConsumptionBySecond>> = batch
        .requests
        .iter_mut()
        .map(|request| timeline_mut(request).and_then(|seconds| seconds.clone()))
        .collect();
    // Without any timeline there is nothing to trim.
    if saved.iter().all(Option::is_none) {
        return;
    }
    let set_limit = |batch: &mut TokenBucketsRequest, limit: usize| {
        for (request, saved) in batch.requests.iter_mut().zip(&saved) {
            let (Some(seconds), Some(saved)) = (timeline_mut(request), saved) else {
                continue;
            };
            let drop = saved.buckets.len().saturating_sub(limit);
            *seconds = Some(if drop == 0 {
                saved.clone()
            } else if limit == 0 {
                // The report becomes an empty interval, which the resource
                // manager ignores; the seconds are unreported, not zeros.
                RuConsumptionBySecond {
                    start_unix_sec: saved.end_unix_sec,
                    buckets: Vec::new(),
                    end_unix_sec: saved.end_unix_sec,
                }
            } else {
                let shift = saved.buckets[drop].offset;
                let kept = saved.buckets[drop..].iter();
                RuConsumptionBySecond {
                    start_unix_sec: saved.start_unix_sec + i64::from(shift),
                    buckets: kept
                        .map(|bucket| RuConsumptionBucket { offset: bucket.offset - shift, ..*bucket })
                        .collect(),
                    end_unix_sec: saved.end_unix_sec,
                }
            });
        }
    };
    set_limit(batch, 0);
    let coverage_size = batch.encoded_len();
    if coverage_size > budget {
        // The coverage metadata alone does not fit. Drop the whole field so the
        // per-group wrapper headers disappear too. These seconds are not
        // acknowledged and will be resent; if the remaining requests still
        // exceed the limit, the original request was already over it.
        for seconds in batch.requests.iter_mut().filter_map(timeline_mut) {
            *seconds = None;
        }
        // Throttle the warning: this function runs on every token request. The
        // exchange keeps concurrent controllers from all logging.
        let now = unix_now();
        let last = LAST_TRIM_WARN.load(Ordering::Relaxed);
        if now - last >= 60
            && LAST_TRIM_WARN.compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed).is_ok()
        {
            log::warn!(
                coverage_size = coverage_size, size_without_timeline = batch.encoded_len(), budget = budget;
                "resource group timeline omitted: coverage metadata exceeds the token RPC budget"
            );
        }
        return;
    }
    let (mut low, mut high) = (0, RU_TIMELINE_SECONDS as usize);
    while low < high {
        let middle = (low + high).div_ceil(2);
        set_limit(batch, middle);
        if batch.encoded_len() <= budget {
            low = middle;
        } else {
            high = middle - 1;
        }
    }
    set_limit(batch, low);
}
