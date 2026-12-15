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

//! Go's `/sched/latencies:seconds` runtime metric: how long a goroutine
//! stayed runnable before it ran, split by how it was woken. Off unless
//! `TIDB_GOROUTINE_SCHED_LATENCY` is set; sysmon then prints the split every
//! ten seconds and resets it.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

fn enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var_os("TIDB_GOROUTINE_SCHED_LATENCY").is_some())
}

/// Whether latencies are being recorded.
pub(crate) fn on() -> bool {
    enabled()
}

/// How a goroutine became runnable.
#[derive(Clone, Copy)]
pub(crate) enum Kind {
    /// Woken on its own worker.
    Local = 0,
    /// Woken from another thread while its worker was running.
    RemoteRunning = 1,
    /// Woken from another thread while its worker was parked.
    RemoteParked = 2,
}

const KINDS: usize = 3;
const NAMES: [&str; KINDS] = ["local", "remote_running", "remote_parked"];
/// Power-of-two microsecond buckets: `[0,1)`, `[1,2)`, `[2,4)`, ...
const BUCKETS: usize = 24;

struct Histogram {
    count: AtomicU64,
    ns: AtomicU64,
    buckets: [AtomicU64; BUCKETS],
}

fn histograms() -> &'static [Histogram; KINDS] {
    static HISTOGRAMS: OnceLock<[Histogram; KINDS]> = OnceLock::new();
    HISTOGRAMS.get_or_init(|| {
        std::array::from_fn(|_| Histogram {
            count: AtomicU64::new(0),
            ns: AtomicU64::new(0),
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
        })
    })
}

fn bucket(ns: u64) -> usize {
    let us = ns / 1000;
    if us == 0 {
        0
    } else {
        (64 - us.leading_zeros() as usize).min(BUCKETS - 1)
    }
}

/// One goroutine that became runnable at `woken_at` ([`crate::proc::nanotime`])
/// and runs now.
pub(crate) fn record(kind: Kind, woken_at: u64) {
    let waited = crate::proc::nanotime().saturating_sub(woken_at);
    let histogram = &histograms()[kind as usize];
    histogram.count.fetch_add(1, Ordering::Relaxed);
    histogram.ns.fetch_add(waited, Ordering::Relaxed);
    histogram.buckets[bucket(waited)].fetch_add(1, Ordering::Relaxed);
}

/// The upper bound in microseconds of the bucket holding quantile `q`.
fn quantile(buckets: &[u64; BUCKETS], count: u64, q: f64) -> u64 {
    let rank = (count as f64 * q).ceil() as u64;
    let mut seen = 0;
    for (index, n) in buckets.iter().enumerate() {
        seen += n;
        if seen >= rank.max(1) {
            return 1 << index;
        }
    }
    1 << (BUCKETS - 1)
}

/// Prints the latencies by kind (sysmon, every ten seconds).
pub(crate) fn dump() {
    if !enabled() {
        return;
    }
    for (histogram, name) in histograms().iter().zip(NAMES) {
        let count = histogram.count.swap(0, Ordering::Relaxed);
        let ns = histogram.ns.swap(0, Ordering::Relaxed);
        let buckets: [u64; BUCKETS] = std::array::from_fn(|index| histogram.buckets[index].swap(0, Ordering::Relaxed));
        if count == 0 {
            continue;
        }
        eprintln!(
            "goroutine-sched {name} n={count} avg_us={:.1} p50_us<={} p90_us<={} p99_us<={}",
            ns as f64 / 1000.0 / count as f64,
            quantile(&buckets, count, 0.5),
            quantile(&buckets, count, 0.9),
            quantile(&buckets, count, 0.99),
        );
    }
    eprintln!("goroutine-sched ----");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantiles_read_the_power_of_two_buckets() {
        let mut buckets = [0u64; BUCKETS];
        buckets[bucket(500)] = 50; // < 1 us
        buckets[bucket(3_000)] = 40; // [2, 4) us
        buckets[bucket(100_000)] = 10; // [64, 128) us
        assert_eq!(quantile(&buckets, 100, 0.5), 1);
        assert_eq!(quantile(&buckets, 100, 0.9), 4);
        assert_eq!(quantile(&buckets, 100, 0.99), 128);
    }
}
