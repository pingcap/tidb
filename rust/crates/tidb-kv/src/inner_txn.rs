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

//! Inner-transaction start-timestamp tracking translated from `pkg/kv/txn.go`.
//!
//! This owner keeps the synchronized process-global set, minimum selection,
//! timestamp conversion, and long-running diagnostic side effect together.
//!
//! Go keeps one process-wide set: a node serves one keyspace. Here each set
//! is one keyspace's ([`PerKeyspace`]), keyed by the keyspace ID of the store
//! the transaction reads, so a node serving several keyspaces reports each
//! keyspace's min-start-ts from that keyspace's transactions only
//! (`rust/docs/design/2026-11-24-multi-keyspace-server.md`, §6.5).

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, LazyLock};
use arc_swap::ArcSwap;
use tidb_goruntime::sync::Mutex;
use std::time::{Duration, SystemTime};

/// Duration after which an internal transaction is considered long-running.
pub const TIME_TO_PRINT_LONG_INTERNAL_TXN: Duration = Duration::from_secs(5 * 60);

/// Process-global inner-transaction timestamp registry, one set per
/// keyspace ID.
pub static GLOBAL_INNER_TXN_START_TS: LazyLock<PerKeyspace<InnerTxnStartTsBox>> =
    LazyLock::new(PerKeyspace::default);

/// One `T` per keyspace ID (the store's codec keyspace ID, `u32::MAX` for an
/// API-V1 store), and one [`Self::shared`] by every keyspace. An entry lives
/// as long as the process: a keyspace's is tiny and may be opened again. Every
/// transaction reads one, so that takes no lock; a new entry copies the map.
#[derive(Debug)]
pub struct PerKeyspace<T> {
    entries: ArcSwap<HashMap<u32, Arc<T>>>,
    shared: Arc<T>,
}

impl<T: Default> Default for PerKeyspace<T> {
    fn default() -> Self {
        Self {
            entries: ArcSwap::default(),
            shared: Arc::default(),
        }
    }
}

impl<T: Default> PerKeyspace<T> {
    /// The entry every keyspace reads beside its own, for a holder that
    /// cannot name its store's keyspace: it holds back every keyspace, as a
    /// node serving one keyspace does.
    #[must_use]
    pub fn shared(&self) -> Arc<T> {
        Arc::clone(&self.shared)
    }

    /// Keyspace `keyspace_id`'s entry, created on first use.
    #[must_use]
    pub fn of(&self, keyspace_id: u32) -> Arc<T> {
        if let Some(entry) = self.entries.load().get(&keyspace_id) {
            return Arc::clone(entry);
        }
        let new = Arc::default();
        self.entries.rcu(|entries| {
            let mut next = HashMap::clone(entries);
            next.entry(keyspace_id).or_insert_with(|| Arc::clone(&new));
            next
        });
        // Another caller's, if it came first.
        Arc::clone(&self.entries.load()[&keyspace_id])
    }

    /// Keyspace `keyspace_id`'s entry, or the shared one for a holder that
    /// names no keyspace.
    #[must_use]
    pub fn of_or_shared(&self, keyspace_id: Option<u32>) -> Arc<T> {
        keyspace_id.map_or_else(|| self.shared(), |keyspace_id| self.of(keyspace_id))
    }

    /// Every keyspace's entry and the shared one, for a check across
    /// keyspaces.
    #[must_use]
    pub fn all(&self) -> Vec<Arc<T>> {
        let mut all: Vec<_> = self.entries.load().values().cloned().collect();
        all.push(self.shared());
        all
    }
}

/// Synchronized set of inner-transaction start timestamps.
///
/// `pkg/kv/txn.go` stores timestamps in a mutex-protected map. A set is the
/// source-shaped representation because the map values are all empty structs;
/// ordering the set makes minimum selection explicit without changing the
/// returned value.
#[derive(Debug, Default)]
pub struct InnerTxnStartTsBox {
    timestamps: Mutex<BTreeSet<u64>>,
}

impl InnerTxnStartTsBox {
    /// Creates an empty timestamp box.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records an inner transaction start timestamp.
    pub fn store_inner_txn_ts(&self, start_ts: u64) {
        self.timestamps
            .lock()
            .expect("inner transaction timestamp mutex poisoned")
            .insert(start_ts);
    }

    /// Removes an inner transaction start timestamp.
    pub fn delete_inner_txn_ts(&self, start_ts: u64) {
        self.timestamps
            .lock()
            .expect("inner transaction timestamp mutex poisoned")
            .remove(&start_ts);
    }

    /// Reports whether a timestamp is currently tracked.
    #[must_use]
    pub fn contains(&self, start_ts: u64) -> bool {
        self.timestamps
            .lock()
            .expect("inner transaction timestamp mutex poisoned")
            .contains(&start_ts)
    }

    /// Returns the smallest tracked timestamp strictly above `lower_limit`
    /// and strictly below `current_min`.
    ///
    /// Every tracked transaction is also checked for the source long-running
    /// diagnostic, including timestamps outside the returned range.
    #[must_use]
    pub fn get_min_start_ts(&self, now: SystemTime, lower_limit: u64, current_min: u64) -> u64 {
        let timestamps = self
            .timestamps
            .lock()
            .expect("inner transaction timestamp mutex poisoned");
        let mut minimum = current_min;
        for start_ts in timestamps.iter().copied() {
            let _ = print_long_time_internal_txn(now, start_ts, true);
            if start_ts > lower_limit && start_ts < minimum {
                minimum = start_ts;
            }
        }
        minimum
    }
}

/// How many shards [`ActiveStartTs`] spreads its holders over.
const START_TS_SHARDS: usize = 32;

/// One shard's held timestamps with their holder counts, on cache lines of
/// its own. A handful of entries: a linear scan, no tree nodes to allocate.
#[derive(Debug, Default)]
#[repr(align(128))]
struct StartTsShard(Mutex<Vec<(u64, usize)>>);

/// Physical transactions and retained cursor snapshots that still own reads.
/// Reference counts preserve overlapping snapshots opened at the same TSO.
///
/// Every transaction holds its start timestamp here and releases it at its
/// end, from every connection at once; the registry is read only by the
/// periodic `ReportMinStartTS`. One lock for all was a line every core
/// wrote twice per transaction, so holders take their thread's shard and
/// the report merges the shards (Go reads each session's start time).
#[derive(Debug, Default)]
pub struct ActiveStartTs {
    // Each guard keeps only its own keyspace's shard alive, even after a thread switch.
    shards: [Arc<StartTsShard>; START_TS_SHARDS],
}

/// Removes a timestamp only when its last actual owner retires.
#[derive(Debug)]
pub struct StartTsGuard {
    shard: Arc<StartTsShard>,
    start_ts: u64,
}

fn start_ts_shard_index() -> usize {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    thread_local! {
        static SHARD: usize = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % START_TS_SHARDS;
    }
    SHARD.with(|shard| *shard)
}

impl ActiveStartTs {
    /// Pins an actual transaction or cursor snapshot until the returned guard drops.
    #[must_use]
    pub fn hold(&self, start_ts: u64) -> StartTsGuard {
        let shard = &self.shards[start_ts_shard_index()];
        if start_ts != 0 && start_ts != u64::MAX {
            let mut held = shard.0.lock().unwrap_or_else(|e| e.into_inner());
            match held.iter_mut().find(|(ts, _)| *ts == start_ts) {
                Some((_, count)) => *count += 1,
                None => held.push((start_ts, 1)),
            }
        }
        StartTsGuard { shard: Arc::clone(shard), start_ts }
    }

    /// Snapshot before requesting the current PD version, as in ReportMinStartTS.
    #[must_use]
    pub fn snapshot(&self) -> Vec<u64> {
        let mut timestamps: Vec<u64> = self
            .shards
            .iter()
            .flat_map(|shard| {
                shard.0.lock().unwrap_or_else(|e| e.into_inner()).iter().map(|(ts, _)| *ts).collect::<Vec<_>>()
            })
            .collect();
        timestamps.sort_unstable();
        timestamps.dedup();
        timestamps
    }
}

impl Drop for StartTsGuard {
    fn drop(&mut self) {
        if self.start_ts == 0 || self.start_ts == u64::MAX {
            return;
        }
        let mut held = self.shard.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(index) = held.iter().position(|(ts, _)| *ts == self.start_ts) {
            held[index].1 -= 1;
            if held[index].1 == 0 {
                held.swap_remove(index);
            }
        }
    }
}

/// Shared by real storage transactions and cursors that outlive their
/// transaction, one set per keyspace ID of the store they read.
pub static ACTIVE_START_TS: LazyLock<PerKeyspace<ActiveStartTs>> = LazyLock::new(PerKeyspace::default);

impl PerKeyspace<ActiveStartTs> {
    /// The timestamps keyspace `keyspace_id`'s min-start-ts report holds GC
    /// back for: its own and the shared ones.
    #[must_use]
    pub fn snapshot_for(&self, keyspace_id: u32) -> Vec<u64> {
        let mut timestamps = self.of(keyspace_id).snapshot();
        timestamps.extend(self.shared.snapshot());
        timestamps
    }

    /// [`ActiveStartTs::snapshot`] of every keyspace, for a check across
    /// keyspaces.
    #[must_use]
    pub fn snapshot_all(&self) -> Vec<u64> {
        self.all().iter().flat_map(|active| active.snapshot()).collect()
    }
}

/// Go ReportMinStartTS range selection. CurrentVersion's logical bits are
/// discarded; timestamps at either boundary cannot lower the report.
#[must_use]
pub fn report_min_start_ts(
    current_version: u64,
    max_wait_seconds: u64,
    active: impl IntoIterator<Item = u64>,
    inner: &InnerTxnStartTsBox,
) -> u64 {
    // Go `oracle.GetTimeFromTS`, `GoTimeToLowerLimitStartTS` and `GoTimeToTS`.
    let now = tikv_client::oracle::get_time_from_ts(current_version);
    let lower = tikv_client::oracle::go_time_to_lower_limit_start_ts(
        now,
        i64::try_from(max_wait_seconds.saturating_mul(1000)).unwrap_or(i64::MAX),
    );
    let minimum = active
        .into_iter()
        .filter(|ts| *ts > lower)
        .fold(tikv_client::oracle::go_time_to_ts(now), u64::min);
    inner.get_min_start_ts(now, lower, minimum)
}

/// One long-running inner transaction observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LongRunningInnerTxn {
    /// Transaction start timestamp.
    pub start_ts: u64,
    /// Elapsed wall-clock time.
    pub elapsed: Duration,
    /// Whether `RunInNewTxn` owns the transaction.
    pub run_by_function: bool,
}

/// Converts a TSO to its physical wall-clock time.
fn tso_time(start_ts: u64) -> SystemTime {
    tikv_client::oracle::get_time_from_ts(start_ts)
}

/// Returns a long-running observation when the source five-minute threshold is
/// exceeded.
#[must_use]
pub fn long_running_inner_txn(
    now: SystemTime,
    start_ts: u64,
    run_by_function: bool,
) -> Option<LongRunningInnerTxn> {
    if start_ts == 0 {
        return None;
    }
    let elapsed = now.duration_since(tso_time(start_ts)).ok()?;
    (elapsed > TIME_TO_PRINT_LONG_INTERNAL_TXN).then_some(LongRunningInnerTxn {
        start_ts,
        elapsed,
        run_by_function,
    })
}

/// Emits the source long-running diagnostic and returns its structured value.
#[must_use]
pub fn print_long_time_internal_txn(
    now: SystemTime,
    start_ts: u64,
    run_by_function: bool,
) -> Option<LongRunningInnerTxn> {
    let observation = long_running_inner_txn(now, start_ts, run_by_function)?;
    let owner = if run_by_function {
        "RunInNewTxn"
    } else {
        "internal session"
    };
    // zap's `zap.Time` renders through the encoder's time layout, in the
    // local zone `oracle.GetTimeFromTS` returns.
    let start_time: chrono::DateTime<chrono::Local> = tso_time(observation.start_ts).into();
    tidb_logutil::bg_logger().info(
        &format!("An internal transaction running by {owner} lasts long time"),
        &[
            tidb_log::Field::duration("time", observation.elapsed),
            tidb_log::Field::new("startTS", tidb_log::Value::U64(observation.start_ts)),
            tidb_log::Field::new(
                "start time",
                tidb_log::Value::Str(tidb_log::format_time(&start_time.fixed_offset())),
            ),
        ],
    );
    Some(observation)
}

/// Returns long-running observations for every currently tracked transaction.
#[must_use]
pub fn long_running_inner_txns(
    timestamps: &InnerTxnStartTsBox,
    now: SystemTime,
) -> Vec<LongRunningInnerTxn> {
    timestamps
        .timestamps
        .lock()
        .expect("inner transaction timestamp mutex poisoned")
        .iter()
        .filter_map(|start_ts| long_running_inner_txn(now, *start_ts, true))
        .collect()
}

/// Source-shaped `GetMinInnerTxnStartTS` with the registry made explicit.
#[must_use]
pub fn get_min_inner_txn_start_ts(
    timestamps: &InnerTxnStartTsBox,
    now: SystemTime,
    lower_limit: u64,
    current_min: u64,
) -> u64 {
    timestamps.get_min_start_ts(now, lower_limit, current_min)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, UNIX_EPOCH};

    /// Holds of the same timestamps from many threads (spread over the
    /// shards) are listed once while any holder lives and gone when the
    /// last one drops; 0 and MaxUint64 are never listed.
    #[test]
    fn sharded_holds_list_each_held_timestamp_until_its_last_guard_drops() {
        static REGISTRY: LazyLock<ActiveStartTs> = LazyLock::new(ActiveStartTs::default);
        let guards: Vec<StartTsGuard> = std::thread::scope(|scope| {
            (0..64)
                .map(|thread| scope.spawn(move || REGISTRY.hold(1000 + thread % 4)))
                .collect::<Vec<_>>()
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect()
        });
        let zero = REGISTRY.hold(0);
        let max = REGISTRY.hold(u64::MAX);
        assert_eq!(REGISTRY.snapshot(), vec![1000, 1001, 1002, 1003]);
        let (keep, release): (Vec<_>, Vec<_>) = guards.into_iter().partition(|guard| guard.start_ts == 1002);
        drop(release);
        assert_eq!(REGISTRY.snapshot(), vec![1002]);
        drop((keep, zero, max));
        assert!(REGISTRY.snapshot().is_empty());
    }

    /// Points the global logger at a fresh file and returns the file.
    fn capture_log(name: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!(
            "tidb-{name}-{}-{}.log",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut file = tidb_logutil::new_file_log_config(300);
        file.filename = path.to_string_lossy().into_owned();
        let config = tidb_logutil::new_log_config("info", "text", "", "", file, false);
        tidb_logutil::init_logger(&config).unwrap();
        path
    }

    /// Go `PrintLongTimeInternalTxn`'s line: the elapsed time, the start TS
    /// and its physical time in the encoder's time layout.
    #[test]
    fn long_running_internal_txn_logs_go_line() {
        let path = capture_log("inner-txn");
        let start_ms: u64 = 1_700_000_000_000;
        let start_ts = start_ms << 18;
        let now = UNIX_EPOCH + Duration::from_millis(start_ms) + Duration::from_secs(301);
        assert!(print_long_time_internal_txn(now, start_ts, true).is_some());
        let start_time: chrono::DateTime<chrono::Local> =
            (UNIX_EPOCH + Duration::from_millis(start_ms)).into();
        let content = std::fs::read_to_string(&path).unwrap();
        assert!(
            content.ends_with(&format!(
                "[\"An internal transaction running by RunInNewTxn lasts long time\"] \
                 [time=5m1s] [startTS={start_ts}] [\"start time\"=\"{}\"]\n",
                tidb_log::format_time(&start_time.fixed_offset())
            )),
            "{content}"
        );
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn cluster_lifecycle_batch_snapshot_guards_share_tso_and_retire_independently() {
        let active = ActiveStartTs::default();
        let first = active.hold(7);
        let second = active.hold(7);
        let _zero = active.hold(0);
        let _latest = active.hold(u64::MAX);
        assert_eq!(active.snapshot(), vec![7]);
        drop(first);
        assert_eq!(active.snapshot(), vec![7]);
        drop(second);
        assert!(active.snapshot().is_empty());
    }

    #[test]
    fn cluster_lifecycle_batch_minimum_uses_strict_age_bound_and_physical_now() {
        let now_ms = 1_000_000;
        let now = now_ms << 18;
        let lower = (now_ms - 60_000) << 18;
        let inner = InnerTxnStartTsBox::new();
        assert_eq!(
            report_min_start_ts(now + 15, 60, [0, lower, now, now + 1], &inner),
            now
        );
        assert_eq!(
            report_min_start_ts(now + 15, 60, [lower + 1, now - 1], &inner),
            lower + 1
        );
        inner.store_inner_txn_ts(lower + 2);
        assert_eq!(
            report_min_start_ts(now + 15, 60, [now - 1], &inner),
            lower + 2
        );
        inner.delete_inner_txn_ts(lower + 2);
        assert_eq!(report_min_start_ts(now + 15, 60, [], &inner), now);
    }

    /// Go `oracle.GoTimeToTS`: physical milliseconds in the high bits.
    fn go_time_to_ts(unix_millis: u64) -> u64 {
        tikv_client::oracle::go_time_to_ts(std::time::UNIX_EPOCH + std::time::Duration::from_millis(unix_millis))
    }

    /// Go `oracle.GoTimeToLowerLimitStartTS`.
    fn go_time_to_lower_limit_start_ts(now_unix_millis: u64, max_txn_time_use_ms: u64) -> u64 {
        go_time_to_ts(now_unix_millis - max_txn_time_use_ms)
    }

    /// Go `TestInnerTxnStartTsBox` (`txn_test.go:72`): store and delete track
    /// membership; the minimum scan returns the smallest tracked timestamp
    /// strictly above the lower limit.
    #[test]
    fn go_test_inner_txn_start_ts_box() {
        // case1: store and delete
        let box_ = InnerTxnStartTsBox::new();
        box_.store_inner_txn_ts(5);
        assert!(box_.contains(5));

        box_.delete_inner_txn_ts(5);
        assert!(!box_.contains(5));

        // case2: GetMinInnerTxnStartTS. The source times are 2022-03-08/10
        // UTC; expressed here as their Unix milliseconds.
        let ts0 = go_time_to_ts(1_646_740_201_000); // 2022-03-08 12:10:01 UTC
        let ts1 = go_time_to_ts(1_646_920_201_000); // 2022-03-10 12:10:01 UTC
        let ts2 = go_time_to_ts(1_646_922_243_000); // 2022-03-10 12:14:03 UTC
        let ts3 = go_time_to_ts(1_646_922_245_000); // 2022-03-10 12:14:05 UTC
        let now_millis = 1_646_922_900_000u64; // 2022-03-10 12:15:00 UTC
        let low_limit = go_time_to_lower_limit_start_ts(now_millis, 24 * 60 * 60 * 1000);
        let min_start_ts = go_time_to_ts(now_millis);

        box_.store_inner_txn_ts(ts0);
        box_.store_inner_txn_ts(ts1);
        box_.store_inner_txn_ts(ts2);
        box_.store_inner_txn_ts(ts3);

        let now = UNIX_EPOCH + Duration::from_millis(now_millis);
        let new_min_start_ts = get_min_inner_txn_start_ts(&box_, now, low_limit, min_start_ts);
        assert_eq!(new_min_start_ts, ts1);

        box_.delete_inner_txn_ts(ts0);
        box_.delete_inner_txn_ts(ts1);
        box_.delete_inner_txn_ts(ts2);
        box_.delete_inner_txn_ts(ts3);
        assert!(!box_.contains(ts0));
        assert!(!box_.contains(ts1));
        assert!(!box_.contains(ts2));
        assert!(!box_.contains(ts3));
    }

    /// Threads that ask for a new keyspace's entry at once get the same one,
    /// also while other keyspaces' are added: a transaction that another
    /// entry held would not hold back the keyspace's GC.
    #[test]
    fn a_keyspace_has_one_entry() {
        let active = PerKeyspace::<ActiveStartTs>::default();
        for round in 0..200 {
            let barrier = std::sync::Barrier::new(4);
            let same: Vec<_> = std::thread::scope(|scope| {
                let ask = |thread| {
                    let (active, barrier) = (&active, &barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        let _ = active.of(1_000 + round * 4 + thread);
                        active.of(round)
                    })
                };
                let threads: Vec<_> = (0..4).map(ask).collect();
                threads.into_iter().map(|thread| thread.join().unwrap()).collect()
            });
            assert!(same.iter().all(|entry| Arc::ptr_eq(entry, &active.of(round))));
        }
        assert_eq!(active.all().len(), 200 * 5 + 1);
    }

    /// Design §6.5: one keyspace's min-start-ts report reads its own
    /// transactions and the shared holders, never another keyspace's, so a
    /// long transaction in one keyspace does not hold back another's GC.
    #[test]
    fn a_keyspace_reports_only_its_own_start_ts() {
        let active = PerKeyspace::<ActiveStartTs>::default();
        let inner = PerKeyspace::<InnerTxnStartTsBox>::default();
        let now_ms: u64 = 1_700_000_000_000;
        let now = now_ms << 18;
        let (a_old, b_older, shared) = ((now_ms - 60_000) << 18, (now_ms - 120_000) << 18, (now_ms - 90_000) << 18);
        let _a = active.of(1).hold(a_old);
        let b = active.of(2).hold(b_older);
        inner.of(2).store_inner_txn_ts(b_older - 1);
        assert_eq!(active.snapshot_for(1), [a_old]);
        assert_eq!(report_min_start_ts(now, 86_400, active.snapshot_for(1), &inner.of(1)), a_old);
        assert_eq!(report_min_start_ts(now, 86_400, active.snapshot_for(2), &inner.of(2)), b_older - 1);
        drop(b);
        inner.of(2).delete_inner_txn_ts(b_older - 1);
        assert_eq!(report_min_start_ts(now, 86_400, active.snapshot_for(2), &inner.of(2)), now);
        // A holder that cannot name its keyspace holds every keyspace back.
        let _shared = active.shared().hold(shared);
        assert_eq!(report_min_start_ts(now, 86_400, active.snapshot_for(1), &inner.of(1)), shared);
        assert_eq!(report_min_start_ts(now, 86_400, active.snapshot_for(2), &inner.of(2)), shared);
        let mut all = active.snapshot_all();
        all.sort_unstable();
        assert_eq!(all, [shared, a_old]);
    }
}
