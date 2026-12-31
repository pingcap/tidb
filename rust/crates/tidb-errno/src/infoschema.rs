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

//! Instance error and warning summaries from `pkg/errno/infoschema.go`.

use std::collections::HashMap;
use std::sync::OnceLock;
use tidb_goruntime::sync::{Mutex, MutexGuard};
use std::time::SystemTime;

/// Error and warning counters for one MySQL error code.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ErrorSummary {
    /// Number of errors observed for this key.
    pub error_count: isize,
    /// Number of warnings observed for this key.
    pub warning_count: isize,
    /// Time at which the key was first inserted.
    pub first_seen: SystemTime,
    /// Time of the most recent increment, or Go's zero `time.Time` before one.
    pub last_seen: Option<SystemTime>,
}

impl ErrorSummary {
    fn first_seen(at: SystemTime) -> Self {
        Self {
            error_count: 0,
            warning_count: 0,
            first_seen: at,
            last_seen: None,
        }
    }
}

/// Error summaries indexed by MySQL error code.
pub type ErrorStats = HashMap<u16, ErrorSummary>;

/// Per-user or per-host error summaries.
pub type ScopedErrorStats = HashMap<String, ErrorStats>;

#[derive(Default)]
struct InstanceStatistics {
    global: ErrorStats,
    users: ScopedErrorStats,
    hosts: ScopedErrorStats,
}

fn instance_statistics() -> &'static Mutex<InstanceStatistics> {
    static STATS: OnceLock<Mutex<InstanceStatistics>> = OnceLock::new();
    STATS.get_or_init(|| Mutex::new(InstanceStatistics::default()))
}

fn lock_statistics() -> MutexGuard<'static, InstanceStatistics> {
    instance_statistics()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Resets errors and warnings across global, user, and host summaries.
pub fn flush_stats() {
    *lock_statistics() = InstanceStatistics::default();
}

/// Returns a deep snapshot of summaries across all users and hosts.
pub fn global_stats() -> ErrorStats {
    lock_statistics().global.clone()
}

/// Returns a deep snapshot of per-user summaries.
pub fn user_stats() -> ScopedErrorStats {
    lock_statistics().users.clone()
}

/// Returns a deep snapshot of per-host summaries.
pub fn host_stats() -> ScopedErrorStats {
    lock_statistics().hosts.clone()
}

/// Go `initCounters` and the increment after it: one more error or warning
/// of `error_code` in the global, the user's and the host's summaries, each
/// made when it is first counted.
fn increment(error_code: u16, user: &str, host: &str, warning: bool) {
    let seen = SystemTime::now();
    let mut guard = lock_statistics();
    let statistics = &mut *guard;
    let users = scoped_stats(&mut statistics.users, user);
    let hosts = scoped_stats(&mut statistics.hosts, host);
    for stats in [&mut statistics.global, users, hosts] {
        let summary = stats.entry(error_code).or_insert_with(|| ErrorSummary::first_seen(seen));
        let count = if warning { &mut summary.warning_count } else { &mut summary.error_count };
        *count = count.wrapping_add(1);
        summary.last_seen = Some(seen);
    }
}

/// The statistics of one user or host, which has them already after its
/// first error or warning.
fn scoped_stats<'a>(stats: &'a mut ScopedErrorStats, name: &str) -> &'a mut ErrorStats {
    if !stats.contains_key(name) {
        stats.insert(name.to_owned(), ErrorStats::default());
    }
    stats.get_mut(name).expect("inserted above")
}

/// Increments global, user, and host error statistics for `error_code`.
pub fn increment_error(error_code: u16, user: &str, host: &str) {
    increment(error_code, user, host, false);
}

/// Increments global, user, and host warning statistics for `error_code`.
pub fn increment_warning(error_code: u16, user: &str, host: &str) {
    increment(error_code, user, host, true);
}
