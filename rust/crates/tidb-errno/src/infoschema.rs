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
use tidb_goruntime::sync::Mutex;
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

/// The counters of each keyspace a server serves; a server of one keyspace
/// has Go's one set, under the empty name.
fn with_statistics<R>(keyspace: &str, run: impl FnOnce(&mut InstanceStatistics) -> R) -> R {
    static STATS: OnceLock<Mutex<HashMap<String, InstanceStatistics>>> = OnceLock::new();
    let mut all = STATS
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    match all.get_mut(keyspace) {
        Some(statistics) => run(statistics),
        None => run(all.entry(keyspace.to_owned()).or_default()),
    }
}

/// Resets errors and warnings across global, user, and host summaries.
pub fn flush_stats() {
    flush_stats_in("");
}

/// [`flush_stats`] of one keyspace.
pub fn flush_stats_in(keyspace: &str) {
    with_statistics(keyspace, |statistics| *statistics = InstanceStatistics::default());
}

/// Returns a deep snapshot of summaries across all users and hosts.
pub fn global_stats(keyspace: &str) -> ErrorStats {
    with_statistics(keyspace, |statistics| statistics.global.clone())
}

/// Returns a deep snapshot of per-user summaries.
pub fn user_stats(keyspace: &str) -> ScopedErrorStats {
    with_statistics(keyspace, |statistics| statistics.users.clone())
}

/// Returns a deep snapshot of per-host summaries.
pub fn host_stats(keyspace: &str) -> ScopedErrorStats {
    with_statistics(keyspace, |statistics| statistics.hosts.clone())
}

/// The statistics of one user or host, which has them already after its
/// first error or warning.
fn scoped_stats<'a>(stats: &'a mut ScopedErrorStats, name: &str) -> &'a mut ErrorStats {
    if !stats.contains_key(name) {
        stats.insert(name.to_owned(), ErrorStats::default());
    }
    stats.get_mut(name).expect("inserted above")
}

fn increment(keyspace: &str, error_code: u16, user: &str, host: &str, warning: bool) {
    let seen = SystemTime::now();
    with_statistics(keyspace, |statistics| {
        let users = scoped_stats(&mut statistics.users, user);
        let hosts = scoped_stats(&mut statistics.hosts, host);
        for summaries in [&mut statistics.global, users, hosts] {
            let summary = summaries.entry(error_code).or_insert_with(|| ErrorSummary::first_seen(seen));
            let count = if warning { &mut summary.warning_count } else { &mut summary.error_count };
            *count = count.wrapping_add(1);
            summary.last_seen = Some(seen);
        }
    });
}

/// Increments global, user, and host error statistics for `error_code`.
pub fn increment_error(error_code: u16, user: &str, host: &str) {
    increment("", error_code, user, host, false);
}

/// Increments global, user, and host warning statistics for `error_code`.
pub fn increment_warning(error_code: u16, user: &str, host: &str) {
    increment("", error_code, user, host, true);
}

/// [`increment_error`] of a client of `keyspace`.
pub fn increment_error_in(keyspace: &str, error_code: u16, user: &str, host: &str) {
    increment(keyspace, error_code, user, host, false);
}

/// [`increment_warning`] of a client of `keyspace`.
pub fn increment_warning_in(keyspace: &str, error_code: u16, user: &str, host: &str) {
    increment(keyspace, error_code, user, host, true);
}
