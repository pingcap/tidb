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

//! The worker loop's tunables in one place. They are not an interface:
//! the defaults are the measured values, and the `TIDB_GOROUTINE_*`
//! variables exist to measure another value without a build. Read once.

use std::sync::OnceLock;

/// The tunables as the worker loop reads them (nanoseconds).
pub(super) struct Tunables {
    /// How long a worker with nothing to run spins before it parks; zero
    /// parks at once. `TIDB_GOROUTINE_IDLE_SPIN_US`.
    pub(super) idle_spin_ns: u64,
    /// How long a worker must have been out of work before it serves
    /// another worker's transport. `TIDB_GOROUTINE_IDLE_SERVE_US`.
    pub(super) idle_before_serving_ns: u64,
    /// How long a ready transport task waits for its own worker before a
    /// serving worker may take it. `TIDB_GOROUTINE_IO_STEAL_US`.
    pub(super) io_steal_after_ns: u64,
    /// How long a busy worker's sockets may go unpolled before a serving
    /// worker polls them; zero: never. `TIDB_GOROUTINE_THIEF_POLL_US`.
    pub(super) thief_poll_after_ns: u64,
    /// How often a worker that is running goroutines polls its own sockets.
    /// `TIDB_GOROUTINE_NET_SLICE_US`.
    pub(super) net_slice_ns: u64,
    /// How many runnable goroutines make a worker's transport wait for
    /// them; `usize::MAX` (the variable's 0): never.
    /// `TIDB_GOROUTINE_BATCHING_BACKLOG`.
    pub(super) batching_backlog: usize,
    /// Whether a `Priority::High` transport task runs ahead of its
    /// worker's goroutines. `TIDB_GOROUTINE_RECEIVERS_FIRST` (0 or 1).
    pub(super) receivers_first: bool,
}

impl Tunables {
    fn from_vars(var: impl Fn(&str) -> Option<String>) -> Self {
        let number = |name: &str| var(name).and_then(|value| value.trim().parse::<u64>().ok());
        let micros = |name: &str, default_ns: u64| number(name).map_or(default_ns, |us| us.saturating_mul(1000));
        Self {
            idle_spin_ns: micros("TIDB_GOROUTINE_IDLE_SPIN_US", super::IDLE_SPIN_NS),
            idle_before_serving_ns: micros("TIDB_GOROUTINE_IDLE_SERVE_US", super::IDLE_BEFORE_SERVING_NS),
            io_steal_after_ns: micros("TIDB_GOROUTINE_IO_STEAL_US", super::IO_STEAL_AFTER_NS),
            thief_poll_after_ns: micros("TIDB_GOROUTINE_THIEF_POLL_US", super::THIEF_POLL_AFTER_NS),
            net_slice_ns: micros("TIDB_GOROUTINE_NET_SLICE_US", super::RUN_SLICE_NS),
            batching_backlog: match number("TIDB_GOROUTINE_BATCHING_BACKLOG") {
                Some(0) => usize::MAX,
                Some(backlog) => usize::try_from(backlog).unwrap_or(usize::MAX),
                None => super::BATCHING_BACKLOG,
            },
            receivers_first: number("TIDB_GOROUTINE_RECEIVERS_FIRST").is_none_or(|on| on != 0),
        }
    }
}

/// The tunables in force, fixed by this first read.
pub(super) fn tunables() -> &'static Tunables {
    static TUNABLES: OnceLock<Tunables> = OnceLock::new();
    TUNABLES.get_or_init(|| Tunables::from_vars(|name| std::env::var(name).ok()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn variables_override_the_defaults() {
        let default = Tunables::from_vars(|_| None);
        assert_eq!(default.idle_spin_ns, crate::proc::IDLE_SPIN_NS);
        assert_eq!(default.batching_backlog, crate::proc::BATCHING_BACKLOG);
        assert!(default.receivers_first);
        assert!(default.idle_before_serving_ns < default.idle_spin_ns, "a worker serves before it parks");

        let set = Tunables::from_vars(|name| match name {
            "TIDB_GOROUTINE_IDLE_SPIN_US" => Some("50".to_owned()),
            "TIDB_GOROUTINE_IDLE_SERVE_US" => Some(" 5 ".to_owned()),
            "TIDB_GOROUTINE_BATCHING_BACKLOG" => Some("0".to_owned()),
            "TIDB_GOROUTINE_RECEIVERS_FIRST" => Some("0".to_owned()),
            "TIDB_GOROUTINE_NET_SLICE_US" => Some("not a number".to_owned()),
            _ => None,
        });
        assert_eq!((set.idle_spin_ns, set.idle_before_serving_ns), (50_000, 5_000));
        assert_eq!(set.batching_backlog, usize::MAX);
        assert!(!set.receivers_first);
        assert_eq!(set.net_slice_ns, default.net_slice_ns, "an unparsable value is ignored");
    }
}
