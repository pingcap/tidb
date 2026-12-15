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

//! Go's block profile (`runtime.SetBlockProfileRate`): how long goroutines
//! stayed suspended, by the call site that waited. Off unless
//! `TIDB_GOROUTINE_BLOCK_PROFILE` is set; sysmon then prints the sites that
//! waited longest every ten seconds and resets the counts.

use std::collections::HashMap;
use std::panic::Location;
use std::sync::{Mutex, OnceLock};

fn enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var_os("TIDB_GOROUTINE_BLOCK_PROFILE").is_some())
}

/// Suspended waits by site: count and nanoseconds.
fn sites() -> &'static Mutex<HashMap<usize, (&'static Location<'static>, u64, u64)>> {
    static SITES: OnceLock<Mutex<HashMap<usize, (&'static Location<'static>, u64, u64)>>> = OnceLock::new();
    SITES.get_or_init(Mutex::default)
}

/// One suspended wait that started at [`crate::proc::nanotime`] `started`.
pub(crate) fn record(site: &'static Location<'static>, started: u64) {
    if !enabled() {
        return;
    }
    let waited = crate::proc::nanotime().saturating_sub(started);
    let mut sites = sites().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let entry = sites.entry(std::ptr::from_ref(site) as usize).or_insert((site, 0, 0));
    entry.1 += 1;
    entry.2 += waited;
}

/// Whether waits are being recorded.
pub(crate) fn on() -> bool {
    enabled()
}

/// Prints the longest-waiting sites (sysmon, every ten seconds).
pub(crate) fn dump() {
    if !enabled() {
        return;
    }
    let mut taken: Vec<_> = std::mem::take(&mut *sites().lock().unwrap_or_else(std::sync::PoisonError::into_inner))
        .into_values()
        .collect();
    taken.sort_by_key(|(_, _, ns)| std::cmp::Reverse(*ns));
    for (site, count, ns) in taken.into_iter().take(20) {
        eprintln!("goroutine-block {}:{} waits={count} total_ms={} avg_us={}", site.file(), site.line(), ns / 1_000_000, ns / 1000 / count.max(1));
    }
    eprintln!("goroutine-block ----");
}
