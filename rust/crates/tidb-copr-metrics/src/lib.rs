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

//! Go `pkg/store/copr/metrics`: the coprocessor cache's counters.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::sync::LazyLock;
use tikv_client::metrics::ShardedCounter;

/// Go `CoprCacheCounterEvict`, `CoprCacheCounterHit` and
/// `CoprCacheCounterMiss`.
struct CoprCacheCounters {
    evict: ShardedCounter,
    hit: ShardedCounter,
    miss: ShardedCounter,
}

/// Go `InitMetricsVars`.
static COUNTERS: LazyLock<CoprCacheCounters> = LazyLock::new(|| {
    let of = |label| tidb_metrics::distsql::COPR_CACHE.with_label_values(&[label]);
    CoprCacheCounters { evict: of("evict"), hit: of("hit"), miss: of("miss") }
});

/// Counts a coprocessor cache eviction.
pub fn record_evict() {
    COUNTERS.evict.inc();
}

/// Counts a coprocessor cache hit.
pub fn record_hit() {
    COUNTERS.hit.inc();
}

/// Counts a coprocessor cache miss.
pub fn record_miss() {
    COUNTERS.miss.inc();
}
