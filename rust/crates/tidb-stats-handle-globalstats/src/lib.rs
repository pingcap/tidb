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

//! Go `pkg/statistics/handle/globalstats`: partition stats merged into global
//! stats.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod global_stats;

use tidb_stats::histogram::Histogram;

/// Go `uniqueGlobalNDV`: absent/empty partition histograms contribute zero;
/// current rows bound old partition NDVs retained after deletes.
#[must_use]
pub fn unique_global_ndv<'a>(
    histograms: impl IntoIterator<Item = &'a Histogram>,
    count: i64,
) -> i64 {
    histograms
        .into_iter()
        .fold(0_i64, |ndv, hist| ndv.wrapping_add(hist.ndv))
        .min(count)
}
