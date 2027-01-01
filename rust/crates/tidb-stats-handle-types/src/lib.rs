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

//! Go `pkg/statistics/handle/types`: the values the statistics handle's
//! interfaces pass between its packages.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod analyze_jobs;
pub mod stats_cache;
pub mod stats_lock_table;

pub use stats_lock_table::StatsLockTable;

/// Go `MetaUpdate`: the counts to record for one table or partition.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MetaUpdate {
    /// Go `PhysicalID`.
    pub physical_id: i64,
    /// Go `Count`.
    pub count: i64,
    /// Go `ModifyCount`.
    pub modify_count: i64,
}

/// Go `PartitionStatisticLoadTask`: the statistics to load into one table or
/// partition.
#[derive(Clone, Copy, Debug)]
pub struct PartitionStatisticLoadTask<'a> {
    /// Go `PhysicalID`.
    pub physical_id: i64,
    /// Go `JSONTable`; `None` is a dump's `null` entry.
    pub json_table: Option<&'a tidb_stats_util::JsonTable>,
}
