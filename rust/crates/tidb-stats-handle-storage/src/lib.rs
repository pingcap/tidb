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

//! Go `pkg/statistics/handle/storage`: reading a table's statistics out of
//! `mysql.stats_*` (`read`), the analyze result types (`cluster_stats_load`),
//! Go's write statements on a statistics session (`save`, `update`, `gc`,
//! `stats_read_writer`) and their SQL text (`cluster_stats_write`), the
//! JSON dump (`json`) and `LoadStatsFromJSON` (`cluster_load_stats`,
//! `real_tikv_load_stats`).

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod cluster_load_stats;
pub mod cluster_stats_load;
pub mod cluster_stats_write;
pub mod gc;
pub mod json;
pub mod read;
pub mod real_tikv_load_stats;
pub mod save;
pub mod stats_read_writer;
pub mod table_size_stats;
pub mod update;

// Go's test binary links `planner/core`, whose `init` sets `expression.BuildSimpleExpr`.
#[cfg(test)]
tidb_planner_init::link!();
