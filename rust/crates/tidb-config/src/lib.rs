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

//! Transcreation of Go `pkg/config` and its leaf packages.

#![warn(missing_docs)]

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod config_tree;
pub mod external_workload;
pub mod keyspace_observability;
pub mod store;
pub mod tiflash;
/// Go's import name of client-go's `config` package.
pub use tikv_client::config as tikvcfg;

/// Default sample-rate row count (Go `pkg/config/const.go`
/// `DefRowsForSampleRate`).
pub const DEF_ROWS_FOR_SAMPLE_RATE: i64 = 110000;
