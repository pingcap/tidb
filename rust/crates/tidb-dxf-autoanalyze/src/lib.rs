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

//! Go `pkg/dxf/autoanalyze`: runs the auto-analyze statements of the stats
//! owner as DXF tasks, one task of one subtask for each statement. The stats
//! owner waits for the task, so its limits and `KILL` still apply.
//!
//! Go's `TestAutoAnalyzeThroughDXF` and its siblings run in `tidb-session`'s
//! unistore tests, as they need a store.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

mod cross_keyspace;
mod dispatch;
mod proto;
mod scheduler;
mod task_executor;

pub use dispatch::{new_dispatcher, register, Dispatcher};
pub use proto::TaskMeta;
pub use cross_keyspace::run_cross_keyspace;
pub use task_executor::Sessions;

/// Go's test export `PlacedTasks`: the number of tasks that hold a place.
#[must_use]
pub fn placed_tasks() -> usize {
    scheduler::PLACED.len()
}
