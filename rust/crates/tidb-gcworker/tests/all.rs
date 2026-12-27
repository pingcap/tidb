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

//! The GC worker's integration tests, in one binary: it links the whole
//! session, so another one costs seconds of every build.

#![recursion_limit = "256"]

use tidb_jemalloc as _;
tidb_planner_init::link!();

mod ddl_affinity_test;
mod ddl_tests_tiflash_ddl_tiflash_test;
mod node_sessions;
