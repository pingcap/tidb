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

//! The global allocator of every TiDB Rust binary and test binary: jemalloc,
//! as production TiKV ships. Go's runtime owns its allocator; the statement
//! path here is allocation-heavy, and the system allocator was about twice
//! as slow on it (a 50k-row INSERT ... SELECT: 915 ms on macOS malloc, 510 ms
//! on jemalloc, 480 ms in Go master's testkit).
//!
//! A `#[global_allocator]` reaches only the binaries that link its crate, so
//! each binary and test target names this one: `use tidb_jemalloc as _;`
//! (library roots under `#[cfg(test)]`).

#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
