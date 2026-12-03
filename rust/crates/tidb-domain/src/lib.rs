// Copyright 2025 PingCAP, Inc.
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

//! Domain services and helpers used by the Rust server and session owners.
//!
//! This crate is not complete Go `pkg/domain` parity; the structural findings
//! register (`rust/docs/parity/current-audit/structural-findings.md`) lists
//! its open integration and lifecycle gaps.
//!
//! Live configuration hooks belong to the session/server owners. The unused
//! `DomainSysVarEnv` facade was retired. [`sysvar_cache`] retains shared cache
//! behavior. [`topn_slow_query`] retains Go's heap, expiry and FIFO contracts;
//! integrating them with the live session slow-query recorder remains open.
//! Preserve the original Go cases alongside these retained algorithms.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod domain_errors;
pub mod cluster_discovery;
pub mod cluster_topology;
pub mod extract;
pub mod optimize_trace;
pub mod plan_replayer;
pub mod ru_stats;
pub mod schema_checker;
pub mod server_id;
pub mod sysvar_cache;
pub mod global_sysvars;
pub mod topn_slow_query;

#[cfg(test)]
mod cloud_storage_tests;
