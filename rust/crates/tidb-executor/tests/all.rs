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

//! All topology-independent `tidb-executor` integration tests in one process.

// Register module-safe suites here; isolated suites remain explicit Cargo targets.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;
mod base_join_probe_source;
mod concurrent_entry_map_source;
mod cteutil_source;
mod ddl_job_queue_executor_source;
mod hash_join_v2_source;
mod hash_table_v2_source;
mod index_entry_go_bytes;
mod index_nokit_disk_full_pause_source;
mod join_row_table_source;
mod join_table_meta_source;
mod partition_exchange_global_index_source;
mod physical_expand_source;
mod row_decoder_source;
mod table_mode_transition_source;
mod tagged_ptr_source;
mod window_executor_source;
mod explain_exec_source;
mod analyze_commit_size_source;

mod analyze_panic_error_source;
mod apply_hash_agg_source;
mod brie_source;
mod cluster_config_source;
mod cluster_peer_source;
mod tikv_scan_dag_lowering_source;
mod txn_summary_source;

// Go's test binary links `planner/core`, whose `init` sets `expression.BuildSimpleExpr`.
tidb_planner_init::link!();
mod single_chunk_first_row;
