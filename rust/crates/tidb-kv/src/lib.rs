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

//! Go `pkg/kv`: the key/value storage seam a table reads and writes
//! through (with the store's `kv.Client` and `kv.MPPClient`), and a
//! transaction's staged writes. The coprocessor request a reader builds is
//! `pkg/distsql`'s (`tidb_distsql::remote_scan`).

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;
pub mod tikv_region_store;
pub mod lock_waits;
pub mod tiflash_system_table;
pub mod kv_errors;
pub mod key;
pub mod region_map;
pub mod mvcc_json;
pub mod storage;
pub mod store_type;
pub mod mpp_query;
pub mod staged_writes;
pub mod keys_read;
pub mod mem_buffer;
pub mod cluster_storage;

