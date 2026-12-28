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

//! Go `pkg/executor/join`: the hash joins ([`hash_join_v1`],
//! [`hash_join_v2`]), the merge join ([`merge_join`]), the joiners, and the
//! index joins ([`index_lookup_join`], [`index_lookup_hash_join`]), which
//! reach the inner side's reader through [`index_lookup`] as Go's do through
//! the executor builder's interface.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod base_join_probe;
pub mod base_semi_join;
pub mod concurrent_map;
mod hash_join_base;
pub mod hash_join_spill_helper;
pub mod hash_join_stats;
pub mod hash_join_v1;
pub mod hash_join_v2;
pub mod hash_table_v1;
pub mod hash_table_v2;
pub mod index_lookup;
pub mod index_lookup_hash_join;
pub mod index_lookup_join;
pub mod inner_join_probe;
pub mod join_row_table;
pub mod join_stats;
pub mod join_table_meta;
pub mod joiner;
pub mod merge_join;
pub mod outer_join_probe;
pub mod row_table_builder;
pub mod tagged_ptr;
#[cfg(test)]
mod test_kit;
