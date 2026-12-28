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

//! BR's key-range algebra: the interval maps, range trees, and prefix rewrites
//! that backup and restore reason about key space with.
//!
//! Three Go packages map here, each as one Rust module:
//!
//! | Rust module | Go package |
//! | --- | --- |
//! | [`spans`] | `br/pkg/streamhelper/spans` |
//! | [`rtree`] | `br/pkg/rtree` |
//! | [`restore_utils`] | `br/pkg/restore/utils` |
//!
//! Every production symbol of each Go package is present, and every Go test
//! function is ported; the two Go benchmark sets and the one Go fuzz target
//! are accounted for at their own definition sites (`BenchmarkRangeTreeUpdate`
//! and `BenchmarkMergeRanges*` as executable workload cases run explicitly,
//! and `FuzzMerge` as a
//! table-driven test over its `f.Add` seed corpus).
//!
//! They are one crate because they are one subject and they depend on each
//! other in exactly that order: `restore_utils` rewrites the [`rtree::Range`]s
//! that a backup produced, and `spans` is the same interval reasoning applied
//! to log backup's resolved timestamps.
//!
//! # Dependencies and boundaries
//!
//! Direct dependencies are workspace crates (`tidb-codec`, `tidb-model`,
//! `tidb-proto`, `tidb-util`). Go's `github.com/google/btree` maps onto
//! [`std::collections::BTreeMap`] throughout. The helpers are not integrated
//! into physical BRIE execution; source test mappings do not certify that path.
//!
//! [`task::show`] and [`metautil`] serve local SQL metadata inspection (V1/V2,
//! including encrypted schema indexes). `metautil` also writes Go V1/V2 archives
//! and loads restore schemas, data-file indexes, DDLs and statistics payloads.
//! These metadata paths are not yet connected to physical task execution.
//! The task configuration modules
//! contain the SQL builder's fields, not the complete CLI task packages or
//! their physical backup/restore runners.
//!
//! Go's `pkg/tablecodec` import is served by `tidb-codec`'s `table_key` and
//! `row_index` modules, which is where this workspace put the table-key framing
//! (`tidb-tablecodec` itself re-exports `table_key` from there); depending on
//! `tidb-codec` directly avoids reaching for the same functions through two
//! different crate paths.
//!
//! Each module header names the boundaries it declares. In summary:
//!
//! - kvproto `backup.File` and `import_sstpb.RewriteRule` share the complete
//!   generated contracts through `tidb-proto`. Restore ranges carry `Arc<File>`
//!   so merging and cloning containers retain the original file metadata.
//!   [`rtree::Range`] and the metadata sink use that same concrete owner.
//!   Missing-range APIs return generated `kvrpcpb.KeyRange`; Go's separate
//!   local algebra type remains [`rtree::KeyRange`].
//! - The range-tree call boundary remains the [`rtree::MetaWriter`] trait
//!   and flat [`rtree::ChecksumStats`]. The concrete metadata reader/writer
//!   lives in [`metautil`]; physical runner integration remains absent.
//! - `br/pkg/logutil` and `go.uber.org/zap` carry no semantics; the two
//!   renderings that tests assert on are reproduced directly
//!   ([`rtree::zap_ranges`], [`spans::stringify_range`]).
//! - `pkg/kv`'s `KeyRange` is taken from `tidb-util`'s already-landed
//!   `br/pkg/utils/key.go` port rather than by depending upward on
//!   `tidb-kv`, which would invert the layering for a two-field struct.
//! - `client-go`'s API-V2 keyspace codec is a four-byte prefix split, done
//!   inline in [`rtree`].
//! - `br/pkg/errors`' normalized sentinels become
//!   [`restore_utils::RestoreErrorKind`] and [`rtree::RtreeError`].

#![recursion_limit = "256"]

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub use tidb_cdcutil::keyspace_etcd;

pub mod backup;
pub mod checkpoint;
pub mod checksum;
pub mod config;
pub mod conn;
pub mod errors;
pub mod gc;
pub mod glue;
pub mod logutil;
pub mod metareader;
pub mod operation;
pub mod pdclient;
pub mod pdutil;
pub mod registry;
pub mod restore;
pub mod restore_utils;
pub mod rtree;
pub mod spans;
pub mod stream;
pub mod streamhelper;
pub mod summary;
pub mod utils;
pub mod version;

pub mod metautil;
pub mod task;
#[cfg(test)]
mod test_util;
