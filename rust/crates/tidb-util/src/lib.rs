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

//! Go `pkg/util`'s root package (`misc`).
//! Go reaches `prefix_helper.go` from its tests only (`TestPrefixFilter`), but
//! for `RowKeyPrefixFilter`, by which a scan skips the rest of a row that is one
//! key.
//! Every `pkg/util/*` subpackage is its own crate (`tidb-memory`,
//! `tidb-logutil`, ...); Go's build tags are `tidb-build-tags`' features.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod etcd;
pub mod gogc;
pub mod misc;
pub use tidb_util_serviceurl as service_url;
pub mod split;
pub mod wait_group_wrapper;
