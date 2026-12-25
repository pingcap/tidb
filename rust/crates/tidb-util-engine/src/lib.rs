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

//! Go `pkg/util/engine` (`engine.go`): which engine a store runs, by its
//! labels.
//!
//! Under the classic kernel TiFlash nodes have the label
//! `{"engine":"tiflash"}`. Under the next-gen kernel TiFlash write nodes have
//! `{"engine":"tiflash", "engine_role":"write"}` and TiFlash compute nodes
//! `{"engine":"tiflash_compute"}`.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use tidb_proto::metapb;
use tikv_client::pd_http;

/// Go `IsTiFlash`: whether the store is based on the TiFlash engine.
#[must_use]
pub fn is_tiflash(store: &metapb::Store) -> bool {
    store.labels.iter().any(|label| label.key == "engine" && matches!(&*label.value, "tiflash_compute" | "tiflash"))
}

/// Go `IsTiFlashHTTPResp`: [`is_tiflash`] of a PD HTTP response.
#[must_use]
pub fn is_tiflash_http_resp(store: &pd_http::MetaStore) -> bool {
    store.labels.iter().any(|label| label.key == "engine" && matches!(&*label.value, "tiflash_compute" | "tiflash"))
}

/// Go `IsTiFlashWriteHTTPResp`: whether the store of a PD HTTP response is a
/// TiFlash node under the classic kernel or a TiFlash write node under the
/// next-gen one, never a next-gen TiFlash compute node.
#[must_use]
pub fn is_tiflash_write_http_resp(store: &pd_http::MetaStore) -> bool {
    store.labels.iter().any(|label| label.key == "engine" && label.value == "tiflash")
}
