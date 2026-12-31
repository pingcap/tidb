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

//! The node's `getServerInfo`.

use std::sync::Arc;

/// Go `getServerInfo` over the node's own configuration.
///
/// Reuses the domain constructor over the canonical effective config, including
/// advertised address, lease text and labels, instead of a second projection.
pub fn get_server_info(
    config: &tidb_domain_core::node_config::NodeConfig,
) -> tidb_domain_serverinfo::serverinfo::ServerInfo {
    tidb_domain_serverinfo::serverinfo_syncer::server_info_from_config(
        &tidb_domain_serverinfo::serverinfo_syncer::new_node_id(),
        &config.global_config,
        tidb_versioninfo::TIDB_GIT_HASH,
        config
            .global_config
            .enable_global_kill
            .then(|| Arc::new(|| 1u64) as Arc<dyn Fn() -> u64 + Send + Sync>),
        // Go `NewInfoSyncer` stamps `StartTimestamp` when the server info is
        // created at startup, and `Server.Stats`' `Uptime` counts from it:
        // one process-start clock for both.
        crate::domain::real_tikv_node::server_start_unix_timestamp(),
    )
}
