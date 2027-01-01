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

//! Go `pkg/domain/infosync`: the PD-facing label, resource-manager, affinity
//! and TiFlash replica clients.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;
pub mod infosync_errors;
pub mod info_syncer;
pub mod pd_http;
pub mod prometheus_addr;
pub mod schedule_manager;
pub mod label_manager;
pub mod placement_manager;
pub mod region;
pub mod min_start_ts;
pub mod resource_manager_client;
pub mod label_delivery;
pub mod pd_affinity_client;
mod affinity_keyspace;
pub mod tiflash_manager;
pub mod tiflash_keyspace;

/// Go `CheckAffinityTableGroupSupported`: `ErrAffinityTableGroupUnavailable`
/// unless every TiDB node advertises support for affinity table groups.
///
/// # Errors
///
/// That error; errors of reading the server info are returned as they are, so
/// that callers can retry them.
pub fn check_affinity_table_group_supported() -> Result<(), tidb_terror::MysqlError> {
    let unavailable = |reason: &str| {
        tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_AFFINITY_TABLE_GROUP_UNAVAILABLE.gen_with_stack_by_args(&[reason.into()]),
        )
    };
    let servers = tidb_domain_serverinfo::serverinfo_syncer::get_all_server_info_global()
        .map_err(tidb_terror::MysqlError::unknown)?;
    if servers.is_empty() {
        return Err(unavailable("cannot determine whether all TiDB nodes support them"));
    }
    if servers.values().any(|server| !server.static_info.affinity_table_group) {
        return Err(unavailable("some TiDB nodes do not support them"));
    }
    Ok(())
}
