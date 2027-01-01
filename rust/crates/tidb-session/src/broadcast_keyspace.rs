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

//! `broadcast` on a node that serves several keyspaces
//! (`rust/docs/design/2026-11-24-multi-keyspace-server.md` §6.8).
//!
//! A `BroadcastQuery` request names no keyspace, and the status port that
//! receives it answers for the configured keyspace. Until peer requests name
//! theirs, such a node runs the statement itself, on an internal session of
//! the statement's own keyspace, and says so when other TiDB servers of the
//! keyspace did not get it.

use tidb_driver_error::DriverError;
use tidb_terror::MysqlError;

use crate::domain::cluster_session_node::DomainSessionSettings as _;
use crate::Session;

impl Session {
    /// Runs `sql`, one of the statements Go broadcasts, on this node in the
    /// session's keyspace: Go `pbToBroadcastQuery` without the request.
    ///
    /// # Errors
    ///
    /// The statement's own, in the words a coprocessor answer carries; or
    /// the session has no domain to run it in.
    pub(crate) fn broadcast_in_keyspace(&self, sql: &str) -> Result<(), DriverError> {
        let domain = self
            .domain_services()
            .and_then(|services| services.domain.upgrade())
            .ok_or_else(|| DriverError::unsupported("a broadcast statement needs the keyspace's domain"))?;
        domain
            .broadcast_query_runner()(sql)
            .map_err(|error| DriverError::Mysql(MysqlError::sql_error(1105, format!("other error: {error}"))))
    }

    /// How many other TiDB servers serve the session's keyspace, which a
    /// broadcast on a multi-keyspace node does not reach.
    pub(crate) fn servers_a_broadcast_misses(&self) -> usize {
        let viewer = self.viewer_state();
        let Some(syncer) = viewer.server_info_syncer.filter(|_| viewer.keyspace.is_some()) else {
            return 0;
        };
        let own = syncer.get_local_server_info().static_info.id;
        syncer.get_all_server_info().map_or(0, |servers| {
            servers
                .values()
                .filter(|server| server.static_info.id != own && !server.static_info.is_disable_rpc())
                .count()
        })
    }
}
