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

//! The route an account statement takes when the accounts live in the
//! cluster, not in this process.
//!
//! This is tidb-session's `domain::cluster_session_node` `ClusterDdl` seam's twin, and
//! it exists for the same reason: a `CREATE USER` run against the node's own
//! in-memory account table would change a *read* of somebody else's state and
//! answer `OK` to a client whose account does not exist anywhere.
//!
//! # What one account statement does, as Go's executors do it
//!
//! Go's `executeCreateUser`, `GrantExec` and the other account executors take
//! a system session, run their own `mysql.*` SQL in one `BEGIN PESSIMISTIC`
//! .. `COMMIT`, then call `Domain.NotifyUpdatePrivilege`, which reloads the
//! privilege cache from the tables and tells the peers. Here:
//!
//! 1. [`ClusterAccountWriter::load_accounts`] reads the cluster's accounts,
//!    which the session's executor validates the statement against and
//!    applies its meaning to (the registry knows what `GRANT SELECT ON *.*`
//!    and `CREATE USER IF NOT EXISTS` mean);
//! 2. the executor writes the statement's own rows on a system session
//!    (`tidb_executor::user_table`, the SQL Go's executors issue);
//! 3. after the commit, [`ClusterAccountWriter::notify_update_privilege`]
//!    reloads the node's live table from the tables and announces the change
//!    on etcd.
//!
//! Nothing the node serves from is touched before the commit: a statement
//! that fails to validate or to commit leaves the live table as it was.
//!
//! `ClusterDdl`: tidb_ddl::worker::ClusterDdl

use std::sync::Arc;

use tidb_pd_client::{EtcdClient, KEY_OP_DEFAULT_RETRY_CNT, PRIVILEGE_UPDATE_KEY};
use tidb_privilege::PrivilegeRegistry;

use crate::cluster_privileges::{priv_reload_event, PrivilegeEvent};


/// This node's one route to the cluster's stored accounts.
///
/// The seam exists so the routing decision -- what a session does with an
/// account statement, and what happens when the persist fails -- is exercised
/// without a cluster. The production implementation is
/// [`RealClusterAccountWriter`].
pub trait ClusterAccountWriter: Send + Sync {
    /// The cluster's accounts as of now: what one statement validates against.
    fn load_accounts(&self) -> Result<PrivilegeRegistry, tidb_terror::MysqlError>;
    /// Go `Domain.NotifyUpdatePrivilege(users)` after a committed account
    /// statement: peers are told and the live table reloads those users.
    fn notify_update_privilege(&self, users: &[String]) -> Result<(), tidb_terror::MysqlError>;
    /// Go `NotifyUpdateAllUsersPrivilege` after FLUSH PRIVILEGES: peers are
    /// told and the live table reloads every user.
    fn notify_all_privileges_changed(&self) -> Result<(), tidb_terror::MysqlError>;
}

/// The production account writer: reads of the cluster's tables, the live
/// table's reload and the etcd announcement.
pub struct RealClusterAccountWriter {
    /// The node's LIVE account table -- the one every session, the login path
    /// and `SHOW GRANTS` already hold a clone of. Reloaded only after a
    /// commit.
    live: PrivilegeRegistry,
    /// The etcd client this node announces account changes through, so peers'
    /// privilege watches fire promptly. `None` leaves them to their reload
    /// tick; a failed announcement is a warning, never a failed statement.
    notifier: Option<Arc<EtcdClient>>,
    /// Go `Domain.ServerID`: the global server ID this node's privilege
    /// events carry (0 without one).
    server_id: Arc<dyn Fn() -> u64 + Send + Sync>,
}

impl RealClusterAccountWriter {
    /// Binds the writer to an already-connected authority and the live
    /// account table a successful change reloads.
    #[must_use]
    pub fn new(live: PrivilegeRegistry, notifier: Option<Arc<EtcdClient>>) -> Self {
        Self {
            live,
            notifier,
            server_id: Arc::new(|| 0),
        }
    }

    /// Sets the reader of the domain's server id (Go `Domain.ServerID`),
    /// read as each privilege event is sent.
    #[must_use]
    pub fn with_server_id(mut self, server_id: Arc<dyn Fn() -> u64 + Send + Sync>) -> Self {
        self.server_id = server_id;
        self
    }
}

impl ClusterAccountWriter for RealClusterAccountWriter {
    fn notify_all_privileges_changed(&self) -> Result<(), tidb_terror::MysqlError> {
        self.notify_update_privilege(&PrivilegeEvent {
            all: true,
            ..PrivilegeEvent::default()
        })
    }

    // Go loads `mysql.*` through the privilege handle's system session
    // (`LoadAll` over restricted SQL).
    fn load_accounts(&self) -> Result<PrivilegeRegistry, tidb_terror::MysqlError> {
        self.live.load_current()
    }

    fn notify_update_privilege(&self, users: &[String]) -> Result<(), tidb_terror::MysqlError> {
        self.notify_update_privilege(&PrivilegeEvent {
            user_list: users.to_vec(),
            ..PrivilegeEvent::default()
        })
    }
}

impl RealClusterAccountWriter {
    /// Go `Domain.notifyUpdatePrivilege`: the etcd announcement, stamped
    /// with this server's ID, then `privReloadEvent` on this node's handle.
    fn notify_update_privilege(&self, event: &PrivilegeEvent) -> Result<(), tidb_terror::MysqlError> {
        let event = PrivilegeEvent {
            server_id: (self.server_id)(),
            ..event.clone()
        };
        notify_privilege_update(self.notifier.as_deref(), &event);
        priv_reload_event(&self.live, &event)
    }
}

/// Announces a committed account change, downgrading every failure to a
/// warning.
///
/// Go's `Domain.notifyUpdatePrivilege` logs and carries on when the PUT fails
/// for the same reason this does: the rows are already durable, and every
/// reader's own reload interval still finds them. Only a committed change is
/// ever announced.
pub fn notify_privilege_update(notifier: Option<&EtcdClient>, event: &PrivilegeEvent) {
    let Some(notifier) = notifier else {
        return;
    };
    // Go `Domain.notifyUpdatePrivilege` is silent on success.
    let (ctx, data) = (tidb_gocontext::Context::background(), event.encode());
    let put = tidb_ddl_util::put_kv_to_etcd(
        &ctx, notifier, KEY_OP_DEFAULT_RETRY_CNT, PRIVILEGE_UPDATE_KEY, data.as_bytes(), None,
    );
    if let Err(error) = put {
        tidb_logutil::bg_logger()
            .warn("notify update privilege failed", &[tidb_logutil::zap_error(error)]);
    }
}

