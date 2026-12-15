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

//! What the executor's instance-wide memory-table readers read of this
//! session (`viewer_state`: the process registry, the viewer's privileges,
//! the node's cluster clients), and the SQL-digest text retriever -- the
//! state Go's readers take from `sctx`.
//!
//! This is distinct from the `process` module, which owns the process
//! registry and kill-target trait a server front end wires in.

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use crate::*;

impl Session {
    /// Go `newTableReaderExecutorContext`'s `getDDLOwner`: the owner's ID
    /// (`OwnerManager.GetOwnerID`), then its server info
    /// (`infosync.GetServerInfoByID`), as the server ID a request on the DDL
    /// owner names. `None` without a DDL (the in-process tier).
    fn ddl_owner_server_id(&self) -> Option<std::sync::Arc<dyn Fn() -> Result<u64, String> + Send + Sync>> {
        let owner = self.statement_handles.ddl_owner_manager().cloned()?;
        let syncer = self.server_info_syncer.clone()?;
        Some(std::sync::Arc::new(move || {
            let owner_id = owner.get_owner_id(&tidb_owner::Context::background())?;
            let info = syncer.get_server_info_by_id(&owner_id)?.static_info;
            Ok(info
                .server_id_getter
                .as_ref()
                .map_or(info.json_server_id, |get| get()))
        }))
    }

    /// The `User` column: Go reports the bare user name, while this session
    /// stores the login identity as `user@host`.
    pub(crate) fn process_list_user(&self) -> String {
        match &self.vars.login_user {
            Some(user) => user.split('@').next().unwrap_or_default().to_owned(),
            None => String::new(),
        }
    }

    /// Installs the node's process registry for a session with no process
    /// entry (see `Session::domain_process_registry`).
    pub(crate) fn set_domain_process_registry(&mut self, registry: tidb_sessmgr::ProcessRegistry) {
        self.domain_process_registry = Some(registry);
    }

    /// What the instance-wide `information_schema` tables read of this
    /// session: see [`tidb_executor::memtable_reader::ViewerState`].
    pub(crate) fn viewer_state(&self) -> tidb_executor::memtable_reader::ViewerState {
        tidb_executor::memtable_reader::ViewerState {
            has_process: self.has_process_privilege(),
            registry: self.process.as_ref().map(|guard| guard.registry().clone()),
            // Go's internal sessions have no session manager: the domain's
            // stands in (bf712cf67f6).
            domain_registry: self.vars.restricted_sql.then(|| self.domain_process_registry.clone()).flatten(),
            connection_id: self.vars.connection_id.unwrap_or(0),
            own_process_id: self.process.as_ref().map(|guard| guard.id()),
            process_user: self.process_list_user(),
            current_db: self.vars.current_db.clone(),
            status: self.server_status_2_str(),
            resource_group: self.active_resource_group.clone(),
            login_user: self.vars.login_user.clone(),
            auth_identity: self
                .current_identity()
                .map(|(user, host)| (user.to_owned(), host.to_owned())),
            scan_concurrency: self.dist_sql_scan_concurrency(),
            visibility: self.schema_visibility(),
            index_usage: std::sync::Arc::clone(&self.index_usage_collector),
            process_scoped: self.has_scoped_privilege("", "", tidb_mysql::ProcessPriv),
            restricted_sql: self.restricted_sql_executor(),
            inspection_table_cache: std::sync::Arc::clone(&self.inspection_table_cache),
            slow_query_file: self
                .vars
                .get_system(tidb_vardef::tidb_vars::TIDB_SLOW_QUERY_FILE)
                .unwrap_or_default(),
            ddl_job_history_store: self.ddl_job_history_store.clone(),
            analyze_status: self.analyze_status.clone(),
            data_lock_waits: self.data_lock_waits.clone(),
            tiflash_system_table: self.tiflash_system_table.clone(),
            cluster_topology: self.cluster_topology.clone(),
            cluster_config: self.cluster_config.clone(),
            cluster_diagnostics: self.cluster_diagnostics.clone(),
            cluster_peer: self.cluster_peer.clone(),
            server_info_syncer: self.server_info_syncer.clone(),
            config_scoped: self.has_scoped_privilege("", "", tidb_mysql::ConfigPriv),
            hides_cluster_metadata: self.sem_hides_cluster_metadata(),
            ddl_owner_server_id: self.ddl_owner_server_id(),
            keyspace: tidb_keyspace::is_multi_keyspace_mode().then(|| self.keyspace_context().name().to_owned()),
        }
    }

}

impl Session {
    /// Whether this session may inspect process-wide diagnostic state.
    pub(crate) fn has_process_privilege(&self) -> bool {
        self.privilege_checks_bypassed()
            || self.has_process_priv
            || self.privileges.as_ref().is_some_and(|registry| {
                self.current_identity().is_some_and(|(user, host)| {
                    registry.has_global_priv_with_roles(
                        user,
                        host,
                        self.active_roles(),
                        tidb_mysql::ProcessPriv,
                    )
                })
            })
            || self.vars.login_user.is_none()
    }

}
