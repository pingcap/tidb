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

//! Statements a multi-keyspace node refuses until their services are per
//! keyspace (`rust/docs/design/2026-11-24-multi-keyspace-server.md`, §10
//! phase 2, "unsupported operations are rejected").
//!
//! They check here first: the DDL whose effect PD keeps by bare object IDs
//! (TiFlash replicas, FLASHBACK CLUSTER's schedule limits), and the statements
//! that read or change PD's cluster-wide schedulers and affinity groups by keyspace-less
//! ranges and bare table IDs (DISTRIBUTE TABLE and its jobs, SHOW TABLE
//! DISTRIBUTIONS, SHOW AFFINITY).

use crate::DriverError;

/// `ER_NOT_SUPPORTED_YET` for `feature` on a node serving several
/// keyspaces; nothing on a single-keyspace node.
///
/// # Errors
///
/// The node serves several keyspaces.
pub fn refuse_on_multi_keyspace_node(feature: &str) -> Result<(), DriverError> {
    if !tidb_keyspace::is_multi_keyspace_mode() {
        return Ok(());
    }
    Err(DriverError::from(tidb_plannererrors::ERR_NOT_SUPPORTED_YET.gen_with_stack_by_args(&[
        format!("{feature} on a multi-keyspace node").into(),
    ])))
}

/// The PD-backed part of `ddl`, if any: the feature a multi-keyspace node
/// refuses for it (design §10 phase 2): TiFlash replicas and FLASHBACK
/// CLUSTER's schedule limits (phase 3b).
#[must_use]
pub fn pd_backed_ddl_feature(ddl: &tidb_ast::DdlStmt) -> Option<&'static str> {
    use tidb_ast::{AlterTableAction, DatabaseOption, DdlStmt};
    let database_options = |options: &[DatabaseOption]| {
        options.iter().find_map(|option| match option {
            DatabaseOption::SetTiFlashReplica { .. } => Some("SET TIFLASH REPLICA"),
            _ => None,
        })
    };
    match ddl {
        // Closes and restores PD's schedule limits for the whole cluster.
        DdlStmt::FlashbackToTimestamp(flashback) if flashback.tables.is_empty() && flashback.database_name.is_empty() => {
            Some("FLASHBACK CLUSTER")
        }
        DdlStmt::CreateDatabase { options, .. } | DdlStmt::AlterDatabase { options, .. } => database_options(options),
        DdlStmt::AlterTable(alter) => alter.actions.iter().find_map(|action| match action {
            AlterTableAction::SetTiFlashReplica { .. } => Some("SET TIFLASH REPLICA"),
            _ => None,
        }),
        _ => None,
    }
}

/// [`refuse_on_multi_keyspace_node`] for a DDL statement whose effect lives
/// in PD ([`pd_backed_ddl_feature`]).
///
/// # Errors
///
/// The node serves several keyspaces and `ddl` is PD-backed.
pub fn refuse_pd_backed_ddl(ddl: &tidb_ast::DdlStmt) -> Result<(), DriverError> {
    match pd_backed_ddl_feature(ddl) {
        Some(feature) => refuse_on_multi_keyspace_node(feature),
        None => Ok(()),
    }
}

/// The process's multi-keyspace mode, held by one test of this crate at a
/// time.
#[cfg(test)]
pub(crate) struct SharedNode(#[allow(dead_code)] tidb_goruntime::sync::MutexGuard<'static, ()>);

#[cfg(test)]
impl SharedNode {
    pub(crate) fn enter() -> Self {
        static ONE: tidb_goruntime::sync::Mutex<()> = tidb_goruntime::sync::Mutex::new(());
        let guard = ONE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        tidb_keyspace::set_multi_keyspace_mode(true);
        Self(guard)
    }
}

#[cfg(test)]
impl Drop for SharedNode {
    fn drop(&mut self) {
        tidb_keyspace::set_multi_keyspace_mode(false);
    }
}
