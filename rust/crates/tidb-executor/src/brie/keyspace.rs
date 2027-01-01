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

//! The BRIE jobs and node of each keyspace runtime
//! (`rust/docs/design/2026-11-24-multi-keyspace-server.md`, §6.10).
//!
//! Go has one job queue and one store in the process. On a multi-keyspace
//! node every runtime has its own: a keyspace lists, shows and cancels only
//! its own jobs, waits only for its own running one, and a job reads and
//! writes its keyspace's store.

use std::sync::Arc;

use tidb_vardef::runtime_slot::{Bound, RuntimeSlot};
use tidb_vardef::VardefSnapshot;

use super::{brie_node, BRIEExec, BrieNode, BrieQueue, GLOBAL_BRIE_QUEUE};
use crate::DriverError;

/// What a keyspace runtime's BRIE statements use.
pub struct KeyspaceBrie {
    keyspace: String,
    node: Arc<dyn BrieNode>,
    queue: Arc<BrieQueue>,
}

static KEYSPACES: RuntimeSlot<KeyspaceBrie> = RuntimeSlot::new();

/// Gives the runtime of `keyspace`, whose snapshot is `scope`, its own job
/// queue and `node`. A job that runs when the runtime retires keeps both.
///
/// # Errors
/// The runtime has them already.
pub fn bind_keyspace_brie(
    scope: Arc<VardefSnapshot>,
    keyspace: &str,
    node: Arc<dyn BrieNode>,
) -> Result<Bound<KeyspaceBrie>, String> {
    let queue = Arc::new(BrieQueue::new());
    KEYSPACES.bind(scope, Arc::new(KeyspaceBrie { keyspace: keyspace.to_owned(), node, queue }))
}

/// The queue and the node of the statement that runs on this thread.
pub(crate) struct StatementBrie {
    pub(crate) queue: Arc<BrieQueue>,
    keyspace: Option<Arc<KeyspaceBrie>>,
}

impl StatementBrie {
    /// # Errors
    /// The node serves several keyspaces, and this thread works for none of
    /// them.
    pub(crate) fn current() -> Result<Self, DriverError> {
        if !tidb_keyspace::is_multi_keyspace_mode() {
            return Ok(Self { queue: Arc::clone(&GLOBAL_BRIE_QUEUE), keyspace: None });
        }
        let keyspace = KEYSPACES
            .current()
            .ok_or_else(|| DriverError::unsupported("BACKUP and RESTORE have no keyspace runtime here"))?;
        Ok(Self { queue: Arc::clone(&keyspace.queue), keyspace: Some(keyspace) })
    }

    pub(super) fn node(&self) -> Result<Arc<dyn BrieNode>, String> {
        match &self.keyspace {
            Some(keyspace) => Ok(Arc::clone(&keyspace.node)),
            None => brie_node(),
        }
    }

    /// Names the keyspace in the job's configuration, which a next-generation
    /// RESTORE requires, and has it leave alone what it shares with other
    /// keyspaces.
    pub(super) fn configure(&self, exec: &mut BRIEExec) {
        let Some(keyspace) = &self.keyspace else { return };
        if let Some(backup) = &mut exec.backup_cfg {
            backup.config.keyspace_name.clone_from(&keyspace.keyspace);
        }
        if let Some(restore) = &mut exec.restore_cfg {
            restore.config.keyspace_name.clone_from(&keyspace.keyspace);
            restore.shares_cluster = true;
        }
    }
}

/// `stmt` with an external storage its keyspace may use
/// ([`tenant_storage_url`](crate::tenant_storage::tenant_storage_url)).
///
/// # Errors
/// The node serves several keyspaces, and `stmt` names a storage this
/// keyspace may not use or a key file on the server's disk.
pub(crate) fn tenant_statement(
    stmt: &tidb_ast::BrieStmt,
    keyspace: &str,
) -> Result<tidb_ast::BrieStmt, DriverError> {
    use tidb_ast::BrieKind;
    let mut stmt = stmt.clone();
    let feature = match stmt.kind {
        BrieKind::Backup => "BACKUP",
        BrieKind::Restore => "RESTORE",
        BrieKind::ShowBackupMetadata => "SHOW BACKUP METADATA",
        _ => return Ok(stmt),
    };
    stmt.storage = crate::tenant_storage::tenant_storage_url(feature, &stmt.storage, keyspace)?.into_owned();
    if stmt.options.iter().any(|option| option.name == "ENCRYPTION_KEY_FILE") {
        let feature = format!("{feature} with a key file on the server");
        crate::multi_keyspace::refuse_on_multi_keyspace_node(&feature)?;
    }
    Ok(stmt)
}

#[cfg(test)]
#[path = "keyspace_tests.rs"]
mod tests;
