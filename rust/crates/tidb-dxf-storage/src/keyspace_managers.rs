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
//! The task managers of each keyspace runtime of a multi-keyspace node
//! (`rust/docs/design/2026-11-24-multi-keyspace-server.md`, §6.10).
//!
//! Go has one pair of them in the process: the manager over the instance's
//! own storage and the one that reaches the DXF service in the SYSTEM
//! keyspace. Here each runtime has its pair, and the lookups answer the pair
//! of the keyspace the calling statement or DDL step works for.

use std::sync::Arc;

use tidb_vardef::VardefSnapshot;
use tidb_vardef::runtime_slot::{Bound, RuntimeSlot};

use super::{Result, StorageError, TaskManager};

struct Managers {
    own: Arc<TaskManager>,
    service: Arc<TaskManager>,
}

static MANAGERS: RuntimeSlot<Managers> = RuntimeSlot::new();

/// A runtime's hold on its task managers.
pub struct KeyspaceManagers {
    _bound: Bound<Managers>,
}

impl KeyspaceManagers {
    /// Gives the runtime of `scope` its managers: `own` over its keyspace's
    /// storage, and `service` over the SYSTEM keyspace's.
    ///
    /// # Errors
    /// The runtime has its managers already.
    pub fn bind(scope: Arc<VardefSnapshot>, own: Arc<TaskManager>, service: Arc<TaskManager>) -> Result<Self> {
        let bound = MANAGERS
            .bind(scope, Arc::new(Managers { own, service }))
            .map_err(|error| StorageError::Other(format!("DXF task managers: {error}")))?;
        Ok(Self { _bound: bound })
    }
}

fn current() -> Result<Arc<Managers>> {
    MANAGERS
        .current()
        .ok_or_else(|| StorageError::Other("no open keyspace is known for this DXF call".to_owned()))
}

/// Go `GetTaskManager` for the calling keyspace.
pub(super) fn own() -> Result<Arc<TaskManager>> {
    Ok(Arc::clone(&current()?.own))
}

/// Go `GetDXFSvcTaskMgr` for the calling keyspace.
pub(super) fn service() -> Result<Arc<TaskManager>> {
    Ok(Arc::clone(&current()?.service))
}
