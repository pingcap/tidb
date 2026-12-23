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

//! The external storage of each keyspace runtime
//! (`rust/docs/design/2026-11-24-multi-keyspace-server.md`, §6.10): the
//! directory or cloud prefix that ends in the keyspace's own name, opened
//! by its first use.

use std::sync::Arc;

use tidb_goruntime::sync::Mutex;

use tidb_gocontext::Context;
use tidb_vardef::runtime_slot::{Bound, RuntimeSlot};
use tidb_vardef::VardefSnapshot;

use crate::{create_global_ext_storage, ExtStorage};

/// A keyspace runtime's external storage.
pub struct KeyspaceStorage {
    keyspace: String,
    storage: Mutex<Option<ExtStorage>>,
}

static KEYSPACES: RuntimeSlot<KeyspaceStorage> = RuntimeSlot::new();

/// Gives the runtime of `keyspace`, whose snapshot is `scope`, a storage of
/// its own.
///
/// # Errors
/// The runtime has one already.
pub fn bind_keyspace_storage(
    scope: Arc<VardefSnapshot>,
    keyspace: &str,
) -> Result<Bound<KeyspaceStorage>, String> {
    let storage = KeyspaceStorage { keyspace: keyspace.to_owned(), storage: Mutex::new(None) };
    KEYSPACES.bind(scope, Arc::new(storage))
}

impl KeyspaceStorage {
    fn open(&self) -> Result<ExtStorage, String> {
        let mut storage = self.storage.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(storage) = storage.as_ref() {
            return Ok(Arc::clone(storage));
        }
        let opened = create_global_ext_storage(&Context::background(), &self.keyspace)?;
        *storage = Some(Arc::clone(&opened));
        Ok(opened)
    }
}

/// The storage of the keyspace this thread works for.
pub(crate) fn current() -> Result<ExtStorage, String> {
    KEYSPACES.current().ok_or_else(|| "no keyspace runtime has an external storage here".to_owned())?.open()
}

/// The storage a download of `path` reads: the global one, and on a
/// multi-keyspace node the one that has the file, or any when none does.
/// The status port has no tenant, so the name is the ticket: it holds 128
/// random bits, and no route lists names.
///
/// # Errors
/// A storage cannot be opened or asked.
pub fn storage_for_download(path: &str) -> Result<ExtStorage, String> {
    if !tidb_keyspace::is_multi_keyspace_mode() {
        return crate::get_global_ext_storage();
    }
    let mut any = Err("no keyspace runtime has an external storage".to_owned());
    for keyspace in KEYSPACES.all() {
        let storage = keyspace.open()?;
        if storage.file_exists(&Context::background(), path).map_err(|error| error.to_string())? {
            return Ok(storage);
        }
        any = Ok(storage);
    }
    any
}
