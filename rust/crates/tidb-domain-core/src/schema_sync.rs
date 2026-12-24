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

//! The node's session-facing half of the schema-version ack loop. The loop
//! itself (Go `issyncer`'s `MDLCheckLoop` and the pin registry it consults)
//! lives in `tidb-ddl`; [`ConnectionMdlSink`] is the piece that needs the
//! session, so it stays beside the connection layer.

use std::sync::Arc;

use tidb_ddl::schema_sync::*;

/// The session-facing half of the registry: one connection's recorder,
/// handed to the driver session as its [`MdlRelatedTableSink`].
///
/// Recording lands only while the connection holds a pin (a live statement
/// or an open transaction) -- `record_table_use` is a no-op for an idle
/// connection, exactly as Go's map lives on the `TransactionContext` and a
/// session without one blocks nothing.
#[derive(Debug)]
pub struct ConnectionMdlSink {
    /// The connection's own pin slot, taken once: its records lock only it.
    slot: Arc<tidb_ddl::schema_sync::ConnPinSlot>,
}

impl ConnectionMdlSink {
    /// Binds one connection's recorder to the node's registry.
    #[must_use]
    pub fn new(registry: Arc<SchemaPinRegistry>, connection_id: u64) -> Self {
        Self {
            slot: registry.connection(connection_id),
        }
    }
}

impl MdlRelatedTableSink for ConnectionMdlSink {
    fn record_table(&self, table_id: i64, version: i64) {
        self.slot.record_table_use(table_id, version);
    }

    fn related_table(&self, table_id: i64) -> Option<i64> {
        self.slot.table_use(table_id)
    }

    fn reserve_table(&self, table_id: i64) -> Option<i64> {
        self.slot.reserve_table_use(table_id)
    }

    fn forget_table(&self, table_id: i64) {
        self.slot.forget_table_use(table_id);
    }

    fn record_skipped(&self, table_id: i64, read_only: bool) {
        self.slot.record_skipped_mdl(table_id, read_only);
    }

    fn record_unresolved(&self) {
        // Go's related-table map contains only concrete table IDs. View
        // dependencies are expanded by the session before this callback;
        // an actually unresolved name does not add a synthetic all-table
        // dependency.
    }
}

/// The node-side sink for Go's `GetRelatedTableForMDL` map: which stored
/// tables this session's live statement or transaction has bound, and at
/// which cluster schema version each was FIRST bound.
///
/// Go records into the transaction context and the session manager reads it
/// (`RemoveLockDDLJobs`); here the record crosses a crate boundary, so it is
/// a trait the node implements over its pin registry.
pub trait MdlRelatedTableSink: Send + Sync {
    /// One stored table, bound at `version`; first use wins.
    fn record_table(&self, table_id: i64, version: i64);
    /// Go `GetRelatedTableForMDL().Load(tableID)`: the version the table was
    /// first bound at, if it is already in the map.
    fn related_table(&self, _table_id: i64) -> Option<i64> {
        None
    }
    /// [`Self::related_table`], storing 0 for a table not in the map yet:
    /// it blocks every DDL until [`Self::record_table`] stores the version.
    fn reserve_table(&self, table_id: i64) -> Option<i64> {
        self.related_table(table_id)
    }
    /// Go `GetRelatedTableForMDL().Delete(tableID)`.
    fn forget_table(&self, _table_id: i64) {}
    /// A referenced name resolved to no concrete storage table (for example an
    /// unknown name or a virtual object); the gate may conservatively retain
    /// the unresolved marker.
    fn record_unresolved(&self);
    /// Go `SessionVars.RecordSkippedMDL` (fd418040e3b): the statement skipped
    /// MDL on `table_id`, which the commit then validates by schema delta.
    fn record_skipped(&self, _table_id: i64, _read_only: bool) {}
}
