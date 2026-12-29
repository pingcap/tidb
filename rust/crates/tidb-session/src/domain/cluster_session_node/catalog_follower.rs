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

//! The catalog a connection follows.
//!
//! A connection's tables are built once from the node's catalog, so a schema
//! that moves afterwards is picked up by rebuilding them over the same
//! storage handles -- which leaves the snapshot slot and the staged writes
//! where they are. Go does the same per statement: it resolves against the
//! latest infoschema (`GetLatestInfoSchema`) unless a transaction has pinned
//! one. The follower owns exactly what that rebuild needs, apart from the
//! session, so a statement lifecycle that holds the session can still ask it
//! to follow.

use std::sync::Arc;

use crate::txn_manager::TxnManager;
use crate::Session;

use super::{InfoCache, SkippedTable};

/// See the module documentation.
pub(super) struct CatalogFollower {
    /// The node's catalog, which this connection follows.
    catalog: Arc<InfoCache>,
    /// The schema version the session's tables were built from. A move in
    /// `catalog` past this is what makes the connection rebuild them.
    schema_version: i64,
    /// The timestamp the session's schema reads at (`schema_ts`). A V2
    /// schema's moves on every reload, with no DDL (Go loader's
    /// `CloneAndUpdateTS`); the session takes the newer one, as Go's takes
    /// `domain.InfoSchema()` for every transaction. A session kept on the
    /// old one would keep lowering the domain's recent info-schema TS
    /// (`keep_alive`), so the min-start-ts report, and GC, would stay at the
    /// last DDL while the session runs statements.
    schema_ts: u64,
    /// Tables of the cluster the connection's catalog could not include,
    /// answered by name when a statement names one. Rebuilt with the catalog.
    pub(super) skipped: Vec<SkippedTable>,
}

impl CatalogFollower {
    pub(super) fn new(
        catalog: Arc<InfoCache>,
        schema_version: i64,
        schema_ts: u64,
        skipped: Vec<SkippedTable>,
    ) -> Self {
        Self {
            catalog,
            schema_version,
            schema_ts,
            skipped,
        }
    }

    /// Rebinds the connection's tables to the node's current catalog.
    ///
    /// Not inside an open transaction: its statements read at one timestamp,
    /// and a schema that moved under them would describe rows that timestamp
    /// cannot see. Go holds the transaction's `InfoSchema` for the same reason.
    pub(super) fn rebuild_if_stale(&mut self, session: &mut Session, txn: &TxnManager) {
        if txn.explicit().is_some() || session.in_transaction() {
            return;
        }
        self.rebuild(session);
    }

    /// The unguarded rebuild: `BEGIN` calls this directly because the session
    /// already reports in-transaction by the time the transaction opens, and
    /// Go pins the LATEST schema at transaction start
    /// (`domain.GetSnapshotInfoSchema(startTS)`) -- a table committed before
    /// `BEGIN` is visible to every statement of the new transaction.
    pub(super) fn rebuild(&mut self, session: &mut Session) {
        // Go pins InfoSchema independently of Domain.StatsHandle. Statistics
        // reads already see current publications, including inside a transaction.
        if session.binds_schema_alone() || (self.catalog.latest_schema_meta_version() == self.schema_version
            && self.catalog.latest_schema_ts() == self.schema_ts)
        {
            return;
        }
        self.replace(session, &self.catalog.get_latest());
    }

    /// Go `SessionVars.SnapshotInfoschema = schema` while `SnapshotTS` is 0:
    /// the statements plan with `schema`, whatever the node's catalog does,
    /// and read the current data. `None` follows the node's catalog again.
    pub(super) fn set_snapshot_info_schema(
        &mut self,
        session: &mut Session,
        schema: Option<&tidb_infoschema::SessionExtendedInfoSchema>,
    ) {
        session.snapshot_schema = schema.map(|schema| (0, schema.clone()));
        let schema = schema.map_or_else(|| self.catalog.get_latest(), |schema| Arc::new(schema.clone()));
        self.replace(session, &schema);
    }

    fn replace(&mut self, session: &mut Session, loaded: &Arc<tidb_infoschema::SessionExtendedInfoSchema>) {
        let shared = session.shared_catalog();
        let mut catalog = shared.lock().unwrap_or_else(|poison| poison.into_inner());
        *catalog = (**loaded).clone();
        drop(catalog);
        self.schema_version = loaded.schema_meta_version();
        self.schema_ts = loaded.schema_ts();
        session.set_plan_cache_schema_version(loaded.schema_meta_version() as u64);
        session.set_info_schema(Arc::clone(loaded));
        self.skipped = loaded.skipped_tables().to_vec();
    }
}

impl crate::statement_lifecycle::CatalogFollowing for CatalogFollower {
    fn schema_version(&self) -> i64 {
        self.schema_version
    }

    fn rebuild_if_stale(&mut self, session: &mut Session, txn: &TxnManager) {
        Self::rebuild_if_stale(self, session, txn);
    }

    fn rebuild(&mut self, session: &mut Session) {
        Self::rebuild(self, session);
    }
}
