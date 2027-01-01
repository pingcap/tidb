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

//! The domain's pooled internal session as `pkg/ttl` reaches it through
//! `sessionctx.Context`.

use std::sync::Arc;

use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_ttl::session::Store;

use super::sessions::ClusterStatsSessionContext;

impl tidb_infoschema::LatestInfoSchema for ClusterStatsSessionContext {
    fn get_latest_info_schema(&self) -> Arc<SessionExtendedInfoSchema> {
        self.with_session(|session| Ok(session.node.domain().catalog.get_latest())).expect("a pooled system session is open")
    }
}

impl tidb_ttl::session::SessionContext for ClusterStatsSessionContext {
    fn get_store(&self) -> Store {
        self.with_session(|session| Ok(session.node.domain().region_store.clone())).ok().flatten()
    }

    /// Go `txnManager.GetTxnInfoSchema()`: the transaction's schema, and the
    /// domain's latest where none is open.
    fn get_txn_info_schema(&self) -> Arc<SessionExtendedInfoSchema> {
        self.with_session(|session| {
            if !session.session.in_transaction() {
                return Ok(session.node.domain().catalog.get_latest());
            }
            Ok(Arc::new(session.session.with_txn_info_schema(Clone::clone)?))
        })
        .expect("a pooled system session is open")
    }

    fn get_sql_executor(&self) -> &dyn tidb_sqlexec::SqlExecutor {
        &self.executor
    }

    fn sql_killer(&self) -> Arc<tidb_sqlkiller::SqlKiller> {
        Arc::clone(&self.killer)
    }
}
