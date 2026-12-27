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

//! The node's requests to one TiFlash store, which Go's executors send
//! through `tikvStore.GetTiKVClient().SendRequest`.

use std::time::Duration;

use tikv_client::proto::kvrpcpb::{CompactRequest, CompactResponse};

/// What Go refuses `ALTER TABLE ... COMPACT` with on any other store.
pub const COMPACT_NEEDS_TIKV: &str = "compact tiflash replica can only run with tikv compatible storage";

/// The client of the cluster's TiFlash stores, each named by its address.
pub trait TiFlashClient: Send + Sync {
    /// Go `TiFlashSystemTableRetriever`'s `tikvrpc.CmdGetTiFlashSystemTable`
    /// (`information_schema.TIFLASH_TABLES` / `TIFLASH_SEGMENTS` /
    /// `TIFLASH_INDEXES`): sends a
    /// `kvrpcpb.TiFlashSystemTableRequest{Sql: sql}` to the TiFlash
    /// store at `address` and returns the response's `Data` (TiFlash's JSON
    /// result).
    fn get_tiflash_system_table(&self, address: &str, sql: &str, timeout: Duration) -> Result<Vec<u8>, String>;

    /// Go `CompactTableTiFlashExec`'s `tikvrpc.CmdCompact` (`StoreTp:
    /// tikvrpc.TiFlash`), sent under `ctx`.
    ///
    /// # Errors
    ///
    /// The send's failure, or that `ctx` ended.
    fn compact(
        &self,
        ctx: &tidb_gocontext::Context,
        address: &str,
        request: CompactRequest,
        timeout: Duration,
    ) -> Result<CompactResponse, tikv_client::Error>;

    /// Go `sctx.GetStore().GetCodec().GetKeyspaceID()`.
    fn keyspace_id(&self) -> u32;
}
