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

//! What the statement gives every coprocessor and MPP request its readers
//! send: Go `distsqlctx.DistSQLContext`, with the few fields Go's readers
//! copy from the session beside it.

use std::sync::Arc;

use tidb_datatype::{Datum, FieldType, SessionTimeZone};

use crate::DistSQLContext;

/// One column a remote scan must return, in the order the caller wants it.
#[derive(Clone, Debug, PartialEq)]
pub struct PushdownScanColumn {
    /// The table column's stable id, or `model.ExtraHandleID` for the
    /// synthetic handle column of a table whose handle is no column of its
    /// own.
    pub id: i64,
    /// The column's declared type, which decides how its bytes decode.
    pub field_type: FieldType,
    /// Whether the row handle *is* this column's value, so the backend reads
    /// it from the record key rather than from the row value (Go's
    /// `ColumnInfo.PkHandle`).
    pub is_handle: bool,
    /// Go `ColumnInfo.OriginDefaultValue` as the datum a row written before
    /// this column existed reads back — carried so the coprocessor's
    /// `ColumnInfo.default_val` names it (Go `util.ColumnToProto`), because
    /// only the region sees which rows lack the column's bytes.
    pub origin_default: Option<Datum>,
}

/// The statement's side of every request its readers send. A reader builds it
/// once when it opens and lends it to each request
/// (`RequestBuilder::set_from_session_vars` reads `request`); nothing of it
/// is copied into a second form on the way.
#[derive(Clone, Debug)]
pub struct PushdownStatementContext {
    /// What Go `RequestBuilder.SetFromSessionVars(dctx)` reads.
    pub request: DistSQLContext,
    /// Go `WithSQLKvExecCounterInterceptor(ctx, dctx.KvExecCounter)`: the
    /// statement's interceptor, shared with point readers.
    pub rpc_interceptor: tidb_kv::RpcInterceptorOption,
    /// Go's statement ctx values every DistSQL request carries: its
    /// `RUDetails` (`util.RUDetailsCtxKey`) and, through `SetFromSessionVars`,
    /// `StmtCtx.GetResourceGroupTagger`.
    pub kv_context: Option<tidb_kv::StatementKvContextCell>,
    /// Shared statement quota and SQL killer for remote response ownership.
    pub memory: tidb_variable::mem_quota::StatementMemory,
    /// Go's TryCopLiteWorker permits only one inline reader per statement.
    pub cop_lite_worker: Arc<std::sync::atomic::AtomicBool>,
    /// Go `DistSQLContext.KVVars`.
    pub kv_vars: tidb_kv::KvVars,
    /// Go `DistSQLContext.EnabledRateLimitAction`.
    pub enabled_rate_limit_action: bool,
    /// Go `DistSQLContext.Location` (`StmtCtx.TimeZone()`): key ranges and
    /// default-encoded responses are in it.
    pub time_zone: SessionTimeZone,
    /// Go `SessionVars.Location()`, the zone the region evaluates the request
    /// in (`ConstructDAGReq`'s `timeutil.Zone`).
    pub location: SessionTimeZone,
    /// Go `StatementContext.PushDownFlags()`.
    pub push_down_flags: u64,
    /// Go `SessionVars.DivPrecisionIncrement`, copied to every DAG request's
    /// `DivPrecisionIncrement` when it differs from the default.
    pub div_precision_increment: u32,
    /// Go `DistSQLContext.MaxKeysRead`/`MaxKeysReadCounter`: the statement's
    /// `tidb_max_keys_read` budget and the counter `tidb_keys_examined` sums.
    pub keys_read: tidb_kv::keys_read::KeysReadBudget,
    /// Go `selectResult`'s `ctx.ExecDetails`/`RuntimeStatsColl`: where each
    /// response's `CopRuntimeStats` goes; `None` when the statement does not
    /// collect execution info.
    pub cop_response_sink: Option<Arc<dyn crate::select_response::CopResponseSink>>,
    /// Go `readReplicaScope` of the statement's readers.
    pub read_replica_scope: String,
    /// Go `isStaleness` of the statement's readers; not inferred from the
    /// request timestamp.
    pub is_staleness: bool,
    /// Go `DistSQLContext.ReplicaClosestReadThreshold`.
    pub closest_read_threshold: i64,
    /// One query identity and allocation state for every MPP gather in this statement.
    pub mpp_query_info: Arc<tidb_kv::mpp_query::MppQueryInfo>,
    /// Domain/server-info ID, never the operating system process ID.
    pub mpp_server_id: u64,
    /// Validated session compute placement policy.
    pub tiflash_compute_dispatch_policy: String,
    /// Go AllowFallbackToTiKV[TiFlash], retained for safe MPP recovery.
    pub allow_tiflash_fallback: bool,
    /// Go `SessionVars.TiFlashFineGrainedShuffleBatchSize`, which a pushed
    /// hash aggregation's executor carries (`PhysicalHashAgg.ToPB`).
    pub tiflash_fine_grained_shuffle_batch_size: u64,
}

/// Session policy consumed by Go's DistSQL request builder and read adjuster.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoprocessorReadPolicy {
    /// Minimum estimated response bytes per region for closest-adaptive reads.
    pub closest_read_threshold: i64,
    /// Go duration converted to nanoseconds; converted only when a TiKV task is built.
    pub busy_threshold_ns: i64,
    /// Session `tikv_client_read_timeout`, in milliseconds; zero uses the client default.
    pub read_timeout_ms: u64,
}

impl Default for CoprocessorReadPolicy {
    fn default() -> Self {
        Self {
            closest_read_threshold: tidb_vardef::defaults::DEF_ADAPTIVE_CLOSEST_READ_THRESHOLD,
            busy_threshold_ns: 1_000_000_000,
            read_timeout_ms: 0,
        }
    }
}
