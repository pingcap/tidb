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

//! Go `TableReaderExecutor.buildResp` over the TiKV coprocessor: the
//! executor lowers a base-table (or index) read into a `tipb.DAGRequest`
//! (Go `builder_utils.go`'s `constructDAGReq`), encodes it into a
//! `kv.Request` with `distsql.RequestBuilder`, and sends it through the
//! store's `kv.Client` (`distsql.SelectWithRuntimeStats`), streaming the
//! response back as rows.
//!
//! [`crate::dag_request`] lowers the scan, the Selection and the cap into a
//! `DAGRequest`; `tidb-distsql` owns ranges, region
//! tasks, dispatch, retry and response decoding; the client below
//! ([`tidb_kv::Client`], Go `kv.Storage.GetClient()`) carries the encoded
//! request onto the wire.
//!
//! Every request answers from the statement's own snapshot: it carries the
//! reader's start timestamp, and a transaction's staged writes are merged above
//! the reader by its union scan.
//!
//! # What it refuses
//!
//! The scan descriptor follows Go `util.ColumnToProto`: every concrete
//! MySQL/TiDB field type carries its wire type code, declared length/scale,
//! flags, collation, and (for `ENUM`/`SET`) element names. Only an unknown or
//! unresolved type is refused. This projection gate is separate from the
//! predicate lowering's own type gate: a supported column may still leave a
//! `WHERE` expression above the scan when TiKV cannot evaluate that function.
//! A refused shape falls back to the byte-level cursor, so it is slower but
//! never changes the answer.

use std::sync::Arc;

use prost::{Message, bytes::Bytes};

use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_distsql::ExecutorKind;
use tidb_distsql::ExecutorShape;
use tidb_distsql::PagingConfig;
use tidb_distsql::QueryResultContext;
use tidb_distsql::RequestBuilder;
use tidb_distsql::RequestEnvelope;
use tidb_distsql::SelectInput;
use tidb_distsql::select_response::SelectResponseIter;
use tidb_kv::PartitionedKeyRanges;
use tidb_planner_core_operator_logicalop::tikv_scan_spec::ScanColumnInfo;

use tidb_distsql::remote_scan::{PushdownScanColumn, PushdownStatementContext};
use tidb_kv::storage::StorageError;

/// The per-process wire receipt behind `cluster-session-smoke --cop`:
/// how many rows the coprocessor actually sent over the wire for the
/// current statement, and which executors the last admitted DAG carried.
/// The smoke binary resets before a statement and prints the pair after
/// it; the RealTiKV harness greps those lines as the pushdown receipt
/// instead of trusting a claimed number.
pub mod scan_receipt {
    use std::sync::atomic::{AtomicU64, Ordering};
    use tidb_goruntime::sync::Mutex;

    static WIRE_ROWS: AtomicU64 = AtomicU64::new(0);
    static SHAPE: Mutex<String> = Mutex::new(String::new());

    /// Clears both halves for the next statement.
    pub fn reset() {
        WIRE_ROWS.store(0, Ordering::SeqCst);
        *SHAPE.lock().unwrap_or_else(|poison| poison.into_inner()) = String::new();
    }

    /// The (wire rows, DAG shape) observed since the last reset.
    #[must_use]
    pub fn snapshot() -> (u64, String) {
        (
            WIRE_ROWS.load(Ordering::SeqCst),
            SHAPE
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .clone(),
        )
    }
}

/// Go `mysql.NotNullFlag`.
const NOT_NULL_FLAG: i32 = 1;
/// Go `mysql.PriKeyFlag`.
const PRI_KEY_FLAG: i32 = 2;
/// One reader's request (Go `buildKVReq`), beside what the statement gives
/// every one of them. [`TableRead::new`] is a plain `kv.TiKV` read; a reader
/// names only what it adds.
pub(crate) struct TableRead<D = tidb_proto::tipb::DagRequest> {
    /// Go `kv.Request.StoreType`.
    pub store_type: tidb_kv::store_type::StoreType,
    /// Go `dagPB`.
    pub dag: D,
    /// Go `kv.Request.KeyRanges`, including any aligned row-count hints.
    pub key_ranges: Arc<PartitionedKeyRanges>,
    /// Go `SetPartitionIDAndRanges`.
    pub partition_id_and_ranges: Vec<tidb_kv::PartitionIdAndRanges>,
    /// Go `SetAllowBatchCop(e.batchCop)`.
    pub batch_cop: bool,
    /// Go `TableReaderExecutor.isFTS`.
    pub requires_fts: bool,
    /// Go `SetFromInfoSchema`'s `SchemaVar`.
    pub schema_version: i64,
    pub start_ts: u64,
    pub keep_order: bool,
    pub desc: bool,
    /// Go `kv.Request.Paging`: the statement's, as this reader changes it.
    pub paging: PagingConfig,
    /// Go `kv.Request.Cacheable`, on for every DAG but a pushed index
    /// lookup's.
    pub cacheable: bool,
    /// Go `newClosestReadAdjuster`'s `netDataSize`: the bytes the plan
    /// expects the read to answer.
    pub net_data_size: f64,
    /// Go `exec.RetTypes(e)`.
    pub field_types: Vec<FieldType>,
    /// Go `getPhysicalPlanIDs(e.plans)` and `e.ID()`.
    pub cop_plan_ids: Arc<[isize]>,
    pub root_plan_id: isize,
    /// Go `SetMemTracker`: the tracker the select result charges its
    /// responses to, none for a request built without one.
    pub mem_tracker: Option<Arc<tidb_memory::Tracker>>,
    /// Go `SelectResult.IntoIter`'s `intermediateFieldTypes`: the row types
    /// of each intermediate channel the DAG declares.
    pub intermediate_output_types: Vec<Vec<FieldType>>,
    /// Go `SetTiDBServerID`: the one TiDB a `kv.TiDB` read goes to.
    pub tidb_server_id: Option<u64>,
    /// Go `SetConcurrency` ahead of `SetDAGRequest`: the read's own
    /// concurrency in place of the statement's.
    pub concurrency: Option<u64>,
    /// Go `SetCoprRequestLimiter`.
    pub copr_request_limiter: Option<Arc<tidb_kv::CoprRequestLimiter>>,
}

impl<D> TableRead<D> {
    /// A `kv.TiKV` read of `key_ranges` at `start_ts`, unordered, paged as
    /// the statement pages.
    pub(crate) fn new(
        statement: &PushdownStatementContext,
        dag: D,
        key_ranges: impl Into<Arc<PartitionedKeyRanges>>,
        start_ts: u64,
        field_types: Vec<FieldType>,
    ) -> Self {
        Self {
            store_type: tidb_kv::store_type::StoreType::TiKv,
            dag,
            key_ranges: key_ranges.into(),
            partition_id_and_ranges: Vec::new(),
            batch_cop: false,
            requires_fts: false,
            schema_version: 0,
            start_ts,
            keep_order: false,
            desc: false,
            paging: statement.request.paging,
            cacheable: true,
            net_data_size: 0.0,
            field_types,
            cop_plan_ids: Arc::default(),
            root_plan_id: 0,
            mem_tracker: None,
            intermediate_output_types: Vec::new(),
            tidb_server_id: None,
            concurrency: None,
            copr_request_limiter: None,
        }
    }
}

pub(crate) struct PreparedTableReadDag {
    data: Bytes,
    envelope: RequestEnvelope,
}

impl PreparedTableReadDag {
    /// Encodes the plan shared by all key-range requests in one reader open.
    pub(crate) fn new(dag: &tidb_proto::tipb::DagRequest) -> Result<Self, String> {
        scan_result(|| {
            Ok(Self {
                data: dag.encode_to_vec().into(),
                envelope: dag_envelope(dag),
            })
        })
    }

    /// Go `dagPB.Size()`.
    pub(crate) fn len(&self) -> usize {
        self.data.len()
    }
}

pub(crate) enum TableReadDag<'a> {
    /// The DAG, encoded when attached: borrowed when every request of one
    /// reader open sends it unchanged, owned when a request rewrote it.
    Protobuf(std::borrow::Cow<'a, tidb_proto::tipb::DagRequest>),
    Prepared(&'a PreparedTableReadDag),
    /// Go `SetDAGRequestWithRowCountUpperBound`: the DAG over key ranges
    /// proven to return at most this many rows.
    WithRowCountUpperBound(Box<TableReadDag<'a>>, u64),
    PartitionLimit(Box<TableReadDag<'a>>, u64),
}

impl From<tidb_proto::tipb::DagRequest> for TableReadDag<'_> {
    fn from(dag: tidb_proto::tipb::DagRequest) -> Self {
        Self::Protobuf(std::borrow::Cow::Owned(dag))
    }
}

impl<'a> From<std::borrow::Cow<'a, tidb_proto::tipb::DagRequest>> for TableReadDag<'a> {
    fn from(dag: std::borrow::Cow<'a, tidb_proto::tipb::DagRequest>) -> Self {
        Self::Protobuf(dag)
    }
}

impl TableReadDag<'_> {
    /// Go buildKVReq calls SetPartitionKeyRanges before SetDAGRequest
    /// and caps concurrency in SetFromSessionVars. Our table reader flattens
    /// the ranges and applies session defaults first. Keep the count local
    /// to this request, since a prepared DAG can be reused after pruning.
    pub(crate) fn for_table_partitions(self, count: usize, cap: u64) -> Self {
        if count <= 1 {
            return self;
        }
        let small = match &self {
            Self::Protobuf(dag) => tidb_distsql::scan_limit_with_minimal_concurrency(dag).is_some(),
            Self::Prepared(dag) => dag.envelope.executors.len() == 2 && dag.envelope.small_limit_concurrency().is_some(),
            _ => false,
        };
        if small {
            Self::PartitionLimit(Box::new(self), (count as u64).min(cap.max(1)))
        } else {
            self
        }
    }

    /// Go `SetDAGRequestWithRowCountUpperBound` in place of `SetDAGRequest`
    /// when `bound` is set.
    pub(crate) fn with_row_count_upper_bound(self, bound: Option<u64>) -> Self {
        match bound {
            Some(bound) => Self::WithRowCountUpperBound(Box::new(self), bound),
            None => self,
        }
    }

    fn attach(self, builder: &mut RequestBuilder) {
        match self {
            Self::Protobuf(dag) => {
                builder.set_dag_request(dag_envelope(&dag), dag.encode_to_vec());
            }
            Self::Prepared(dag) => {
                builder.set_dag_request_bytes(&dag.envelope, dag.data.clone());
            }
            Self::PartitionLimit(dag, concurrency) => {
                dag.attach(builder);
                builder.set_concurrency(concurrency);
            }
            Self::WithRowCountUpperBound(dag, bound) => match *dag {
                Self::Protobuf(dag) => {
                    builder.set_dag_request_bytes_with_row_count_upper_bound(
                        &dag_envelope(&dag),
                        dag.encode_to_vec().into(),
                        bound,
                    );
                }
                Self::Prepared(dag) => {
                    builder.set_dag_request_bytes_with_row_count_upper_bound(&dag.envelope, dag.data.clone(), bound);
                }
                Self::WithRowCountUpperBound(..) | Self::PartitionLimit(..) => unreachable!("a scan has one concurrency bound"),
            },
        }
    }
}

/// Go `TableReaderExecutor.SelectResult`: `read` through `client` (a
/// `kv.TiFlash` batch request goes to `CopClient.sendBatch`).
pub(crate) fn open_table_read<'a>(
    client: &dyn tidb_kv::Client,
    statement: &PushdownStatementContext,
    read: TableRead<impl Into<TableReadDag<'a>>>,
) -> Result<SelectResponseIter, String> {
    // Go copIteratorWorker/liteCopIteratorWorker turns task panics into errors.
    scan_result(|| {
        let field_types = read.field_types;
        let intermediate_output_types = read.intermediate_output_types;
        let cop_plan_ids = read.cop_plan_ids;
        let memory_tracker = read.mem_tracker;
        let mut builder = RequestBuilder::new();
        builder
            .set_from_session_vars(&statement.request, Some(statement.keys_read.counter()))
            .set_paging_config(read.paging)
            .set_read_replica_scope(statement.read_replica_scope.as_str())
            .set_is_staleness(statement.is_staleness)
            .set_key_ranges(read.key_ranges)
            .set_start_ts(read.start_ts)
            .set_keep_order(read.keep_order)
            // Go `kv.Request.KeepOrder = false`: the copIterator answers each
            // region's response as it completes.
            .set_allow_unordered_response(!read.keep_order)
            .set_desc(read.desc)
            .set_mem_tracker(memory_tracker.clone())
            .set_copr_request_limiter(read.copr_request_limiter);
        if let Some(concurrency) = read.concurrency {
            builder.set_concurrency(concurrency);
        }
        // Go reads `builder.Request.ReplicaRead`, which an RC-check read has
        // turned to the leader.
        let adjuster = closest_read_adjuster(
            builder.replica_read(),
            read.net_data_size,
            statement.closest_read_threshold,
            tidb_config::config_tree::config::get_txn_scope_from_config,
        );
        builder.set_closest_replica_read_adjuster(adjuster);
        match read.store_type {
            tidb_kv::store_type::StoreType::TiKv => {}
            tidb_kv::store_type::StoreType::TiDb => {
                builder.set_store_type(tidb_kv::StoreType::TiDb);
                if let Some(server_id) = read.tidb_server_id {
                    builder.set_tidb_server_id(server_id);
                }
            }
            tidb_kv::store_type::StoreType::TiFlash => {
                builder
                    .set_store_type(tidb_kv::StoreType::TiFlash)
                    .set_allow_batch_cop(read.batch_cop)
                    .set_requires_fts(read.requires_fts)
                    .set_schema_version(read.schema_version)
                    .set_partition_id_and_ranges(read.partition_id_and_ranges);
            }
            tidb_kv::store_type::StoreType::Unspecified => unreachable!("a reader names its store"),
        }
        read.dag.into().attach(&mut builder);
        builder.set_cacheable(read.cacheable);
        let request = send_request(statement, &mut builder)?;
        let result = tidb_distsql::select_with_runtime_stats_over_client(
            client,
            &request,
            SelectInput { in_restricted_sql: statement.request.in_restricted_sql, ..SelectInput::default() },
            // THE SESSION'S collector, not a fresh one: `response_channel`
            // appends TiKV's warnings in Go's order into whatever it is
            // given, and a fresh collector is dropped with them inside.
            QueryResultContext::new(field_types, statement.request.warning_handler.clone())
                .with_time_zone(statement.time_zone.clone()),
            cop_plan_ids,
            read.root_plan_id,
        )
        .map_err(|error| error.to_string())?;
        Ok(result
            .into_select_iter(intermediate_output_types)
            .with_dist_sql_stats(statement.dist_sql_stats.clone())
            .with_memory_tracker(memory_tracker))
    })
}

/// Go `distsql.Select`'s `kv.ClientSendOption` and request ctx around the
/// built request.
fn send_request(
    statement: &PushdownStatementContext,
    builder: &mut RequestBuilder,
) -> Result<tidb_kv::TransportRequest, String> {
    let mut kv_context = statement
        .kv_context
        .as_ref()
        .map(tidb_kv::StatementKvContextCell::get)
        .unwrap_or_default();
    // Go `SetFromSessionVars`: `SetResourceGroupTagger(sv.StmtCtx.
    // GetResourceGroupTagger())`.
    if let Some(tagger) = &kv_context.resource_group_tagger {
        builder.set_resource_group_tagger(tagger.tag_builder());
    }
    // Go `distsql.Select`: force the CopLiteWorker to be used (0) or not (1)
    // for testing purposes.
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/distsql/TryCopLiteWorker", |val| {
        let n = val
            .as_int()
            .unwrap_or_else(|| panic!("TryCopLiteWorker: expected int, got {val:?}"));
        statement.cop_lite_worker.store(n != 0, std::sync::atomic::Ordering::SeqCst);
    });
    // Go `distsql.Select`: `if kvReq.StoreType == kv.TiFlash { ctx =
    // SetTiFlashConfVarsInContext(ctx, dctx); option.AppendWarning =
    // dctx.AppendWarning }`.
    let request = builder
        .build_transport_request(statement.memory.coprocessor_request_cancellation())
        .map_err(|error| format!("{error:?}"))?
        .with_variables(Arc::clone(&statement.kv_vars.0))
        .with_cop_lite_worker(Arc::clone(&statement.cop_lite_worker))
        .with_session_mem_tracker(Arc::clone(statement.memory.session_tracker()), statement.enabled_rate_limit_action)
        .with_rpc_interceptor(statement.rpc_interceptor.clone());
    if request.metadata().store_type != tidb_kv::StoreType::TiFlash {
        return Ok(request.with_kv_context(kv_context));
    }
    tidb_distsql::set_tiflash_conf_vars_in_context(&mut kv_context, &statement.request.tiflash_conf_vars);
    let warnings = statement.request.warning_handler.clone();
    Ok(request.with_kv_context(kv_context).with_append_warning(tidb_kv::AppendWarning(Arc::new(move |warning| {
        warnings.append_warning(warning);
    }))))
}

/// Go `RequestBuilder.SetDAGRequest`'s view of `dag`: its list executors'
/// kinds and a Limit's count (a tree-based request has none).
fn dag_envelope(dag: &tidb_proto::tipb::DagRequest) -> RequestEnvelope {
    use tidb_proto::tipb::ExecType;
    RequestEnvelope::new(
        dag.executors
            .iter()
            .map(|executor| match executor.tp() {
                ExecType::TypeTableScan => ExecutorShape::new(ExecutorKind::TableScan),
                ExecType::TypeIndexScan => ExecutorShape::new(ExecutorKind::IndexScan),
                ExecType::TypePartitionTableScan => ExecutorShape::new(ExecutorKind::PartitionTableScan),
                ExecType::TypeIndexLookUp => ExecutorShape::new(ExecutorKind::IndexLookup),
                ExecType::TypeLimit => ExecutorShape::limit(
                    executor.limit.as_ref().map_or(0, |limit| limit.limit()),
                    executor.parent_idx.map(|idx| idx as usize),
                ),
                _ => ExecutorShape::new(ExecutorKind::Other),
            })
            .collect(),
    )
}

/// Go copIteratorWorker/liteCopIteratorWorker turns task panics into errors.
fn scan_result<T>(task: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(task)).unwrap_or_else(|payload| {
        let message = payload
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| payload.downcast_ref::<&str>().copied())
            .unwrap_or("non-string panic payload");
        Err(format!("coprocessor scan panicked: {message}"))
    })
}

/// Go executor.newClosestReadAdjuster. The number of tasks is known only
/// after region splitting; paging/retries retain the resulting request.
fn closest_read_adjuster(
    mode: tidb_kv::ReplicaReadType,
    bytes: f64,
    threshold: i64,
    zone: impl FnOnce() -> String,
) -> Option<Arc<dyn tidb_kv::CoprocessorRequestAdjuster>> {
    if mode != tidb_kv::ReplicaReadType::ClosestAdaptive {
        return None;
    }
    let zone = zone();
    Some(Arc::new(
        move |request: &mut tidb_kv::Request, count: usize| {
            let per_task = bytes / count as f64;
            // Go amd64 converts non-finite/out-of-range float64 to MinInt64.
            let estimate = if !per_task.is_finite() || per_task >= 9_223_372_036_854_775_808.0 {
                i64::MIN
            } else {
                per_task as i64
            };
            if estimate >= threshold {
                request.match_store_labels.push(tidb_kv::StoreLabel {
                    key: "zone".to_owned(),
                    value: zone.clone(),
                });
                true
            } else {
                request.replica_read = tidb_kv::ReplicaReadType::Leader;
                false
            }
        },
    ))
}

pub(crate) fn select_response_error(error: tidb_copr::response_channel::ResponseChannelError) -> StorageError {
    match error {
        // Go `selectRespError`: a `tidb_max_keys_read` stop is the error TiDB
        // raises itself; any other `SelectResponse` error is
        // `ClassTiKV.Synthesize`d. The iterator's own error is returned as is.
        tidb_copr::response_channel::ResponseChannelError::SelectResponse { code, .. }
            if code == i32::from(tidb_errno::errcode::ErrMaxKeysReadExceeded) =>
        {
            StorageError::Sql(tidb_terror::MysqlError::from_terror(
                &tidb_exeerrors::ERR_MAX_KEYS_READ_EXCEEDED.gen_with_stack_by_args(&[]),
            ))
        }
        tidb_copr::response_channel::ResponseChannelError::SelectResponse { code, message } => {
            StorageError::Sql(tidb_dbterror::ErrClass::synthesize_tikv(code as u16, message))
        }
        tidb_copr::response_channel::ResponseChannelError::Sql { code, message } => {
            StorageError::Sql(tidb_dbterror::ErrClass::response_iterator_error(code, message))
        }
        other => StorageError::Backend(other.to_string()),
    }
}

/// Go `util.ColumnToProto`: the coprocessor descriptor of one scanned column,
/// or `None` for a type with no stable TiPB interpretation.
pub fn column_to_proto(column: &PushdownScanColumn) -> Option<ScanColumnInfo> {
    column_parts_to_proto(
        column.id,
        &column.field_type,
        column.is_handle,
        column.origin_default.as_ref(),
    )
}

pub(crate) fn column_parts_to_proto(
    column_id: i64,
    field_type: &FieldType,
    is_handle: bool,
    origin_default: Option<&Datum>,
) -> Option<ScanColumnInfo> {
    let code = field_type.code();
    // `FieldTypeCode::Unknown` and `Unspecified` have no stable TiPB
    // interpretation. Every named code below is accepted by Go's
    // `ColumnToProto`, including the integer, temporal, floating-point,
    // JSON, ENUM/SET, BIT, geometry and vector families.
    if matches!(code, FieldTypeCode::Unknown(_) | FieldTypeCode::Unspecified) {
        return None;
    }
    let tp = i32::from(code.mysql_type());
    // Go writes `int32(c.GetFlen())`/`int32(c.GetDecimal())` verbatim.  The
    // parser deliberately leaves some concrete types (for example a bare
    // `GEOMETRY`) at `-1`, and very wide lengths such as JSON's max width also
    // narrow to `-1` in the protobuf field.  Preserve that metadata instead
    // of treating it as an unsupported column.
    let column_len = field_type.flen() as i32;
    let decimal = field_type.decimal() as i32;
    let mut flag = i32::try_from(field_type.flags()).ok()?;
    if is_handle {
        flag |= NOT_NULL_FLAG | PRI_KEY_FLAG;
    }
    // Go `util.ColumnToProto`:
    // `collate.RewriteNewCollationIDIfNeeded(mysql.CollationNames[c.GetCollate()])`.
    // An integer column's collation is `binary`, rewritten like any other
    // (`-63` under the new collation framework); a string column's is its
    // own, and it is what tells TiKV which collator to compare and case-fold
    // with.
    let collation = if matches!(
        code,
        FieldTypeCode::Varchar
            | FieldTypeCode::VarString
            | FieldTypeCode::String
            | FieldTypeCode::TinyBlob
            | FieldTypeCode::Blob
            | FieldTypeCode::MediumBlob
            | FieldTypeCode::LongBlob
            | FieldTypeCode::Enum
            | FieldTypeCode::Set
    ) {
        let collation = field_type.collation();
        let name = field_type.collation_name();
        let canonical_name = collation.name();
        if std::ptr::eq(name, canonical_name) || name == canonical_name {
            tidb_datatype::rewrite_new_collation_id_if_needed(collation.id())
        } else {
            tidb_datatype::collation_to_proto(name)
        }
    } else {
        tidb_datatype::rewrite_new_collation_id_if_needed(tidb_charset::Collation::Binary.id())
    };
    // Go `util.ColumnToProto`: the origin default fills rows written
    // before the column existed.
    let default_val = match origin_default {
        Some(datum) => Some(tidb_codec::encode_value_as_bytes_in_timezone(&chrono::Utc, datum).ok()?),
        None => None,
    };
    Some(ScanColumnInfo {
        column_id,
        tp,
        collation,
        column_len,
        decimal,
        flag,
        elems: field_type.elems().into(),
        pk_handle: is_handle,
        default_val,
        array: field_type.is_array(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `selectRespError`: TiKV stopping at `tidb_max_keys_read` is TiDB's
    /// own error, whatever TiKV calls it; another code keeps TiKV's text.
    #[test]
    fn a_stores_key_limit_stop_is_tidbs_own_error() {
        let answer = |code| {
            let message = "keys read limit".to_owned();
            match select_response_error(tidb_copr::response_channel::ResponseChannelError::SelectResponse { code, message }) {
                StorageError::Sql(error) => (error.code, error.message.to_string()),
                other => panic!("{other:?}"),
            }
        };
        assert_eq!(answer(8274), (8274, "tidb_max_keys_read limit exceeded".to_owned()));
        assert_eq!(answer(1690), (1690, "keys read limit".to_owned()));
    }

    /// Go `SetFromSessionVars` copies the statement DistSQL context's
    /// `PagingSizeBytes` and `TiFlashReplicaRead` onto every request a table
    /// read sends; `distsql.Select` sends a TiFlash request with the session's
    /// TiFlash limits in its header (`SetTiFlashConfVarsInContext`).
    #[test]
    fn a_table_read_sends_the_statements_paging_byte_budget_and_tiflash_replica_read() {
        use tidb_proto::tipb::{DagRequest, ExecType, TableScan};
        #[derive(Debug, Default)]
        struct Capture(tidb_goruntime::sync::Mutex<Vec<(u64, tidb_tiflash::ReplicaRead, Option<String>)>>);
        struct Done;
        impl tidb_kv::Response for Done {
            fn next(&mut self) -> Result<Option<tidb_kv::QueryResultSubset>, tidb_kv::QueryResponseError> {
                Ok(None)
            }
            fn close(&mut self) -> Result<(), tidb_kv::QueryResponseError> {
                Ok(())
            }
        }
        impl tidb_kv::Client for Capture {
            fn send(&self, request: &tidb_kv::TransportRequest) -> Box<dyn tidb_kv::Response + Send> {
                let metadata = request.metadata();
                let ctx = request.kv_context().trace_context().unwrap_or_default();
                let threads = tikv_client::trace::outgoing_metadata_from_context(&ctx)
                    .iter()
                    .find(|(key, _)| *key == "tidb_max_tiflash_threads")
                    .map(|(_, value)| value.clone());
                self.0.lock().unwrap().push((metadata.paging.size_bytes, metadata.tiflash_replica_read, threads));
                Box::new(Done)
            }
            fn is_request_type_supported(&self, _request_type: i64, _sub_type: i64) -> bool {
                true
            }
        }
        let client = Capture::default();
        let ctx = crate::StmtContext::for_query();
        let mut statement = crate::remote_scan::pushdown_statement_context(&ctx);
        statement.request.paging.size_bytes = 4_194_304;
        statement.request.tiflash_replica_read = tidb_tiflash::ReplicaRead::ClosestReplicas;
        let dag = DagRequest {
            executors: vec![tidb_proto::tipb::Executor {
                tbl_scan: Some(TableScan::default()),
                ..crate::dag_request::go_executor(ExecType::TypeTableScan)
            }],
            output_offsets: vec![0],
            ..Default::default()
        };
        statement.request.tiflash_conf_vars.max_threads = 8;
        let read = || TableRead::new(
            &statement,
            dag.clone(),
            tidb_kv::PartitionedKeyRanges::new_non_partitioned(vec![tidb_kv::KeyRange {
                start_key: tidb_kv::Key::from_bytes(b"a".to_vec()),
                end_key: tidb_kv::Key::from_bytes(b"b".to_vec()),
            }]),
            7,
            vec![FieldType::new(FieldTypeCode::LongLong)],
        );
        let _ = open_table_read(&client, &statement, read());
        let _ = open_table_read(
            &client,
            &statement,
            TableRead { store_type: tidb_kv::store_type::StoreType::TiFlash, ..read() },
        );
        let policy = tidb_tiflash::ReplicaRead::ClosestReplicas;
        assert_eq!(
            *client.0.lock().unwrap(),
            [(4_194_304, policy, None), (4_194_304, policy, Some("8".to_owned()))]
        );
    }

    /// Go TestIssue54969: a combined Scan -> Limit request uses the
    /// number of selected partitions, capped by the session setting.
    #[test]
    fn small_limit_uses_the_selected_partition_count() {
        use tidb_proto::tipb::{DagRequest, ExecType};
        for (limit, partitions, cap, expected) in [
            (100, 7, 15, 7),
            (100, 7, 3, 3),
            (100, 2, 15, 2),
            (100, 1, 15, 1),
            (100_000, 7, 15, 15),
        ] {
            let dag = DagRequest {
                executors: vec![
                    crate::dag_request::go_executor(ExecType::TypeTableScan),
                    crate::dag_request::limit_to_pb(limit),
                ],
                ..Default::default()
            };
            let prepared = PreparedTableReadDag::new(&dag).unwrap();
            for read in [TableReadDag::Prepared(&prepared), dag.into()] {
                let mut builder = RequestBuilder::new();
                builder.set_start_ts(7).set_concurrency(cap).set_non_partitioned_key_ranges(vec![]);
                read.for_table_partitions(partitions, cap).attach(&mut builder);
                let request = builder.build().unwrap();
                assert_eq!(request.concurrency, expected);
                assert_eq!(request.data.as_ref().unwrap(), &prepared.data);
            }
        }
    }

    #[test]
    fn ordered_range_requests_share_dag_bytes_and_keep_separate_ranges() {
        use tidb_proto::tipb::{ColumnInfo, DagRequest, ExecType, IndexScan};
        use tidb_kv::{Key, KeyRange};

        let dag = DagRequest {
            executors: vec![
                tidb_proto::tipb::Executor {
                    idx_scan: Some(IndexScan {
                        columns: vec![ColumnInfo {
                            elems: vec!["enum label".repeat(512)],
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                    ..crate::dag_request::go_executor(ExecType::TypeIndexScan)
                },
                crate::dag_request::limit_to_pb(3),
            ],
            output_offsets: vec![0],
            ..Default::default()
        };
        let prepared = PreparedTableReadDag::new(&dag).unwrap();
        let build = |dag: TableReadDag<'_>, key| {
            let mut builder = RequestBuilder::new();
            builder
                .set_start_ts(7)
                .set_concurrency(15)
                .set_keep_order(true)
                .set_non_partitioned_key_ranges(vec![KeyRange {
                    start_key: Key::from_bytes(vec![key]),
                    end_key: Key::from_bytes(vec![key + 1]),
                }]);
            dag.attach(&mut builder);
            builder.build().unwrap()
        };
        let first = build(TableReadDag::Prepared(&prepared), b'a');
        let second = build(TableReadDag::Prepared(&prepared), b'b');
        let fresh = build(dag.into(), b'b');
        drop(prepared);

        let data = first.data.as_ref().unwrap();
        assert_eq!(data.as_ptr(), second.data.as_ref().unwrap().as_ptr());
        assert_eq!(first.data, fresh.data);
        for request in [&first, &second, &fresh] {
            assert_eq!(request.limit_size, 3);
            assert_eq!(request.concurrency, 1);
            assert_eq!(request.start_ts, 7);
            assert!(request.keep_order && request.cacheable);
        }
        for (request, key) in [(&first, b'a'), (&second, b'b'), (&fresh, b'b')] {
            let range = &request.key_ranges.as_ref().unwrap().first_partition_ranges()[0];
            assert_eq!(range.start_key.as_slice(), &[key]);
            assert_eq!(range.end_key.as_slice(), &[key + 1]);
        }
    }

    #[test]
    fn scan_column_retains_source_labels_and_shares_default_bytes() {
        let mut column = PushdownScanColumn {
            id: 12,
            field_type: FieldType::new(FieldTypeCode::Enum)
                .with_elems(["界".as_bytes().to_vec(), vec![0xe2, 0x82]]),
            is_handle: false,
            origin_default: Some(Datum::new_bytes_datum(vec![0x80; 4096])),
        };
        let descriptor = column_to_proto(&column).unwrap();
        let label = column.field_type.with_elems_visible(|labels| labels[0].as_bytes().as_ptr());
        assert_eq!(
            descriptor.elems.with_visible(|labels| labels[0].as_bytes().as_ptr()),
            label
        );
        let default = descriptor.default_val.as_ref().unwrap().as_ptr();
        let borrowed = crate::dag_request::column_to_pb(&descriptor);
        let owned = crate::dag_request::column_into_pb(descriptor.clone());
        assert_eq!(owned, borrowed);
        assert_eq!(owned.elems, ["界", "\u{fffd}\u{fffd}"]);
        assert_eq!(owned.default_val.as_ref().unwrap().as_ptr(), default);
        assert_eq!(borrowed.default_val.as_ref().unwrap().as_ptr(), default);

        column.field_type.set_elem(0, "updated");
        column.field_type = column.field_type.with_elems(["replacement"]);
        let retained = crate::dag_request::column_into_pb(descriptor);
        assert_eq!(retained.elems, ["updated", "\u{fffd}\u{fffd}"]);
    }

    #[test]
    fn adaptive_read_threshold_is_per_task_and_preserves_existing_labels() {
        for (bytes, tasks, hit) in [
            (8191.9, 2, false),
            (8192.0, 2, true),
            (8192.0, 3, false),
            (0.0, 0, false),
        ] {
            let mut request = tidb_kv::Request::default();
            request.replica_read = tidb_kv::ReplicaReadType::ClosestAdaptive;
            request.match_store_labels.push(tidb_kv::StoreLabel {
                key: "rack".into(),
                value: "r1".into(),
            });
            let adjuster =
                closest_read_adjuster(request.replica_read, bytes, 4096, || "zone-a".into()).unwrap();
            assert_eq!(adjuster.adjust(&mut request, tasks), hit);
            assert_eq!(request.match_store_labels.len(), if hit { 2 } else { 1 });
            assert_eq!(
                request.replica_read,
                if hit {
                    tidb_kv::ReplicaReadType::ClosestAdaptive
                } else {
                    tidb_kv::ReplicaReadType::Leader
                }
            );
            if hit {
                assert_eq!(request.match_store_labels[1].value, "zone-a");
            }
        }
        for mode in [
            tidb_kv::ReplicaReadType::Leader,
            tidb_kv::ReplicaReadType::Follower,
            tidb_kv::ReplicaReadType::Closest,
        ] {
            assert!(closest_read_adjuster(mode, 1e9, 1, || "z".into()).is_none());
        }
    }

}

