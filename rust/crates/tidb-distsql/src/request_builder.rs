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

//! Canonical pre-transport request builder translated from
//! `pkg/distsql/request_builder.go`.
//!
//! This owner joins request defaults, session projection, DAG concurrency,
//! table/index range encoding, and the immutable transport handoff. Protobuf
//! payloads remain caller-owned bytes and TiKV routing/RPC remains explicitly
//! outside this crate.

use tidb_ranger::points::{full_int_range, full_not_null_range, full_range};
use tidb_ranger::types::Range;
use std::sync::Arc;
use prost::bytes::Bytes;
use tidb_tablecodec::table_key::{append_index_key_prefix, encode_index_seek_key, INDEX_KEY_PREFIX_LEN};
use tidb_codec::{encode_int, encode_key};
use tidb_tablecodec::table_key::encode_row_key;
use tidb_datatype::Datum;
use tidb_kv::{Handle, Key, ResourceGroupTagBuilder};

use crate::{DistSQLContext, DistSqlContext, IsolationLevel, KvRequestMetadata, PartitionIdAndRanges, ReplicaReadType, RequestEnvelope, RequestSource, RequestType, StoreLabel, StoreType, TransportRequest, DEFAULT_DIST_SQL_CONCURRENCY};
use tidb_kv::KeyRange;
use tidb_kv::PartitionedKeyRanges;
use tidb_kv::Priority;

/// Go's `kv.GlobalReplicaScope` / client-go `oracle.GlobalTxnScope` value.
pub const GLOBAL_REPLICA_SCOPE: &str = "global";
/// Go placement's data-center label key used for closest reads.
pub const DC_LABEL_KEY: &str = "zone";

/// Index metadata required by [`build_table_ranges`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TableIndexRangeSpec {
    /// Physical index identifier.
    pub id: i64,
    /// Only public indexes are readable.
    pub public: bool,
    /// Global indexes belong to the logical table ID, not each partition.
    pub global: bool,
}

/// Dependency-closed table metadata required to build full scan ranges.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TableRangeSpec {
    /// Logical table identifier.
    pub table_id: i64,
    /// Physical partition identifiers in source order; empty means no
    /// partitioning.
    pub partition_ids: Vec<i64>,
    /// Whether records use a common handle.
    pub common_handle: bool,
    /// Public/global index metadata.
    pub indexes: Vec<TableIndexRangeSpec>,
}

/// Pre-transport encoding/build failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KvRequestBuildError {
    /// The one-use builder was consumed already.
    AlreadyBuilt,
    /// A currently supported Datum tuple could not be mem-comparably encoded.
    RangeEncoding,
}

/// The single canonical owner of Go `RequestBuilder` state transitions.
#[derive(Debug)]
pub struct RequestBuilder {
    request: KvRequestMetadata,
    dag_single_scan: Option<bool>,
    error: Option<KvRequestBuildError>,
    used: bool,
}

/// Compatibility name retained while callers migrate to [`RequestBuilder`].
pub type KvRequestBuilder = RequestBuilder;

impl Default for RequestBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl RequestBuilder {
    /// Creates the exact Go zero-value builder state.
    #[must_use]
    pub fn new() -> Self {
        Self {
            request: KvRequestMetadata::default(),
            dag_single_scan: None,
            error: None,
            used: false,
        }
    }

    /// Creates a builder with session metadata projected once.
    #[must_use]
    pub fn from_context(context: &DistSqlContext) -> Self {
        let mut builder = Self::new();
        builder.set_from_context(context);
        builder
    }

    /// Sets the raw request type.
    pub fn set_request_type(&mut self, request_type: RequestType) -> &mut Self {
        self.request.request_type = request_type;
        self
    }

    /// Sets the transaction start timestamp.
    pub fn set_start_ts(&mut self, start_ts: u64) -> &mut Self {
        self.request.start_ts = start_ts;
        self
    }

    /// Stores opaque protobuf bytes unchanged.
    pub fn set_data(&mut self, data: impl Into<Vec<u8>>) -> &mut Self {
        self.request.data = Some(data.into().into());
        self
    }

    /// Replaces ranges with a complete canonical envelope.
    pub fn set_key_ranges(
        &mut self,
        key_ranges: impl Into<Arc<PartitionedKeyRanges>>,
    ) -> &mut Self {
        self.request.key_ranges = Some(key_ranges.into());
        self
    }

    /// Wraps ordinary ranges as one non-partitioned source group.
    pub fn set_non_partitioned_key_ranges(
        &mut self,
        key_ranges: Vec<KeyRange>,
    ) -> &mut Self {
        self.request.key_ranges = Some(Arc::new(PartitionedKeyRanges::new_non_partitioned(key_ranges)));
        self
    }

    /// Wraps ordinary ranges and aligned row-count hints.
    pub fn set_key_ranges_with_hints(
        &mut self,
        key_ranges: Vec<KeyRange>,
        hints: Vec<usize>,
    ) -> &mut Self {
        self.request.key_ranges = Some(Arc::new(PartitionedKeyRanges::new_non_partitioned_with_hints(
            key_ranges, hints,
        )));
        self
    }

    /// Replaces ranges with partitioned groups.
    pub fn set_partition_key_ranges(&mut self, key_ranges: Vec<Vec<KeyRange>>) -> &mut Self {
        self.request.key_ranges = Some(Arc::new(PartitionedKeyRanges::new_partitioned(key_ranges)));
        self
    }

    /// Converts sorted table handles and their exact hints.
    pub fn set_table_handles(&mut self, table_id: i64, handles: &[Handle]) -> &mut Self {
        let (ranges, hints) = crate::table_handles_to_kv_ranges(table_id, handles);
        self.set_key_ranges_with_hints(ranges, hints)
    }

    /// Converts partition-wrapped handles. The embedded partition IDs are the
    /// physical table authority, matching Go `SetPartitionsAndHandles`.
    pub fn set_partitions_and_handles(&mut self, handles: &[Handle]) -> &mut Self {
        let (ranges, hints) = crate::table_handles_to_kv_ranges(0, handles);
        self.set_key_ranges_with_hints(ranges, hints)
    }

    /// Converts signed table-handle ranges into one non-partitioned group.
    pub fn set_table_ranges(&mut self, table_id: i64, ranges: &[Range]) -> &mut Self {
        if self.error.is_some() {
            return self;
        }
        match table_ranges_to_kv_ranges(table_id, ranges) {
            Ok(ranges) => self.set_non_partitioned_key_ranges(ranges),
            Err(error) => {
                self.remember_error(error);
                self
            }
        }
    }

    /// Go `SetHandleRanges`: table handle ranges through
    /// `TableHandleRangesToKVRanges` into one non-partitioned group -- signed
    /// integer handles for an int-handle table, mem-comparable tuples for a
    /// common-handle one (`CommonHandleRangesToKVRanges`).
    pub fn set_handle_ranges(
        &mut self,
        location: Option<&tidb_datatype::SessionTimeZone>,
        table_id: i64,
        is_common_handle: bool,
        ranges: &[Range],
    ) -> &mut Self {
        if !is_common_handle {
            return self.set_table_ranges(table_id, ranges);
        }
        if self.error.is_some() {
            return self;
        }
        match common_handle_ranges_to_kv_ranges(location, table_id, ranges) {
            Ok(ranges) => self.set_non_partitioned_key_ranges(ranges),
            Err(error) => {
                self.remember_error(error);
                self
            }
        }
    }

    /// Converts mem-comparable index tuples into one non-partitioned group.
    pub fn set_index_ranges(
        &mut self,
        location: Option<&tidb_datatype::SessionTimeZone>,
        table_id: i64,
        index_id: i64,
        ranges: &[Range],
    ) -> &mut Self {
        if self.error.is_some() {
            return self;
        }
        match index_ranges_to_kv_ranges(location, &[table_id], index_id, ranges) {
            Ok(mut ranges) => self.set_non_partitioned_key_ranges(ranges.remove(0)),
            Err(error) => {
                self.remember_error(error);
                self
            }
        }
    }

    /// Sets TiFlash partition ID/range metadata without flattening it.
    pub fn set_partition_id_and_ranges(
        &mut self,
        partition_id_and_ranges: Vec<PartitionIdAndRanges>,
    ) -> &mut Self {
        self.request.partition_id_and_ranges =
            (!partition_id_and_ranges.is_empty()).then(|| Arc::new(partition_id_and_ranges));
        self
    }

    /// Attaches a DAG shape and its already-marshalled source payload.
    pub fn set_dag_request(
        &mut self,
        dag: RequestEnvelope,
        data: impl Into<Vec<u8>>,
    ) -> &mut Self {
        if self.error.is_some() {
            return self;
        }
        self.attach_dag_request(&dag, data.into().into(), None)
    }

    /// Attaches an encoded DAG that can be shared by multiple requests.
    pub fn set_dag_request_bytes(&mut self, dag: &RequestEnvelope, data: Bytes) -> &mut Self {
        if self.error.is_some() {
            return self;
        }
        self.attach_dag_request(dag, data, None)
    }

    /// Go `SetDAGRequestWithRowCountUpperBound`: `SetDAGRequest` for key
    /// ranges proven to return at most `row_count_upper_bound` rows (every
    /// range a point on a unique key). A Scan -> Limit DAG keeps the normal
    /// concurrency when the bound is not larger than the limit.
    pub fn set_dag_request_bytes_with_row_count_upper_bound(
        &mut self,
        dag: &RequestEnvelope,
        data: Bytes,
        row_count_upper_bound: u64,
    ) -> &mut Self {
        if self.error.is_some() {
            return self;
        }
        self.attach_dag_request(dag, data, Some(row_count_upper_bound))
    }

    fn attach_dag_request(&mut self, dag: &RequestEnvelope, data: Bytes, row_count_upper_bound: Option<u64>) -> &mut Self {
        let partition_count = if dag.partition_count == 0 {
            self
                .request
                .key_ranges
                .as_ref()
                .map_or(0, |ranges| ranges.partition_count())
        } else {
            dag.partition_count
        };
        if let Some(concurrency) = dag.small_limit_concurrency_for(partition_count, row_count_upper_bound) {
            self.request.concurrency = concurrency as isize;
        }
        self.request.request_type = RequestType::Dag;
        self.request.cacheable = true;
        self.request.data = Some(data);
        self.request.limit_size = dag.limit_size().unwrap_or(0);
        self.dag_single_scan = Some(dag.is_single_scan());
        self
    }

    /// Compatibility setter for callers that attach payload separately.
    pub fn set_dag_envelope(&mut self, dag: RequestEnvelope) -> &mut Self {
        if self.error.is_some() {
            return self;
        }
        let data = self.request.data.take().unwrap_or_default();
        self.attach_dag_request(&dag, data, None)
    }

    /// Applies Analyze's source request defaults to opaque encoded bytes.
    pub fn set_analyze_request(
        &mut self,
        data: impl Into<Vec<u8>>,
        isolation_level: IsolationLevel,
    ) -> &mut Self {
        if self.error.is_some() {
            return self;
        }
        self.request.request_type = RequestType::Analyze;
        self.request.data = Some(data.into().into());
        self.request.not_fill_cache = true;
        self.request.isolation_level = isolation_level;
        self.request.priority = Priority::Low;
        self
    }

    /// Go `builder.Request.Priority = priority`, as BR's checksum builder
    /// sets `kv.PriorityLow` before building.
    pub fn set_priority(&mut self, priority: Priority) -> &mut Self {
        self.request.priority = priority;
        self
    }

    /// Applies Checksum's source request defaults to opaque encoded bytes.
    pub fn set_checksum_request(&mut self, data: impl Into<Vec<u8>>) -> &mut Self {
        if self.error.is_some() {
            return self;
        }
        self.request.request_type = RequestType::Checksum;
        self.request.data = Some(data.into().into());
        self.request.not_fill_cache = true;
        self
    }

    /// Go `SetFromSessionVars` over a context with its execution state.
    pub fn set_from_context(&mut self, context: &DistSqlContext) -> &mut Self {
        self.set_from_session_vars(&context.request, context.execution.max_keys_read_counter.clone())
    }

    /// Go `SetFromSessionVars(dctx)`: what the statement gives every request,
    /// with the counter its keys read are summed in
    /// (`dctx.MaxKeysReadCounter`). A concurrency `SetDAGRequest` chose is
    /// kept up to the session's.
    pub fn set_from_session_vars(
        &mut self,
        dctx: &DistSQLContext,
        max_keys_read_counter: Option<Arc<std::sync::atomic::AtomicU64>>,
    ) -> &mut Self {
        let request = &mut self.request;
        let dist_sql_concurrency = dctx.dist_sql_concurrency as isize;
        if request.concurrency == 0 || request.concurrency > dist_sql_concurrency {
            request.concurrency = dist_sql_concurrency;
        }
        request.replica_read = dctx.replica_read;
        request.isolation_level = if dctx.weak_consistency {
            IsolationLevel::ReadCommitted
        } else if dctx.rc_check_ts {
            request.replica_read = ReplicaReadType::Leader;
            IsolationLevel::RcCheckTs
        } else if request.request_type == RequestType::Analyze {
            // Go `getIsolationLevel`.
            IsolationLevel::ReadCommitted
        } else {
            IsolationLevel::Snapshot
        };
        request.not_fill_cache = dctx.not_fill_cache;
        request.task_id = dctx.task_id;
        // Go `getKVPriority`.
        request.priority = match dctx.priority {
            tidb_mysql::Priority::None | tidb_mysql::Priority::Delayed => Priority::Normal,
            tidb_mysql::Priority::Low => Priority::Low,
            tidb_mysql::Priority::High => Priority::High,
        };
        request.tiflash_replica_read = dctx.tiflash_replica_read;
        request.paging = dctx.paging.into();
        request.request_source = RequestSource {
            internal: dctx.in_restricted_sql,
            source_type: dctx.request_source_type.clone(),
            explicit_source_type: dctx.explicit_request_source_type.clone(),
        };
        request.store_batch_size = dctx.store_batch_size as isize;
        request.allow_batch_task_data_merge = dctx.allow_batch_task_data_merge;
        request.execute_batch_tasks_serially = dctx.execute_batch_tasks_serially;
        request.resource_group_name.clone_from(&dctx.resource_group_name);
        request.store_busy_threshold_ns = dctx.load_based_replica_read_threshold_ns;
        request.runaway_checker.clone_from(&dctx.runaway_checker);
        request.tikv_client_read_timeout_ms = dctx.tikv_client_read_timeout_ms;
        request.max_execution_time_ms = dctx.max_execution_time_ms;
        request.max_keys_read = dctx.max_keys_read;
        request.max_keys_read_counter = max_keys_read_counter;
        request.query_cop_store_limiter.clone_from(&dctx.query_cop_store_limiter);
        request.connection_id = dctx.session.connection_id;
        request.connection_alias.clone_from(&dctx.session.alias);
        self
    }

    /// Sets response ordering for the final DAG concurrency policy.
    pub fn set_keep_order(&mut self, keep_order: bool) -> &mut Self {
        self.request.keep_order = keep_order;
        self
    }

    /// Allows the coprocessor transport to use its unordered response path.
    ///
    /// This remains separate from `set_keep_order` so requests that merge
    /// staged rows keep the source's ordered-response validation by default.
    pub fn set_allow_unordered_response(&mut self, allow: bool) -> &mut Self {
        self.request.allow_unordered_response = allow;
        self
    }

    /// Go `SetMemTracker`.
    pub fn set_mem_tracker(&mut self, tracker: Option<Arc<tidb_memory::Tracker>>) -> &mut Self {
        self.request.mem_tracker = tracker;
        self
    }

    /// Sets descending range order.
    pub fn set_desc(&mut self, desc: bool) -> &mut Self {
        self.request.desc = desc;
        self
    }

    /// Sets a shared in-flight cop request limiter for this request.
    pub fn set_copr_request_limiter(
        &mut self,
        limiter: Option<std::sync::Arc<tidb_kv::CoprRequestLimiter>>,
    ) -> &mut Self {
        self.request.copr_request_limiter = limiter;
        self
    }

    /// Sets request concurrency directly.
    pub fn set_concurrency(&mut self, concurrency: u64) -> &mut Self {
        self.request.concurrency = concurrency as isize;
        self
    }

    /// Sets replica-read mode.
    pub fn set_replica_read(&mut self, replica_read: ReplicaReadType) -> &mut Self {
        self.request.replica_read = replica_read;
        self
    }

    /// Sets only paging admission, preserving all configured paging sizes.
    pub fn set_paging(&mut self, enabled: bool) -> &mut Self {
        self.request.paging.enabled = enabled;
        self
    }

    /// The request's whole `Paging`, for a reader that changes more of its
    /// session's than whether it pages.
    pub fn set_paging_config(&mut self, paging: crate::PagingConfig) -> &mut Self {
        self.request.paging = paging.into();
        self
    }

    /// Go `builder.Request.Cacheable`: whether the coprocessor cache may hold
    /// the responses. `set_dag_request` turns it on.
    pub fn set_cacheable(&mut self, cacheable: bool) -> &mut Self {
        self.request.cacheable = cacheable;
        self
    }

    /// Sets store engine metadata.
    pub fn set_store_type(&mut self, store_type: StoreType) -> &mut Self {
        self.request.store_type = store_type;
        self
    }

    /// Sets batch-coprocessor admission.
    pub fn set_allow_batch_cop(&mut self, batch_cop: bool) -> &mut Self {
        self.request.batch_cop = batch_cop;
        self
    }

    /// Go `SetRequiresFTS`: chooses nodes able to run full-text index scans.
    pub fn set_requires_fts(&mut self, requires_fts: bool) -> &mut Self {
        self.request.requires_fts = requires_fts;
        self
    }

    /// Sets the source opt-in for merging batched child data into the main response.
    pub fn set_allow_batch_task_data_merge(&mut self, allow: bool) -> &mut Self {
        self.request.allow_batch_task_data_merge = allow;
        self
    }

    /// Sets the source opt-in for serial execution of batched child tasks.
    pub fn set_execute_batch_tasks_serially(&mut self, execute_serially: bool) -> &mut Self {
        self.request.execute_batch_tasks_serially = execute_serially;
        self
    }

    /// Sets the per-store batching limit. A non-positive value disables batching.
    pub fn set_store_batch_size(&mut self, store_batch_size: isize) -> &mut Self {
        self.request.store_batch_size = store_batch_size;
        self
    }

    /// Sets TiDB server identity.
    pub fn set_tidb_server_id(&mut self, server_id: u64) -> &mut Self {
        self.request.tidb_server_id = server_id;
        self
    }

    /// Sets schema version already obtained from infoschema.
    pub fn set_schema_version(&mut self, schema_version: i64) -> &mut Self {
        self.request.schema_version = schema_version;
        self
    }

    /// Sets transaction scope metadata. Infoschema placement verification is
    /// intentionally a separate unresolved boundary.
    pub fn set_txn_scope(&mut self, scope: impl Into<String>) -> &mut Self {
        self.request.txn_scope = scope.into();
        self
    }

    /// Sets replica scope before global-default normalization.
    pub fn set_read_replica_scope(&mut self, scope: impl Into<String>) -> &mut Self {
        self.request.read_replica_scope = scope.into();
        self
    }

    /// Sets staleness metadata.
    pub fn set_is_staleness(&mut self, is_staleness: bool) -> &mut Self {
        self.request.is_staleness = is_staleness;
        self
    }

    /// Sets connection identity explicitly.
    pub fn set_connection(&mut self, id: u64, alias: impl Into<String>) -> &mut Self {
        self.request.connection_id = id;
        self.request.connection_alias = alias.into();
        self
    }

    /// Sets the resource group name independently of session projection.
    pub fn set_resource_group_name(&mut self, name: impl Into<String>) -> &mut Self {
        self.request.resource_group_name = name.into();
        self
    }

    /// Replaces all request-source metadata.
    pub fn set_request_source(&mut self, source: RequestSource) -> &mut Self {
        self.request.request_source = source;
        self
    }

    /// Replaces only the explicit request-source type.
    pub fn set_explicit_request_source_type(
        &mut self,
        source_type: impl Into<String>,
    ) -> &mut Self {
        self.request.request_source.explicit_source_type = source_type.into();
        self
    }

    /// Retains a real source-compatible tagger for the transport consumer.
    pub fn set_resource_group_tagger(&mut self, tagger: ResourceGroupTagBuilder) -> &mut Self {
        self.request.resource_group_tagger = Some(tagger);
        self
    }

    /// Go `builder.Request.ReplicaRead`.
    #[must_use]
    pub fn replica_read(&self) -> ReplicaReadType {
        self.request.replica_read
    }

    /// Attach Go's request adjuster; it runs after region tasks are built.
    pub fn set_closest_replica_read_adjuster(
        &mut self,
        adjuster: Option<Arc<dyn tidb_kv::CoprocessorRequestAdjuster>>,
    ) -> &mut Self {
        self.request.closest_replica_read_adjuster = adjuster;
        self
    }

    /// Finalizes and transfers the request metadata out of the single-use builder.
    #[inline]
    pub fn build(&mut self) -> Result<KvRequestMetadata, KvRequestBuildError> {
        if self.used {
            return Err(KvRequestBuildError::AlreadyBuilt);
        }
        self.used = true;
        if let Some(error) = self.error {
            return Err(error);
        }

        let request = &mut self.request;
        if request.read_replica_scope.is_empty() {
            request.read_replica_scope = GLOBAL_REPLICA_SCOPE.to_owned();
        }
        if request.replica_read.is_closest_read()
            && request.read_replica_scope != GLOBAL_REPLICA_SCOPE
        {
            request.match_store_labels = vec![StoreLabel {
                key: DC_LABEL_KEY.to_owned(),
                value: request.read_replica_scope.clone(),
            }];
        }
        if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/distsql/assertRequestBuilderReplicaOption") {
            let assert_scope = val.string();
            if request.replica_read.is_closest_read() && assert_scope != request.read_replica_scope {
                panic!("request builder get staleness option fail");
            }
        }
        if request.key_ranges.is_none() {
            request.key_ranges = Some(Arc::new(PartitionedKeyRanges::new_non_partitioned(Vec::new())));
        }

        if let Some(single_scan) = self.dag_single_scan.take() {
            request.concurrency = crate::envelope::build_dag_concurrency(
                single_scan,
                request.keep_order,
                u64::try_from(request.concurrency).unwrap_or(0),
                DEFAULT_DIST_SQL_CONCURRENCY,
            ) as isize;
        }

        Ok(std::mem::take(request))
    }

    /// Builds and hands the immutable snapshot to the real pre-transport
    /// consumer without fabricating a client or RPC.
    pub fn build_transport_request(
        &mut self,
        execution_cancellation: std::sync::Arc<crate::CancelHandle>,
    ) -> Result<TransportRequest, KvRequestBuildError> {
        self.build()
            .map(|metadata| TransportRequest::new(metadata, execution_cancellation))
    }

    fn remember_error(&mut self, error: KvRequestBuildError) {
        if self.error.is_none() {
            self.error = Some(error);
        }
    }
}

/// Go `ScanLimitWithMinimalConcurrency`: the limit of a Scan -> Limit DAG
/// that `SetDAGRequest` sends with minimal concurrency. Only for such a DAG
/// can `SetDAGRequestWithRowCountUpperBound` change the concurrency.
#[must_use]
pub fn scan_limit_with_minimal_concurrency(dag: &tidb_proto::tipb::DagRequest) -> Option<u64> {
    if dag.executors.len() != 2 {
        return None;
    }
    let limit = dag.executors[1].limit.as_ref()?.limit();
    (limit < crate::ESTIMATED_REGION_ROW_COUNT).then_some(limit)
}

/// Encodes signed table-handle ranges with exact exclusion adjustments.
pub fn table_ranges_to_kv_ranges(
    table_id: i64,
    ranges: &[Range],
) -> Result<Vec<KeyRange>, KvRequestBuildError> {
    ranges
        .iter()
        .map(|range| {
            let low = range
                .low_val
                .first()
                .and_then(int_bits)
                .ok_or(KvRequestBuildError::RangeEncoding)?;
            let high = range
                .high_val
                .first()
                .and_then(int_bits)
                .ok_or(KvRequestBuildError::RangeEncoding)?;
            Ok(encode_handle_key(
                table_id,
                low,
                high,
                range.low_exclude,
                range.high_exclude,
            ))
        })
        .collect()
}

/// Go `encodeHandleKey`: the half-open record keys of one integer handle range.
fn encode_handle_key(
    table_id: i64,
    low: i64,
    high: i64,
    low_exclude: bool,
    high_exclude: bool,
) -> KeyRange {
    let mut low_encoded = Vec::with_capacity(8);
    encode_int(&mut low_encoded, low);
    if low_exclude {
        low_encoded = Key::from_bytes(low_encoded).prefix_next().into_bytes();
    }

    let mut high_encoded = Vec::with_capacity(8);
    encode_int(&mut high_encoded, high);
    if !high_exclude {
        high_encoded = Key::from_bytes(high_encoded).prefix_next().into_bytes();
    }

    KeyRange {
        start_key: encode_row_key(table_id, &low_encoded).into(),
        end_key: encode_row_key(table_id, &high_encoded).into(),
    }
}

/// Encodes index ranges for every physical table without flattening groups.
pub fn index_ranges_to_kv_ranges(
    location: Option<&tidb_datatype::SessionTimeZone>,
    table_ids: &[i64],
    index_id: i64,
    ranges: &[Range],
) -> Result<Vec<Vec<KeyRange>>, KvRequestBuildError> {
    let encoded = ranges
        .iter()
        .map(|range| encode_index_key(location, range))
        .collect::<Result<Vec<_>, KvRequestBuildError>>()?;

    Ok(table_ids
        .iter()
        .map(|table_id| {
            encoded
                .iter()
                .map(|(low, high)| KeyRange {
                    start_key: encode_index_seek_key(*table_id, index_id, low).into(),
                    end_key: encode_index_seek_key(*table_id, index_id, high).into(),
                })
                .collect()
        })
        .collect())
}

/// Go `IndexRangesToKVRangesWithInterruptSignal` for one physical table and
/// its `memTracker` (`indexRangesToKVWithoutSplit`): before encoding, one
/// `kv.KeyRange` per range is charged, and the first range's four encoded
/// keys' capacities are charged once per range.
pub fn index_ranges_to_kv_ranges_with_mem_tracker(
    location: Option<&tidb_datatype::SessionTimeZone>,
    table_id: i64,
    index_id: i64,
    ranges: &[Range],
    mem_tracker: &Arc<tidb_memory::Tracker>,
) -> Result<Vec<KeyRange>, KvRequestBuildError> {
    // Go `unsafe.Sizeof(kv.KeyRange{})`: two byte slices.
    const KEY_RANGE_SIZE: i64 = 48;
    let _ = mem_tracker.consume(KEY_RANGE_SIZE * ranges.len() as i64);
    let mut key_ranges = Vec::with_capacity(ranges.len());
    for (i, range) in ranges.iter().enumerate() {
        // Each bound goes straight behind its key's prefix.
        let bound = |values: &[Datum], advance: bool| -> Result<Vec<u8>, KvRequestBuildError> {
            let encoded = tidb_codec::pre_realloc_size(values, true).unwrap_or(0);
            let mut key = Vec::with_capacity(INDEX_KEY_PREFIX_LEN + encoded);
            append_index_key_prefix(&mut key, table_id, index_id);
            append_index_bound(&mut key, location, values, advance)?;
            Ok(key)
        };
        let start_key = bound(&range.low_val, range.low_exclude)?;
        let end_key = bound(&range.high_val, !range.high_exclude)?;
        if i == 0 {
            // `EncodeIndexSeekKey` makes its key at exactly its length.
            let (low_cap, high_cap) = encoded_index_key_capacities(location, range)?;
            let estimated = (low_cap + high_cap + start_key.len() + end_key.len()) as i64;
            let _ = mem_tracker.consume(estimated * ranges.len() as i64);
        }
        key_ranges.push(KeyRange {
            start_key: start_key.into(),
            end_key: end_key.into(),
        });
    }
    Ok(key_ranges)
}

/// The capacities Go's `EncodeIndexKey` leaves on a range's two bounds:
/// `PrefixNext` copies a key into a buffer of exactly its length (appending
/// a byte when every byte carries), otherwise the bound keeps the capacity
/// `codec.EncodeKey` left ([`go_encode_key_capacity`]).
fn encoded_index_key_capacities(
    location: Option<&tidb_datatype::SessionTimeZone>,
    range: &Range,
) -> Result<(usize, usize), KvRequestBuildError> {
    let capacity = |values: &[Datum], prefix_next: bool| -> Result<usize, KvRequestBuildError> {
        if !prefix_next {
            return go_encode_key_capacity(location, values);
        }
        let encoded = encode_key_at(location, values)?;
        Ok(if encoded.iter().all(|byte| *byte == u8::MAX) {
            go_byte_append_capacity(encoded.len(), encoded.len() + 1)
        } else {
            encoded.len()
        })
    };
    Ok((
        capacity(&range.low_val, range.low_exclude)?,
        capacity(&range.high_val, !range.high_exclude)?,
    ))
}

fn encode_key_at(
    location: Option<&tidb_datatype::SessionTimeZone>,
    values: &[Datum],
) -> Result<Vec<u8>, KvRequestBuildError> {
    match location {
        Some(zone) => tidb_codec::encode_key_in_timezone(zone, values),
        None => encode_key(values),
    }
    .map_err(|_| KvRequestBuildError::RangeEncoding)
}

/// The capacity Go's `codec.EncodeKey(loc, nil, values...)` leaves on its
/// key: `preRealloc` makes the estimated buffer, every datum appends its flag
/// byte, a string's `EncodeBytes` then reallocates to exactly the groups it
/// writes when they do not fit (`reallocBytes`), and any other datum appends
/// the rest of its encoding.
fn go_encode_key_capacity(
    location: Option<&tidb_datatype::SessionTimeZone>,
    values: &[Datum],
) -> Result<usize, KvRequestBuildError> {
    let mut capacity = tidb_codec::pre_realloc_size(values, true).unwrap_or(0);
    let mut len = 0;
    for value in values {
        let encoded = encode_key_at(location, std::slice::from_ref(value))?.len();
        capacity = go_byte_append_capacity(capacity, len + 1);
        len += 1;
        let rest = encoded - 1;
        capacity = if matches!(value, Datum::String(_) | Datum::Bytes(_)) {
            capacity.max(len + rest)
        } else {
            go_byte_append_capacity(capacity, len + rest)
        };
        len += rest;
    }
    Ok(capacity)
}

/// Go `append` on a byte slice of capacity `capacity` growing to `new_len`.
fn go_byte_append_capacity(capacity: usize, new_len: usize) -> usize {
    if new_len <= capacity {
        return capacity;
    }
    tidb_goruntime::go_runtime::go_64_next_slice_capacity_for_element(
        new_len,
        capacity,
        1,
        tidb_goruntime::go_runtime::GoSliceElementLayout::NoPointers,
    )
}

/// Go `EncodeIndexKey(dctx, ran)`: the mem-comparable bounds of one range,
/// with the exclusion adjustments applied, encoded in the DistSQL context's
/// location (`dctx.Location`; UTC for a nil `dctx`, which `location: None`
/// stands for) and the process's collation mode.
fn encode_index_key(
    location: Option<&tidb_datatype::SessionTimeZone>,
    range: &Range,
) -> Result<(Vec<u8>, Vec<u8>), KvRequestBuildError> {
    let (mut low, mut high) = (Vec::new(), Vec::new());
    append_index_bound(&mut low, location, &range.low_val, range.low_exclude)?;
    append_index_bound(&mut high, location, &range.high_val, !range.high_exclude)?;
    Ok((low, high))
}

/// Appends one bound's mem-comparable encoding to `key`, `advance`d by Go's
/// `PrefixNext`.
fn append_index_bound(
    key: &mut Vec<u8>,
    location: Option<&tidb_datatype::SessionTimeZone>,
    values: &[Datum],
    advance: bool,
) -> Result<(), KvRequestBuildError> {
    let from = key.len();
    match location {
        Some(zone) => tidb_codec::Encoder::new(tidb_datatype::new_collation_enabled())
            .append_key_in_timezone(zone, key, values),
        None => encode_key(values).map(|encoded| key.extend_from_slice(&encoded)),
    }
    .map_err(|_| KvRequestBuildError::RangeEncoding)?;
    if advance {
        Key::advance_suffix(key, from);
    }
    Ok(())
}

/// Go `TableHandleRangesToKVRanges` for one physical table: the ranges of its
/// common handle or of its integer handle.
pub fn table_handle_ranges_to_kv_ranges(
    location: Option<&tidb_datatype::SessionTimeZone>,
    tid: i64,
    is_common_handle: bool,
    ranges: &[Range],
) -> Result<Vec<KeyRange>, KvRequestBuildError> {
    if is_common_handle {
        common_handle_ranges_to_kv_ranges(location, tid, ranges)
    } else {
        table_ranges_to_kv_ranges(tid, ranges)
    }
}

/// Go `CommonHandleRangesToKVRanges` for one physical table: each range's
/// `EncodeIndexKey` bounds under the table's record prefix.
pub fn common_handle_ranges_to_kv_ranges(
    location: Option<&tidb_datatype::SessionTimeZone>,
    table_id: i64,
    ranges: &[Range],
) -> Result<Vec<KeyRange>, KvRequestBuildError> {
    ranges
        .iter()
        .map(|range| {
            let (low, high) = encode_index_key(location, range)?;
            Ok(KeyRange {
                start_key: encode_row_key(table_id, &low).into(),
                end_key: encode_row_key(table_id, &high).into(),
            })
        })
        .collect()
}

/// Go `BuildTableRanges`: full record and public-index ranges for a
/// table/partition layout. Global indexes exist only on a partitioned table,
/// under the logical table ID, ahead of every partition's own ranges.
pub fn build_table_ranges(
    table: &TableRangeSpec,
) -> Result<Vec<KeyRange>, KvRequestBuildError> {
    if table.partition_ids.is_empty() {
        // Short path, no partition.
        return append_ranges(table, table.table_id);
    }
    let mut output = Vec::new();
    for index in table
        .indexes
        .iter()
        .filter(|index| index.public && index.global)
    {
        output.extend(
            index_ranges_to_kv_ranges(None, &[table.table_id], index.id, &full_range())?
                .into_iter()
                .flatten(),
        );
    }
    for table_id in &table.partition_ids {
        output.extend(append_ranges(table, *table_id)?);
    }
    Ok(output)
}

/// Go `appendRanges`: one physical table's full record range
/// (`FullNotNullRange` for a common handle, `FullIntRange(false)` otherwise)
/// followed by `FullRange` over each public local index.
fn append_ranges(
    table: &TableRangeSpec,
    table_id: i64,
) -> Result<Vec<KeyRange>, KvRequestBuildError> {
    let mut output = if table.common_handle {
        common_handle_ranges_to_kv_ranges(None, table_id, &full_not_null_range())?
    } else {
        table_ranges_to_kv_ranges(table_id, &full_int_range(false))?
    };
    for index in table
        .indexes
        .iter()
        .filter(|index| index.public && !index.global)
    {
        output.extend(
            index_ranges_to_kv_ranges(None, &[table_id], index.id, &full_range())?
                .into_iter()
                .flatten(),
        );
    }
    Ok(output)
}

fn int_bits(value: &Datum) -> Option<i64> {
    match value {
        Datum::Int(value) => Some(*value),
        Datum::UInt(value) => Some(*value as i64),
        _ => None,
    }
}

/// Go `SplitRangesAcrossInt64Boundary`
/// (`pkg/distsql/request_builder.go:597`): divides an UNSIGNED handle's
/// ranges at the point where the key encoding flips sign.
///
/// A row handle is encoded as a signed 64-bit integer, so an unsigned value
/// above `i64::MAX` encodes NEGATIVE and sorts, in key order, before every
/// ordinary handle. A single range spanning that point would be read as one
/// contiguous key interval and would miss everything on the far side.
///
/// The result is two range lists in the order they must be READ. When order
/// does not matter Go concatenates them into the first list and leaves the
/// second empty, which is why the signature returns a pair rather than two
/// separate calls: the caller must not reorder them itself.
///
/// Returns `(signed, unsigned)` for an ascending ordered read and
/// `(unsigned, signed)` for a descending one, because the unsigned half
/// occupies the LOWER key range.
/// Ranges with nothing past the boundary come back as they were given.
#[must_use]
pub fn split_ranges_across_int64_boundary<'r>(
    ranges: impl Into<std::borrow::Cow<'r, [Range]>>,
    keep_order: bool,
    desc: bool,
    is_common_handle: bool,
) -> (std::borrow::Cow<'r, [Range]>, Vec<Range>) {
    let ranges = ranges.into();
    /// The unsigned reading of a bound, or `None` when it is not an integer
    /// this split understands.
    fn unsigned(datum: Option<&Datum>) -> Option<u64> {
        match datum? {
            Datum::UInt(value) => Some(*value),
            Datum::Int(value) => Some(*value as u64),
            _ => None,
        }
    }
    // Go returns the ranges untouched for a common handle, an empty set, or a
    // SIGNED leading bound -- the last being how it detects that the handle is
    // not unsigned at all.
    if is_common_handle
        || ranges.is_empty()
        || matches!(ranges[0].low_val.first(), Some(Datum::Int(_)))
    {
        return (ranges, Vec::new());
    }
    let boundary = i64::MAX as u64;
    let Some(index) = ranges
        .iter()
        .position(|range| unsigned(range.high_val.first()).is_some_and(|high| high > boundary))
    else {
        // Nothing reaches past the boundary.
        return (ranges, Vec::new());
    };
    let order = |signed: Vec<Range>, mut unsigned_half: Vec<Range>| {
        if !keep_order {
            // Go appends the SIGNED half onto the unsigned one and returns a
            // single list: with no order to keep, one scan covers both.
            unsigned_half.extend(signed);
            return (unsigned_half.into(), Vec::new());
        }
        if desc {
            (unsigned_half.into(), signed)
        } else {
            (signed.into(), unsigned_half)
        }
    };
    let mut ranges = ranges.into_owned();
    let straddles = unsigned(ranges[index].low_val.first()).is_some_and(|low| low <= boundary);
    if !straddles {
        // A clean cut: every range from `index` on is wholly above the
        // boundary.
        let unsigned_half = ranges.split_off(index);
        return order(ranges, unsigned_half);
    }
    // The range at `index` spans the boundary and has to be cut in two.
    let tail = ranges.split_off(index);
    let mut signed = ranges;
    let (crossing, rest) = tail.split_first().expect("the straddling range");
    // Go skips the signed piece when the cut point is EXCLUDED at exactly
    // `MaxInt64`, because that piece would then be empty.
    if !(unsigned(crossing.low_val.first()) == Some(boundary) && crossing.low_exclude) {
        signed.push(Range {
            low_val: crossing.low_val.clone(),
            high_val: tidb_ranger::types::RangeBound::one(Datum::UInt(boundary)),
            collators: crossing.collators.clone(),
            low_exclude: crossing.low_exclude,
            high_exclude: false,
        });
    }
    let mut unsigned_half = Vec::with_capacity(rest.len() + 1);
    // ... and the unsigned piece when it is excluded at exactly
    // `MaxInt64 + 1`, for the same reason.
    if !(unsigned(crossing.high_val.first()) == Some(boundary + 1) && crossing.high_exclude) {
        unsigned_half.push(Range {
            low_val: tidb_ranger::types::RangeBound::one(Datum::UInt(boundary + 1)),
            high_val: crossing.high_val.clone(),
            collators: crossing.collators.clone(),
            low_exclude: false,
            high_exclude: crossing.high_exclude,
        });
    }
    unsigned_half.extend(rest.iter().cloned());
    order(signed, unsigned_half)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transport_binding_retains_the_builder_payload_allocation() {
        let data = vec![0x5a; 256 * 1024];
        let address = data.as_ptr();
        let mut builder = RequestBuilder::new();
        builder.set_dag_request(RequestEnvelope::new(Vec::new()), data);

        let request = builder
            .build_transport_request(Arc::new(crate::CancelHandle::default()))
            .unwrap();
        let data = request.metadata().data.as_deref().unwrap();
        assert_eq!(data.as_ptr(), address);
        assert_eq!(data.len(), 256 * 1024);

        let bound = request.bind(tidb_kv::TransportBinding::new()).unwrap();
        let analyze = request
            .bind_with_request_source(
                tidb_kv::TransportBinding::new(),
                RequestSource {
                    source_type: "stats".into(),
                    ..Default::default()
                },
            )
            .unwrap();
        for bound in [&bound, &analyze] {
            assert_eq!(
                bound.metadata_for_send().unwrap().data.as_deref(),
                Some(data)
            );
            assert_eq!(bound.metadata().data.as_deref().unwrap().as_ptr(), address);
        }
        assert!(request.metadata().request_source.source_type.is_empty());
        assert_eq!(analyze.metadata().request_source.source_type, "stats");

        assert!(matches!(
            builder.build(),
            Err(KvRequestBuildError::AlreadyBuilt)
        ));
    }

    #[test]
    fn sticky_range_error_blocks_guarded_request_family_mutations() {
        let invalid = Range {
            low_val: tidb_ranger::types::RangeBound::one(Datum::new_string_datum("not an integer")),
            high_val: tidb_ranger::types::RangeBound::one(Datum::new_string_datum("not an integer")),
            collators: tidb_ranger::types::Collators::from_iter([tidb_charset::Collation::Binary]),
            ..Range::default()
        };
        let mut builder = RequestBuilder::new();
        builder.set_table_ranges(1, &[invalid]);
        assert_eq!(builder.error, Some(KvRequestBuildError::RangeEncoding));

        builder
            .set_dag_request(RequestEnvelope::new(Vec::new()), [1, 2, 3])
            .set_analyze_request([4], IsolationLevel::ReadCommitted)
            .set_checksum_request([5]);
        assert_eq!(builder.request.request_type, RequestType::Unknown);
        assert_eq!(builder.request.data, None);
        assert!(!builder.request.cacheable);

        assert!(matches!(
            builder.build(),
            Err(KvRequestBuildError::RangeEncoding)
        ));
        assert!(matches!(
            builder.build(),
            Err(KvRequestBuildError::AlreadyBuilt)
        ));
    }
}

#[cfg(test)]
mod int64_boundary_split_tests {
    use super::*;

    const MAX: u64 = i64::MAX as u64;

    fn range(low: u64, high: u64) -> Range {
        Range {
            low_val: tidb_ranger::types::RangeBound::one(Datum::UInt(low)),
            high_val: tidb_ranger::types::RangeBound::one(Datum::UInt(high)),
            collators: tidb_ranger::types::Collators::from_iter([tidb_charset::Collation::Binary]),
            low_exclude: false,
            high_exclude: false,
        }
    }

    fn bounds(ranges: &[Range]) -> Vec<(u64, u64)> {
        ranges
            .iter()
            .map(|range| match (range.low_val.first(), range.high_val.first()) {
                (Some(Datum::UInt(low)), Some(Datum::UInt(high))) => (*low, *high),
                other => panic!("unsigned bounds, got {other:?}"),
            })
            .collect()
    }

    #[test]
    fn a_signed_leading_bound_is_left_alone() {
        // Go detects a non-unsigned handle by the leading bound's KIND and
        // returns the ranges untouched.
        let input = vec![Range {
            low_val: tidb_ranger::types::RangeBound::one(Datum::Int(1)),
            high_val: tidb_ranger::types::RangeBound::one(Datum::Int(9)),
            collators: tidb_ranger::types::Collators::from_iter([tidb_charset::Collation::Binary]),
            low_exclude: false,
            high_exclude: false,
        }];
        let (first, second) = split_ranges_across_int64_boundary(input, true, false, false);
        assert_eq!(first.len(), 1);
        assert!(second.is_empty());
    }

    #[test]
    fn a_common_handle_is_left_alone() {
        // Go's first test: a common handle has no int64 boundary to split at.
        let (first, second) =
            split_ranges_across_int64_boundary(vec![range(1, MAX + 5)], true, false, true);
        assert_eq!(bounds(&first), vec![(1, MAX + 5)]);
        assert!(second.is_empty());
    }

    #[test]
    fn ranges_below_the_boundary_are_left_alone() {
        let (first, second) =
            split_ranges_across_int64_boundary(vec![range(1, 9), range(20, MAX)], true, false, false);
        assert_eq!(bounds(&first), vec![(1, 9), (20, MAX)]);
        assert!(second.is_empty(), "nothing reaches past the boundary");
    }

    #[test]
    fn a_clean_cut_splits_between_ranges() {
        // No range straddles: the split falls between them.
        let (signed, unsigned) = split_ranges_across_int64_boundary(
            vec![range(1, 9), range(MAX + 1, MAX + 5)],
            true,
            false,
            false,
        );
        assert_eq!(bounds(&signed), vec![(1, 9)]);
        assert_eq!(bounds(&unsigned), vec![(MAX + 1, MAX + 5)]);
    }

    #[test]
    fn a_straddling_range_is_cut_at_the_boundary() {
        let (signed, unsigned) =
            split_ranges_across_int64_boundary(vec![range(1, MAX + 5)], true, false, false);
        assert_eq!(
            bounds(&signed),
            vec![(1, MAX)],
            "the signed piece ends AT i64::MAX, inclusive"
        );
        assert_eq!(
            bounds(&unsigned),
            vec![(MAX + 1, MAX + 5)],
            "and the unsigned piece starts one past it"
        );
    }

    #[test]
    fn an_empty_signed_piece_is_not_emitted() {
        // Go skips the signed half when the low bound is EXCLUSIVE at exactly
        // i64::MAX, because `(MAX, MAX]` selects nothing.
        let mut input = range(MAX, MAX + 5);
        input.low_exclude = true;
        let (signed, unsigned) = split_ranges_across_int64_boundary(vec![input], true, false, false);
        assert!(signed.is_empty(), "an empty signed piece is omitted");
        assert_eq!(bounds(&unsigned), vec![(MAX + 1, MAX + 5)]);
    }

    #[test]
    fn an_empty_unsigned_piece_is_not_emitted() {
        // The mirror image: exclusive at exactly i64::MAX + 1.
        let mut input = range(1, MAX + 1);
        input.high_exclude = true;
        let (signed, unsigned) = split_ranges_across_int64_boundary(vec![input], true, false, false);
        assert_eq!(bounds(&signed), vec![(1, MAX)]);
        assert!(unsigned.is_empty(), "an empty unsigned piece is omitted");
    }

    #[test]
    fn descending_order_reads_the_unsigned_half_first() {
        // The unsigned half occupies the LOWER key range, so a descending
        // ordered read takes it first.
        let (first, second) =
            split_ranges_across_int64_boundary(vec![range(1, MAX + 5)], true, true, false);
        assert_eq!(bounds(&first), vec![(MAX + 1, MAX + 5)]);
        assert_eq!(bounds(&second), vec![(1, MAX)]);
    }

    #[test]
    fn an_unordered_read_gets_one_list_with_the_unsigned_half_first() {
        // Go concatenates rather than returning a pair when order is free, so
        // ONE scan covers both halves -- and it puts the unsigned half first
        // because that is where the keys start.
        let (all, second) =
            split_ranges_across_int64_boundary(vec![range(1, MAX + 5)], false, false, false);
        assert_eq!(bounds(&all), vec![(MAX + 1, MAX + 5), (1, MAX)]);
        assert!(second.is_empty(), "an unordered read gets a single list");
    }
}
