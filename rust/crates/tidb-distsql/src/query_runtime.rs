// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `pkg/distsql/distsql.go`: `Select`, `SelectWithRuntimeStats`, `Analyze`
//! and `Checksum` send a built request through a store's `kv.Client` and
//! return the result over its response.

pub mod query_response;

pub use query_response::QuerySelectResult;

use tidb_datatype::{FieldType, SessionTimeZone};

use crate::{
    analyze_request_source, analyze_result_metadata, checksum_result_metadata,
    select_result_metadata, SelectInput, TransportRequest, WarningCollector,
};

/// Result-decoding state retained by one Go-shaped `selectResult`.
///
/// Field layout and warning publication travel together from the DistSQL
/// context into the sole response owner. Bundling them prevents Select and
/// SelectWithRuntimeStats from growing parallel argument lists for state that
/// has the same lifetime and consumer.
#[derive(Clone, Debug)]
pub struct QueryResultContext {
    final_field_types: Vec<FieldType>,
    time_zone: SessionTimeZone,
    warnings: WarningCollector,
}

impl QueryResultContext {
    /// Creates the decoding context for one result owner.
    #[must_use]
    pub fn new(final_field_types: Vec<FieldType>, warnings: WarningCollector) -> Self {
        Self {
            final_field_types,
            time_zone: SessionTimeZone::utc(),
            warnings,
        }
    }

    /// Uses the statement location for schema-aware timestamp decoding.
    #[must_use]
    pub fn with_time_zone(mut self, time_zone: SessionTimeZone) -> Self {
        self.time_zone = time_zone;
        self
    }
}

/// Go `distsql.Select`: sends a DAG request through `client` and returns the
/// result over its response.
pub fn select(
    client: &dyn tidb_kv::Client,
    request: &TransportRequest,
    mut input: SelectInput,
    result_context: QueryResultContext,
) -> QuerySelectResult {
    let _region = tidb_tracing::start_thread_region_ex("distsql.Select");
    input.row_len = result_context.final_field_types.len();
    QuerySelectResult::new(
        client.send(request),
        select_result_metadata(select_input_from_request(request, input)),
        result_context,
    )
}

/// Go `distsql.SelectWithRuntimeStats`: [`select`] whose result carries the
/// reader's plan ids for its runtime statistics.
pub fn select_with_runtime_stats(
    client: &dyn tidb_kv::Client,
    request: &TransportRequest,
    input: SelectInput,
    result_context: QueryResultContext,
    cop_plan_ids: impl Into<std::sync::Arc<[isize]>>,
    root_plan_id: isize,
) -> QuerySelectResult {
    let mut result = select(client, request, input, result_context);
    result.metadata.cop_plan_ids = cop_plan_ids.into();
    result.metadata.root_plan_id = Some(root_plan_id);
    result
}

/// Go `distsql.Analyze`: sends an ANALYZE request as the statistics' internal
/// source. With execution info collected (Go `collectExecDetailsForRaw`), the
/// raw responses' statistics and the request's scan-byte estimate are
/// recorded on `dctx`'s collector for `plan_id`.
pub fn analyze(
    client: &dyn tidb_kv::Client,
    request: TransportRequest,
    is_restrict: bool,
    dctx: Option<std::sync::Arc<crate::select_result_stats::DistSqlStats>>,
    plan_id: i64,
) -> QuerySelectResult {
    let request = request.with_request_source(analyze_request_source());
    let collect_execution_info = tidb_config::config_tree::config::get_global_config()
        .instance
        .enable_collect_execution_info
        .load();
    QuerySelectResult::new(
        client.send(&request),
        analyze_result_metadata(request.metadata().store_type, is_restrict),
        QueryResultContext::new(Vec::new(), WarningCollector::new()),
    )
    .with_raw_runtime_stats(dctx.filter(|_| collect_execution_info), plan_id)
}

/// Go `distsql.Checksum`: sends a checksum request, whose region responses
/// are read with `next_raw`.
pub fn checksum(client: &dyn tidb_kv::Client, request: &TransportRequest) -> QuerySelectResult {
    QuerySelectResult::new(
        client.send(request),
        checksum_result_metadata(request.metadata().store_type),
        QueryResultContext::new(Vec::new(), WarningCollector::new()),
    )
}

/// Retains caller-owned context and field metadata while taking request-owned
/// store, paging, and concurrency from the immutable built request. This
/// prevents a second transport-facing copy from silently drifting from what
/// the request builder produced.
fn select_input_from_request(request: &TransportRequest, mut input: SelectInput) -> SelectInput {
    let metadata = request.metadata();
    input.store_type = metadata.store_type;
    input.paging_enabled = metadata.paging.enabled;
    input.paging_size_bytes = metadata.paging.size_bytes;
    input.dist_sql_concurrency = u64::try_from(metadata.concurrency).unwrap_or(0);
    input
}
