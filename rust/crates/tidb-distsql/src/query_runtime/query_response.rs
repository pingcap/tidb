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

//! Pull-based ownership boundary corresponding to Go's `kv.Response` and
//! `selectResult`.

use std::sync::Arc;

use tidb_datatype::{FieldType, SessionTimeZone};

use crate::distsql_runtime::SelectResultMetadata;
use crate::select_response::SelectResponseIter;
use crate::select_result_stats::{DistSqlStats, SelectResultRuntimeStats};
use tidb_kv::QueryResponseError;
use crate::WarningCollector;

/// Pull-based raw response owner: Go's `kv.Response` (`tidb_kv::Response`)
/// with what DistSQL's `selectResult` reads off the coprocessor iterator
/// behind it.
pub trait QueryResponse: tidb_kv::Response {}

/// Every `kv.Response`: the optional hooks distsql reads (Go's type
/// assertions on `kv.Response`, e.g. `copr.CopInfo`) are the kv trait's own.
impl<R: tidb_kv::Response + ?Sized> QueryResponse for R {}


/// Go-shaped DistSQL result that owns one raw response until conversion or
/// close.
pub struct QuerySelectResult<R: QueryResponse> {
    response: Option<R>,
    metadata: SelectResultMetadata,
    final_field_types: Vec<FieldType>,
    time_zone: SessionTimeZone,
    warnings: WarningCollector,
    raw_runtime_stats: Option<RawRuntimeStats>,
    /// Go `selectResult.partialCount`: number of partial results.
    partial_count: u64,
    closed: bool,
    /// Go `selectResult.closeErr`.
    close_err: Result<(), QueryResponseError>,
}

/// Go `selectResult`'s raw-response statistics (`collectExecDetailsForRaw`).
struct RawRuntimeStats {
    /// Go `selectResult.ctx`'s statistics.
    ctx: Arc<DistSqlStats>,
    /// Go `selectResult.stats`.
    stats: Option<Box<SelectResultRuntimeStats>>,
    /// Go `scanDetailForRaw`: the request's merged scan details.
    scan_detail: tikv_client::util::ScanDetail,
}

impl<R: QueryResponse> QuerySelectResult<R> {
    pub(super) fn new(
        response: R,
        metadata: SelectResultMetadata,
        final_field_types: Vec<FieldType>,
        time_zone: SessionTimeZone,
        warnings: WarningCollector,
    ) -> Self {
        Self {
            response: Some(response),
            metadata,
            final_field_types,
            time_zone,
            warnings,
            raw_runtime_stats: None,
            partial_count: 0,
            closed: false,
            close_err: Ok(()),
        }
    }

    /// Go `distsql.Analyze`'s `collectExecDetailsForRaw: collectExecutionInfo`
    /// with `ctx: dctx` and `rootPlanID: planID`: the raw responses' statistics
    /// are recorded in `dctx` for `root_plan_id`.
    #[must_use]
    pub(super) fn with_raw_runtime_stats(mut self, dctx: Option<Arc<DistSqlStats>>, root_plan_id: i64) -> Self {
        self.metadata.root_plan_id = Some(root_plan_id as isize);
        self.raw_runtime_stats = dctx.map(|ctx| RawRuntimeStats {
            ctx,
            stats: None,
            scan_detail: tikv_client::util::ScanDetail::default(),
        });
        self
    }

    /// Go `selectResult.recordCopRuntimeStatsForRaw`: one response's
    /// coprocessor statistics, without decoding it, attributed to the root
    /// plan.
    fn record_cop_runtime_stats_for_raw(&mut self, cop_stats: &tidb_kv::ResponseRuntimeStats) {
        let Some(raw) = &mut self.raw_runtime_stats else {
            return;
        };
        let response = &self.response;
        raw.ctx.record_cop_runtime_stats_for_raw(
            &self.metadata,
            &mut raw.stats,
            &|| response.as_ref().and_then(|response| response.cop_info()),
            cop_stats,
        );
        if let Some(scan_detail) = &cop_stats.scan_detail {
            raw.scan_detail.merge(scan_detail);
        }
    }

    /// Borrows the result metadata fixed before the transport send.
    #[must_use]
    pub const fn result_metadata(&self) -> &SelectResultMetadata {
        &self.metadata
    }

    /// Pulls raw response bytes without decoding them.
    ///
    /// This is the path used by Analyze and Checksum. Runtime metadata stays
    /// attached to the subset for Select consumption and is deliberately not
    /// reinterpreted by raw callers.
    pub fn next_raw(&mut self) -> Result<Option<Vec<u8>>, QueryResponseError> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/distsql/mockNextRawError").is_some_and(|val| val.bool()) {
            return Err(QueryResponseError::Source("mockNextRawError".to_owned()));
        }
        if self.closed {
            return Ok(None);
        }
        let response = self
            .response
            .as_mut()
            .expect("an open query result owns its response");
        let next = response.next();
        self.partial_count += 1;
        match next {
            // Raw consumers own their copy; the shared buffer stays with
            // the select path, which decodes from it without copying.
            Ok(Some(subset)) => {
                if let Some(runtime) = &subset.runtime {
                    self.record_cop_runtime_stats_for_raw(runtime);
                }
                Ok(Some(subset.data.to_vec()))
            }
            Ok(None) => Ok(None),
            Err(error) => {
                if let Some(cop_stats) =
                    self.response.as_mut().and_then(|response| response.take_failed_response_stats())
                {
                    self.record_cop_runtime_stats_for_raw(&cop_stats);
                }
                Err(error)
            }
        }
    }

    /// Transfers the sole raw response owner into the existing lazy decoder.
    ///
    /// The conversion consumes `self`, so the same subset cannot be read raw
    /// and decoded, or decoded twice.
    #[must_use]
    pub fn into_select_iter(
        mut self,
        intermediate_output_types: Vec<Vec<FieldType>>,
    ) -> SelectResponseIter
    where
        R: Send + 'static,
    {
        let response = self
            .response
            .take()
            .expect("an open query result owns its response");
        self.closed = true;
        SelectResponseIter::from_query_response(
            Box::new(response),
            self.final_field_types.clone(),
            intermediate_output_types,
            self.time_zone.clone(),
            self.warnings.clone(),
            self.metadata.clone(),
        )
    }

    /// Closes the raw response owner, once.
    ///
    /// # Errors
    /// Go `Response.Close`'s error.
    pub fn close(&mut self) -> Result<(), QueryResponseError> {
        if self.closed {
            return self.close_err.clone();
        }
        self.closed = true;
        self.close_err = match &mut self.response {
            Some(response) => response.close(),
            None => Ok(()),
        };
        tidb_metrics::distsql::DISTSQL_PARTIAL_NUM.observe(self.partial_count as f64);
        if self.raw_runtime_stats.is_some() {
            let unconsumed =
                self.response.as_mut().map(|response| response.collect_unconsumed_cop_runtime_stats());
            for mut cop_stats in unconsumed.unwrap_or_default() {
                cop_stats.resp_time = std::time::Duration::ZERO;
                self.record_cop_runtime_stats_for_raw(&cop_stats);
            }
        }
        if let (Some(raw), Some(root_plan_id)) =
            (&mut self.raw_runtime_stats, self.metadata.root_plan_id.filter(|plan_id| *plan_id > 0))
        {
            let coll = &raw.ctx.runtime_stats_coll;
            if let Some(stats) = raw.stats.take() {
                coll.register_stats(root_plan_id as i64, stats);
            }
            // One logical Analyze request's scan-byte estimate, from its
            // merged raw scan details.
            if let Some(scan_bytes) = tidb_execdetails::runtime_stats::estimate_scan_bytes(
                raw.scan_detail.total_keys,
                raw.scan_detail.processed_keys,
                raw.scan_detail.processed_keys_size,
                raw.scan_detail.total_keys_size,
            ) {
                coll.record_analyze_scan_bytes(root_plan_id as i64, scan_bytes);
            }
        }
        self.close_err.clone()
    }

    /// Reports whether this result has closed or transferred its response.
    #[must_use]
    pub const fn is_closed(&self) -> bool {
        self.closed
    }
}

impl<R: QueryResponse> Drop for QuerySelectResult<R> {
    fn drop(&mut self) {
        let _ = self.close();
    }
}
