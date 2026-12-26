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

//! Go `copr.CopClient` (`pkg/store/copr/coprocessor.go`): the node's
//! `kv.Client`, which `kv.Storage.GetClient()` hands every reader. Each send
//! opens a worker-local transport over the node's process authority and
//! sends the already-built request through it.

use std::fmt;
use std::sync::Arc;

use crate::query_transport::{send_request, QueryOperation, QueryTransport};
use tidb_kv::TransportRequest;
use tidb_kv::RequestTypeSupportedChecker;

/// Go `CopNextMaxBackoff`, in milliseconds: a task's backoff budget, shared
/// by its sends, its region-miss rebuilds and its lock resolution.
pub const COP_NEXT_MAX_BACKOFF: u64 = 20_000;

/// Go `backoff.NewBackofferWithVars(ctx, maxSleep, vars)`: nil vars are
/// client-go's `kv.DefaultVars`.
pub fn new_backoffer_with_vars(
    cancellation: tikv_client::async_util::Cancellation,
    max_sleep: u64,
    vars: Option<Arc<tikv_client::Variables>>,
) -> tikv_client::tikv::Backoffer {
    match vars {
        Some(vars) => tikv_client::tikv::Backoffer::with_variables(cancellation, max_sleep, vars),
        None => tikv_client::tikv::Backoffer::with_variables(cancellation, max_sleep, tikv_client::kv::default_variables()),
    }
}

/// The error of a read whose scope was cancelled: the kill's own where one is
/// pending (Go `NormalizeStmtCancellationError`), else `ctx.Err()`.
pub(crate) fn cancelled_error(vars: Option<&tikv_client::Variables>) -> tidb_kv::QueryResponseError {
    match vars.map_or(0, |vars| vars.killed.load(std::sync::atomic::Ordering::Acquire)) {
        0 => tidb_kv::QueryResponseError::Cancelled,
        signal => crate::cop_paging::killed_error(signal).into(),
    }
}

/// Builds one worker-local query transport from process-owned shared handles.
///
/// An implementation may retain the unique process lifecycle owners together
/// with their cloneable request/cache handles, but it must give a session only
/// the handles. In particular, opening a session must not connect another PD
/// client, create a region cache, start a maintenance worker, or start a tonic
/// runtime. The returned transport deliberately has no `Send` bound because
/// the fixed server worker creates and consumes it on one thread.
///
/// The production implementation reads through the node's client-rust store
/// (`NativeCopTransport` over `TikvStore`).
pub trait RealTiKvSessionTransportFactory: Send + Sync {
    /// Worker-local transport type created for one admitted connection.
    type Transport: QueryTransport;

    /// Creates query-local state over the already-running process authority.
    fn open_session_transport(&self) -> Result<Self::Transport, String>;

    /// Go `CopClient.sendBatch` over the factory's store.
    ///
    /// # Errors
    /// Go's `copErrorResponse`; a factory without a TiFlash-capable store
    /// refuses.
    fn send_batch(
        &self,
        _request: &TransportRequest,
    ) -> Result<Box<dyn tidb_kv::Response + Send>, String> {
        Err("batch coprocessor is not supported by this store".to_owned())
    }
}

/// Go `copr.CopClient` over the node's transport factory.
pub struct CopClient<F> {
    factory: Arc<F>,
}

impl<F> CopClient<F> {
    /// The client over an already-running transport factory.
    #[must_use]
    pub fn new(factory: Arc<F>) -> Self {
        Self { factory }
    }
}

impl<F> fmt::Debug for CopClient<F> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("CopClient").finish_non_exhaustive()
    }
}

impl<F> tidb_kv::Client for CopClient<F>
where
    F: RealTiKvSessionTransportFactory + 'static,
    <F::Transport as QueryTransport>::Response: Send + 'static,
{
    fn send(&self, request: &tidb_kv::TransportRequest) -> Box<dyn tidb_kv::Response + Send> {
        // Go `Send` answers every failure as a response (`copErrorResponse`).
        (|| -> Result<Box<dyn tidb_kv::Response + Send>, String> {
        let operation = QueryOperation::for_request_type(request.metadata().request_type).ok_or_else(|| {
            format!(
                "unsupported coprocessor request type {:?}",
                request.metadata().request_type
            )
        })?;
        // Go `CopClient.Send`: `if req.StoreType == kv.TiFlash && req.BatchCop {
        // return c.sendBatch(ctx, req, vars, option) }`.
        if request.metadata().store_type == tidb_kv::StoreType::TiFlash
            && request.metadata().batch_cop
        {
            let bound = request
                .bind(tidb_kv::TransportBinding::new())
                .map_err(|error| format!("{error:?}"))?;
            return self.factory.send_batch(&bound);
        }
        let mut transport = self.factory.open_session_transport()?;
        let response = send_request(&mut transport, request, operation, None, None)
            .map_err(|error| error.to_string())?;
        Ok(Box::new(response))
    })()
        .unwrap_or_else(|error| tidb_kv::CopErrorResponse::boxed(tidb_kv::QueryResponseError::Source(error)))
    }

    fn is_request_type_supported(&self, request_type: i64, sub_type: i64) -> bool {
        RequestTypeSupportedChecker.is_request_type_supported(request_type, sub_type)
    }
}

#[cfg(test)]
mod backoffer_tests {
    /// Go `NewBackofferWithVars(ctx, copBuildTaskMaxBackoff, nil)`: nil vars
    /// are `kv.DefaultVars`, whose `BackOffWeight` (2) scales the budget;
    /// a request's vars scale it by their own weight.
    #[test]
    fn nil_vars_are_client_go_default_vars() {
        let bo = super::new_backoffer_with_vars(Default::default(), crate::batch_cop_tasks::COP_BUILD_TASK_MAX_BACKOFF, None);
        assert_eq!(bo.max_sleep_ms(), 10_000);
        let vars = tikv_client::Variables {
            backoff_weight: 3,
            ..Default::default()
        };
        let bo = super::new_backoffer_with_vars(Default::default(), super::COP_NEXT_MAX_BACKOFF, Some(std::sync::Arc::new(vars)));
        assert_eq!(bo.max_sleep_ms(), 60_000);
    }
}
