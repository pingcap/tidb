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
//! `kv.Client`, which `kv.Storage.GetClient()` hands every reader.

use std::fmt;
use std::sync::Arc;

use tidb_kv::driver::tikv_store::TikvStore;
use tidb_kv::RequestTypeSupportedChecker;

use crate::cop_paging::{start_concurrent, CopIterator, CopRuntimeConfig, NativeCopResponse};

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

/// Go `copr.CopClient`.
pub struct CopClient<S: ?Sized> {
    pub(crate) store: Arc<S>,
    pub(crate) config: CopRuntimeConfig,
}

impl<S: ?Sized> CopClient<S> {
    /// The client of `store`, whose reads take `config`'s cache and paging
    /// policy.
    pub(crate) fn new(store: Arc<S>, config: CopRuntimeConfig) -> Self {
        Self { store, config }
    }
}

impl<S: ?Sized> fmt::Debug for CopClient<S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("CopClient").finish_non_exhaustive()
    }
}

impl<S: tikv_client::PdClient + 'static> tidb_kv::Client for CopClient<TikvStore<S>> {
    fn send(&self, request: &tidb_kv::TransportRequest) -> Box<dyn tidb_kv::Response + Send> {
        // Go `Send` answers every failure as a response (`copErrorResponse`).
        (|| -> Result<Box<dyn tidb_kv::Response + Send>, String> {
            let metadata = request.metadata();
            if !matches!(
                metadata.request_type,
                tidb_kv::RequestType::Dag | tidb_kv::RequestType::Analyze | tidb_kv::RequestType::Checksum
            ) {
                return Err(format!("unsupported coprocessor request type {:?}", metadata.request_type));
            }
            let request = request.bind(tidb_kv::TransportBinding::new()).map_err(|error| format!("{error:?}"))?;
            if metadata.store_type == tidb_kv::StoreType::TiFlash && metadata.batch_cop {
                return crate::batch_coprocessor::send_batch(&self.store, &request);
            }
            let cancellation = request.request_cancellation().map_err(|error| format!("{error:?}"))?;
            let canceled = || cancellation.is_cancelled().then(|| "context canceled".to_owned()).map_or(Ok(()), Err);
            canceled()?;
            let iterator = self.build_cop_iterator(&request, metadata.clone());
            // `ctx.Err()` goes before what a canceled build answered.
            canceled()?;
            Ok(Box::new(match iterator? {
                Ok(source) => CopIterator::new(
                    source,
                    Some(start_concurrent::<NativeCopResponse<TikvStore<S>>>),
                    request.cop_lite_worker(),
                    request.session_mem_tracker(),
                ),
                Err(error) => CopIterator::failed(error.into()),
            }))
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
