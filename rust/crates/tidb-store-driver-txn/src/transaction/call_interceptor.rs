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

//! Go's `ctx` on a transaction's RPCs, as an RPC interceptor on the
//! client-rust transaction: each physical request of the current call --
//! reads, lock and commit RPCs, their retries and the lock resolution they
//! trigger -- fails once the call is cancelled or past its deadline, is
//! bounded by the time left, and is counted by TiDB's TopSQL KV-exec counter
//! (Go `KvExecCounter.RPCInterceptor`). Work client-rust detaches from the
//! call (secondary commits, keep-alive) runs without it, as client-go runs it
//! on `store.Ctx()`.
//!
//! It also records the pages a scan's regions answered, for ANALYZE's
//! per-region fragments.

use std::any::Any;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError};
use tidb_goruntime::sync::Mutex;
use std::time::Duration;

use futures::future::BoxFuture;
use tikv_client::proto::kvrpcpb;
use tikv_client::tikv::Request;
use tikv_client::{RpcDispatchResult, RpcInterceptor, RpcNext, RpcNextBlocking};


/// One page a scan's region answered.
#[derive(Clone, Debug)]
pub(crate) struct ScanPage {
    pub(crate) region: tikv_client::RegionVerId,
    pub(crate) end_key: Vec<u8>,
    pub(crate) pairs: Vec<(Vec<u8>, Vec<u8>)>,
}

/// The transaction's current call and scan-page capture, shared with its
/// interceptor.
#[derive(Clone, Default)]
pub(crate) struct CallSlot(Arc<CallSlotState>);

/// What [`CallSlot`]'s handles share: one allocation per transaction.
/// The bound call with what every RPC asks of it, found once when it is
/// bound: its deadline and its RPC interceptor are fixed when the context
/// is made, and walking its value chain per RPC was the slot's cost.
#[derive(Clone)]
struct BoundCall {
    context: tidb_gocontext::Context,
    deadline: Option<std::time::Instant>,
    interceptor: Option<tikv_client::RpcInterceptorHandle>,
}

impl BoundCall {
    /// Go `time.Until(ctx.Deadline())`, `Duration::MAX` with no deadline.
    fn remaining(&self) -> Duration {
        self.deadline
            .map_or(Duration::MAX, |deadline| deadline.saturating_duration_since(std::time::Instant::now()))
    }
}

#[derive(Default)]
pub(crate) struct CallSlotState {
    call: Mutex<Option<BoundCall>>,
    pages: Mutex<Option<Vec<ScanPage>>>,
    capturing_pages: AtomicBool,
}

impl std::ops::Deref for CallSlot {
    type Target = CallSlotState;

    fn deref(&self) -> &CallSlotState {
        &self.0
    }
}

impl CallSlot {
    /// Binds the RPCs that follow to `call`.
    pub(crate) fn set(&self, call: &tidb_gocontext::Context) {
        let bound = BoundCall {
            context: call.clone(),
            deadline: call.deadline(),
            interceptor: tidb_kv::rpc::get_rpc_interceptor_from_ctx(call).cloned(),
        };
        *self.call.lock().unwrap_or_else(PoisonError::into_inner) = Some(bound);
    }

    /// Starts (`true`) or stops recording scan pages, returning what was
    /// recorded.
    pub(crate) fn capture_scan_pages(&self, capture: bool) -> Vec<ScanPage> {
        let mut pages = self.pages.lock().unwrap_or_else(PoisonError::into_inner);
        let recorded = pages.take().unwrap_or_default();
        if capture {
            *pages = Some(Vec::new());
            self.capturing_pages.store(true, Ordering::Release);
        } else {
            self.capturing_pages.store(false, Ordering::Release);
        }
        recorded
    }

    /// The interceptor that enforces the bound call.
    pub(crate) fn interceptor(&self) -> tikv_client::RpcInterceptorHandle {
        // The shared state is the interceptor: no allocation per call.
        Arc::clone(&self.0) as tikv_client::RpcInterceptorHandle
    }
}

fn deadline_exceeded() -> tikv_client::Error {
    tikv_client::Error::StringError("context deadline exceeded".to_owned())
}

impl CallSlotState {
    fn record_page(&self, request: &dyn Request, result: &RpcDispatchResult) {
        if !self.capturing_pages.load(Ordering::Acquire) {
            return;
        }
        let mut pages = self.pages.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(pages) = pages.as_mut() else {
            return;
        };
        let Ok(response) = result else {
            return;
        };
        let response = response.as_ref() as &dyn Any;
        let page = if let Some(scan) = request.as_any().downcast_ref::<kvrpcpb::ScanRequest>() {
            let Some(response) = response.downcast_ref::<kvrpcpb::ScanResponse>() else {
                return;
            };
            if response.region_error.is_some() || response.error.is_some() {
                return;
            }
            (
                scan.context.as_ref(),
                scan.end_key.clone(),
                response
                    .pairs
                    .iter()
                    .filter(|pair| pair.error.is_none())
                    .map(|pair| (pair.key.clone(), pair.value.clone()))
                    .collect(),
            )
        } else if let Some(get) = request.as_any().downcast_ref::<kvrpcpb::GetRequest>() {
            // A scan pair met a lock: Go's scanner resolves it and reads the
            // key again with a point Get (`scanner.go` `getData`), whose
            // answer serves the row.
            let Some(response) = response.downcast_ref::<kvrpcpb::GetResponse>() else {
                return;
            };
            if response.region_error.is_some() || response.error.is_some() || response.not_found {
                return;
            }
            (
                get.context.as_ref(),
                Vec::new(),
                vec![(get.key.clone(), response.value.clone())],
            )
        } else {
            return;
        };
        let (context, end_key, pairs) = page;
        let context = context.cloned().unwrap_or_default();
        let epoch = context.region_epoch.unwrap_or_default();
        pages.push(ScanPage {
            region: tikv_client::tikv::new_region_ver_id(
                context.region_id,
                epoch.conf_ver,
                epoch.version,
            ),
            end_key,
            pairs,
        });
    }
}

/// The interceptor a [`CallSlot`] hands out is its own shared state.
impl RpcInterceptor for CallSlotState {
    fn name(&self) -> &str {
        "tidb-call-context"
    }

    fn is_passthrough(&self) -> bool {
        if self.capturing_pages.load(Ordering::Acquire) {
            return false;
        }
        let guard = self.call.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(call) = guard.as_ref() else {
            return true;
        };
        if call.deadline.is_some() || call.context.err().is_some() {
            return false;
        }
        call.interceptor.as_ref().is_none_or(|interceptor| interceptor.is_passthrough())
    }

    fn wrap<'a>(
        &'a self,
        target: &'a str,
        request: &'a dyn Request,
        next: RpcNext<'a>,
    ) -> BoxFuture<'a, RpcDispatchResult> {
        Box::pin(async move {
            let call = self
                .call
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            let result = match call {
                None => next().await,
                Some(call) => {
                    if let Some(err) = call.context.err() {
                        return Err(match err {
                            tidb_gocontext::CtxError::DeadlineExceeded => deadline_exceeded(),
                            tidb_gocontext::CtxError::Canceled => {
                                tikv_client::Error::ContextCanceled
                            }
                        });
                    }
                    let remaining = call.remaining();
                    if remaining.is_zero() {
                        return Err(deadline_exceeded());
                    }
                    // Go `txn.SetOption(kv.RPCInterceptor, ...)`: the
                    // statement's interceptor (TopSQL's KV execution
                    // counter) runs around the send.
                    match call.interceptor.as_ref()
                        .filter(|interceptor| !interceptor.is_passthrough())
                    {
                        None => {
                            if remaining == Duration::MAX {
                                next().await
                            } else {
                                with_deadline(remaining, next()).await
                            }
                        }
                        Some(interceptor) => {
                            let send: RpcNext<'_> = if remaining == Duration::MAX {
                                Arc::new(move || next())
                            } else {
                                Arc::new(move || {
                                    let next = next.clone();
                                    Box::pin(async move { with_deadline(remaining, next()).await })
                                        as BoxFuture<'_, RpcDispatchResult>
                                })
                            };
                            interceptor.wrap(target, request, send).await
                        }
                    }
                }
            };
            self.record_page(request, &result);
            result
        })
    }

    /// The synchronous form needs every active part synchronous too: the
    /// statement's own interceptor (TopSQL's KV execution counter) when it
    /// is not a pass-through.
    fn supports_blocking(&self) -> bool {
        let guard = self.call.lock().unwrap_or_else(PoisonError::into_inner);
        guard.as_ref().is_none_or(|call| {
            call.interceptor
                .as_ref()
                .is_none_or(|interceptor| interceptor.is_passthrough() || interceptor.supports_blocking())
        })
    }

    /// [`Self::wrap`] on the caller's goroutine: the call's deadline bounds
    /// the send through the goroutine's RPC deadline
    /// ([`tikv_client::go::with_rpc_deadline_blocking`]), whose expiry is the
    /// same `context deadline exceeded` the async wrap answers.
    fn wrap_blocking(&self, target: &str, request: &dyn Request, next: RpcNextBlocking<'_>) -> RpcDispatchResult {
        let call = self
            .call
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let result = match call {
            None => next(),
            Some(call) => {
                if let Some(err) = call.context.err() {
                    return Err(match err {
                        tidb_gocontext::CtxError::DeadlineExceeded => deadline_exceeded(),
                        tidb_gocontext::CtxError::Canceled => tikv_client::Error::ContextCanceled,
                    });
                }
                let remaining = call.remaining();
                if remaining.is_zero() {
                    return Err(deadline_exceeded());
                }
                let bounded = || match std::time::Instant::now().checked_add(remaining) {
                    Some(deadline) if remaining != Duration::MAX => {
                        tikv_client::go::with_rpc_deadline_blocking(deadline, next).map_err(|error| {
                            if matches!(error, tikv_client::Error::ContextDeadlineExceeded)
                                && std::time::Instant::now() >= deadline
                            {
                                deadline_exceeded()
                            } else {
                                error
                            }
                        })
                    }
                    _ => next(),
                };
                match call.interceptor.as_ref()
                    .filter(|interceptor| !interceptor.is_passthrough())
                {
                    None => bounded(),
                    Some(interceptor) => interceptor.wrap_blocking(target, request, &bounded),
                }
            }
        };
        self.record_page(request, &result);
        result
    }
}

/// Go's RPC under a context deadline `remaining` away: the call, or
/// `DeadlineExceeded` once it passes. A Go timer (`tikv_client::go::timer`):
/// arming one per RPC on the runtime's wheel would wake the runtime's
/// driver whenever it is the earliest.
async fn with_deadline(
    remaining: Duration,
    call: impl std::future::Future<Output = RpcDispatchResult>,
) -> RpcDispatchResult {
    match tikv_client::util::monotonic::Instant::now().checked_add(remaining) {
        Some(deadline) => tikv_client::go::timer::timeout_at(deadline, call)
            .await
            .unwrap_or_else(|| Err(deadline_exceeded())),
        None => call.await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The synchronous form bounds the send by the call's deadline through
    /// the goroutine's RPC deadline, and answers its expiry as the async
    /// form does.
    #[test]
    fn call_interceptor_bounds_a_synchronous_send_by_the_call_deadline() {
        let slot = CallSlot::default();
        let interceptor = slot.interceptor();
        let request = kvrpcpb::GetRequest::default();
        let plain = tidb_gocontext::Context::background();
        slot.set(&plain);
        assert!(interceptor.supports_blocking());
        let unbounded = || {
            assert!(tikv_client::go::rpc_deadline().is_none(), "a call without a deadline bounds nothing");
            Ok(Box::new(kvrpcpb::GetResponse::default()) as Box<dyn Any>)
        };
        assert!(interceptor.wrap_blocking("store", &request, &unbounded).is_ok());

        let (deadline_ctx, _cancel) = tidb_gocontext::Context::with_timeout(&plain, Duration::from_millis(30));
        slot.set(&deadline_ctx);
        assert!(interceptor.supports_blocking());
        let expired = || {
            assert!(tikv_client::go::rpc_deadline().is_some(), "the call's deadline bounds the send");
            std::thread::sleep(Duration::from_millis(60));
            Err(tikv_client::Error::ContextDeadlineExceeded)
        };
        let error = interceptor.wrap_blocking("store", &request, &expired).unwrap_err();
        assert_eq!(error.to_string(), deadline_exceeded().to_string());
        assert!(tikv_client::go::rpc_deadline().is_none(), "the scope ends with the send");
    }

    #[test]
    fn call_interceptor_passthrough_reacts_to_cancel_deadline_interceptor_and_capture() {
        let slot = CallSlot::default();
        let interceptor = slot.interceptor();
        assert!(interceptor.is_passthrough());

        let plain = tidb_gocontext::Context::background();
        let (ctx, cancel) = tidb_gocontext::Context::with_cancel(&plain);
        slot.set(&ctx);
        assert!(interceptor.is_passthrough());

        cancel.cancel();
        assert!(!interceptor.is_passthrough());

        let (deadline_ctx, _cancel_deadline) =
            tidb_gocontext::Context::with_timeout(&plain, Duration::from_secs(30));
        slot.set(&deadline_ctx);
        assert!(!interceptor.is_passthrough());

        slot.set(&plain);
        assert!(interceptor.is_passthrough());

        let passthrough_inner = tidb_kv::RpcInterceptorOption::new(
            tikv_client::new_rpc_interceptor_with_passthrough(
                "noop",
                || true,
                |_, _, next| next(),
            ),
        );
        let ctx_with_passthrough =
            tidb_kv::rpc::with_rpc_interceptor(&plain, passthrough_inner);
        slot.set(&ctx_with_passthrough);
        assert!(interceptor.is_passthrough());

        let active_inner = tidb_kv::RpcInterceptorOption::new(
            tikv_client::new_rpc_interceptor("active", |_, _, next| next()),
        );
        let ctx_with_active = tidb_kv::rpc::with_rpc_interceptor(&plain, active_inner);
        slot.set(&ctx_with_active);
        assert!(!interceptor.is_passthrough());

        slot.set(&plain);
        assert!(interceptor.is_passthrough());
        let _ = slot.capture_scan_pages(true);
        assert!(!interceptor.is_passthrough());
        let _ = slot.capture_scan_pages(false);
        assert!(interceptor.is_passthrough());
    }

    #[test]
    fn call_interceptor_distinguishes_deadline_exceeded_from_cancel() {
        let slot = CallSlot::default();
        let interceptor = slot.interceptor();
        let req = kvrpcpb::GetRequest::default();
        let next: RpcNext<'_> = Arc::new(|| {
            Box::pin(async {
                Err(tikv_client::Error::StringError(
                    "next should not run when context is already done".to_owned(),
                ))
            })
        });

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("build tokio runtime");

        // An expired timeout context must report "context deadline exceeded",
        // not "context canceled".
        let (expired_ctx, _cancel_expired) = tidb_gocontext::Context::with_timeout(
            &tidb_gocontext::Context::background(),
            Duration::from_millis(1),
        );
        std::thread::sleep(Duration::from_millis(10));
        assert_eq!(expired_ctx.err(), Some(tidb_gocontext::CtxError::DeadlineExceeded));
        slot.set(&expired_ctx);
        let err = rt
            .block_on(interceptor.wrap("tikv:20160", &req, next.clone()))
            .expect_err("expired timeout must fail");
        assert_eq!(err.to_string(), "context deadline exceeded");

        // An explicitly canceled context must still report Error::ContextCanceled.
        let (canceled_ctx, cancel) =
            tidb_gocontext::Context::with_cancel(&tidb_gocontext::Context::background());
        cancel.cancel();
        slot.set(&canceled_ctx);
        let err = rt
            .block_on(interceptor.wrap("tikv:20160", &req, next))
            .expect_err("canceled context must fail");
        assert!(matches!(err, tikv_client::Error::ContextCanceled), "{err:?}");
    }
}
