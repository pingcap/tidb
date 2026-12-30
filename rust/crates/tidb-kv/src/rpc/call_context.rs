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


//! The kv path's Go `context.Context`: client-go's interceptor value on it,
//! and the cancel scope detached execution shares with its requests.

use std::time::{Duration, Instant};

use tidb_gocontext::{CancelFunc, Context};

/// client-go `interceptorCtxKey`.
struct RpcInterceptorCtxKey;

/// The client's half of a [`CancelHandle`]'s context.
struct ClientScopeKey;

/// client-go `interceptor.WithRPCInterceptor`: `ctx` with the statement's
/// RPC interceptor bound. An unset option leaves `ctx` as it is, and so does
/// one that passes through now: Go gives a statement no `KvExecCounter` while
/// Top SQL is off.
#[must_use]
pub fn with_rpc_interceptor(ctx: &Context, interceptor: crate::option::RpcInterceptorOption) -> Context {
    match interceptor.0 {
        Some(interceptor) if !interceptor.is_passthrough() => {
            Context::with_value::<RpcInterceptorCtxKey, tikv_client::RpcInterceptorHandle>(ctx, interceptor)
        }
        _ => ctx.clone(),
    }
}

/// client-go `interceptor.GetRPCInterceptorFromCtx`.
#[must_use]
pub fn get_rpc_interceptor_from_ctx(ctx: &Context) -> Option<&tikv_client::RpcInterceptorHandle> {
    ctx.value::<RpcInterceptorCtxKey, tikv_client::RpcInterceptorHandle>()
}

/// Go `time.Until(deadline)` of `ctx.Deadline()`: the call's remaining
/// budget, `Duration::MAX` for a context with no deadline.
#[must_use]
pub fn time_until_deadline(ctx: &Context) -> Duration {
    ctx.deadline()
        .map_or(Duration::MAX, |deadline| deadline.saturating_duration_since(Instant::now()))
}

/// Runs the client-go `call` under `ctx`, the one context Go hands it: the
/// call's requests and waits end with `ctx`, by cancel or by deadline, and
/// see its trace values (the request source).
pub async fn with_client_ctx<F: std::future::Future>(ctx: &Context, call: F) -> F::Output {
    let caller = CancelHandle::under(ctx).client.clone();
    let scope = ctx.deadline().map_or_else(|| caller.clone(), |deadline| caller.with_deadline(deadline));
    let client_ctx = tikv_client::context::Context::background().with_cancellation(scope.clone());
    let call = client_ctx.scope(call);
    let call = match crate::option::trace_context(ctx) {
        Some(trace) => futures::future::Either::Left(tikv_client::trace::with_trace_context(trace.clone(), call)),
        None => futures::future::Either::Right(call),
    };
    tokio::pin!(call);
    tokio::select! {
        biased;
        output = &mut call => return output,
        () = ctx.done_async() => {}
    }
    // The deadline ends the client's scope by itself, as a deadline.
    if ctx.err() == Some(tidb_gocontext::CtxError::Canceled) {
        scope.cancel();
    }
    call.await
}

/// A `context.WithCancel` scope shared by detached execution and its
/// requests: each request takes a child (`request_child`), and cancelling
/// the scope cancels them all, as Go's derived contexts are.
pub struct CancelHandle {
    ctx: Context,
    cancel: CancelFunc,
    /// The same scope as client-go sees it (Go hands one `ctx` to both).
    client: tikv_client::async_util::Cancellation,
}

impl std::fmt::Debug for CancelHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("CancelHandle").field("ctx", &self.ctx).finish_non_exhaustive()
    }
}

impl Default for CancelHandle {
    fn default() -> Self {
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        Self { ctx, cancel, client: tikv_client::async_util::Cancellation::background().child() }
    }
}

impl CancelHandle {
    /// Go `cancel()`: this scope and every request derived from it, those
    /// already sent to a store included.
    pub fn cancel(&self) {
        self.cancel.cancel();
        self.client.cancel();
    }

    /// The scope a client-go backoffer of this request runs under.
    #[must_use]
    pub fn client(&self) -> &tikv_client::async_util::Cancellation {
        &self.client
    }

    /// Go `context.WithCancel(scope)` for one request.
    #[must_use]
    pub fn request_child(self: &std::sync::Arc<Self>) -> std::sync::Arc<Self> {
        let (ctx, cancel) = Context::with_cancel(&self.ctx);
        std::sync::Arc::new(Self { ctx, cancel, client: self.client.child() })
    }

    /// Go `ctx.Err() != nil`.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.ctx.err().is_some()
    }

    /// The scope's `context.Context`.
    #[must_use]
    pub fn context(&self) -> Context {
        self.ctx.clone()
    }

    /// [`Self::context`] for a callee that opens request scopes of its own:
    /// [`Self::under`] derives them from this one.
    #[must_use]
    pub fn caller_context(&self) -> Context {
        Context::with_value::<ClientScopeKey, tikv_client::async_util::Cancellation>(&self.ctx, self.client.clone())
    }

    /// Go `context.WithCancel(ctx)` for a callee's requests: a statement's
    /// context ([`Self::caller_context`]) ends those already sent too; any
    /// other context ends the waits between them.
    #[must_use]
    pub fn under(ctx: &Context) -> std::sync::Arc<Self> {
        let (child, cancel) = Context::with_cancel(ctx);
        let client = ctx
            .value::<ClientScopeKey, tikv_client::async_util::Cancellation>()
            .map_or_else(|| tikv_client::async_util::Cancellation::background().child(), |client| client.child());
        std::sync::Arc::new(Self { ctx: child, cancel, client })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One Go `ctx` reaches TiDB's waits and client-go's: a cancel ends both
    /// for every request derived from the scope, and a request's own cancel
    /// leaves the others.
    #[test]
    fn a_cancel_reaches_the_client_scope_of_every_request() {
        let command = std::sync::Arc::new(CancelHandle::default());
        let (first, second) = (command.request_child(), command.request_child());
        first.cancel();
        assert!(first.client().is_cancelled() && first.is_cancelled());
        assert!(!second.client().is_cancelled() && !command.client().is_cancelled());
        let callee = CancelHandle::under(&command.caller_context());
        assert!(!callee.client().is_cancelled() && !callee.is_cancelled());
        command.cancel();
        assert!(second.client().is_cancelled() && second.is_cancelled());
        assert!(callee.client().is_cancelled() && callee.is_cancelled());
    }

    /// client-go `WithRPCInterceptor` / `GetRPCInterceptorFromCtx`: the bound
    /// interceptor rides every context derived from the call; an unset option
    /// binds nothing.
    #[test]
    fn the_interceptor_rides_the_call_context() {
        let interceptor = tikv_client::new_rpc_interceptor("counter", |_target, _request, next| {
            Box::pin(async move { next().await })
                as futures::future::BoxFuture<'_, tikv_client::RpcDispatchResult>
        });
        let background = Context::background();
        assert!(get_rpc_interceptor_from_ctx(&background).is_none());
        let unset = with_rpc_interceptor(&background, crate::option::RpcInterceptorOption::default());
        assert!(get_rpc_interceptor_from_ctx(&unset).is_none());
        let bound = with_rpc_interceptor(
            &background,
            crate::option::RpcInterceptorOption::new(std::sync::Arc::clone(&interceptor)),
        );
        let (call, _cancel) = Context::with_timeout(&bound, Duration::from_secs(1));
        let found = get_rpc_interceptor_from_ctx(&call).expect("bound interceptor");
        assert!(std::sync::Arc::ptr_eq(found, &interceptor));
    }
}
