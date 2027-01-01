// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Go `context.Context` for the synchronous client-go stack (Part F of the
//! go-shaped hot path plan): what client-go reads from its `ctx`, passed by
//! the caller instead of found in task-local scopes. The async request plans
//! keep their scopes ([`crate::async_util::rpc_cancellation`],
//! [`crate::async_util::background_rpc_cancellation`]); where the
//! synchronous stack hands a rare path to them it installs these values as
//! those scopes ([`Context::scope`]).

use crate::async_util::Cancellation;

/// Go `ctx`: the operation's cancellation and the store's.
#[derive(Clone, Default)]
pub struct Context {
    /// The operation's `ctx.Done()`: a killed statement, its deadline.
    cancellation: Option<Cancellation>,
    /// client-go's store context (`KVStore.ctx`) a background RPC also
    /// selects on.
    background: Option<Cancellation>,
}

impl Context {
    /// Go `context.Background()`.
    #[must_use]
    pub fn background() -> Self {
        Self::default()
    }

    /// The context of an operation the caller can cancel.
    #[must_use]
    pub fn with_cancellation(mut self, cancellation: Cancellation) -> Self {
        self.cancellation = Some(cancellation);
        self
    }

    /// The context of background work its owner can stop (Go's store ctx).
    #[must_use]
    pub fn with_background(mut self, owner: Cancellation) -> Self {
        self.background = Some(owner);
        self
    }

    /// The context the async scopes describe where the caller still runs
    /// under them.
    #[must_use]
    pub fn from_scopes() -> Self {
        Self {
            cancellation: crate::async_util::rpc_cancellation(),
            background: crate::async_util::background_rpc_cancellation(),
        }
    }

    /// Go `ctx.Err()`: cancelled or past its deadline, this context or the
    /// store's.
    pub fn err(&self) -> Option<crate::Error> {
        self.ctx_err().map(Into::into)
    }

    /// [`Self::err`] as Go's sentinel, which a value can keep and copy.
    pub(crate) fn ctx_err(&self) -> Option<gostd::context::CtxError> {
        if self.background.as_ref().is_some_and(Cancellation::is_cancelled) {
            return Some(gostd::context::CtxError::Canceled);
        }
        self.cancellation.as_ref().and_then(Cancellation::ctx_err)
    }

    /// Go `ctx.Deadline()`: the operation's; the store's scope has none.
    pub fn deadline(&self) -> Option<std::time::Instant> {
        self.cancellation.as_ref().and_then(Cancellation::deadline)
    }

    /// Go `<-ctx.Done()`: completes once either cancellation fires; never
    /// for `context.Background()`.
    pub(crate) async fn done(&self) {
        match (&self.cancellation, &self.background) {
            (None, None) => std::future::pending().await,
            (Some(own), None) => own.cancelled().await,
            (None, Some(owner)) => owner.cancelled().await,
            (Some(own), Some(owner)) => {
                tokio::select! {
                    _ = own.cancelled() => {}
                    _ = owner.cancelled() => {}
                }
            }
        }
    }

    /// Runs an async path of the client under this context's scopes.
    pub async fn scope<F: std::future::Future>(&self, future: F) -> F::Output {
        match (&self.cancellation, &self.background) {
            (None, None) => future.await,
            (Some(own), None) => crate::async_util::with_rpc_cancellation(own.clone(), future).await,
            (None, Some(owner)) => {
                crate::async_util::with_background_rpc_context(owner.clone(), future).await
            }
            (Some(own), Some(owner)) => {
                crate::async_util::with_background_rpc_context(
                    owner.clone(),
                    crate::async_util::with_rpc_cancellation(own.clone(), future),
                )
                .await
            }
        }
    }
}
