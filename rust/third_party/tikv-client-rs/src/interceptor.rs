// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Decorators for TiKV RPC dispatch.
//!
//! An interceptor receives the target address and the request immediately before
//! the client sends it. It may run logic around, replace, or skip the following
//! dispatch. Interceptors attached to a transaction execute for every physical
//! TiKV RPC, including retries and lock-resolution requests.

use std::any::Any;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures::future::BoxFuture;

use crate::store::Request;
use crate::Result;

/// Result produced by a transport dispatch before it is decoded for its typed request.
pub type RpcDispatchResult = Result<Box<dyn Any>>;

/// The remaining RPC dispatch in an interceptor chain.
///
/// Like client-go's function value, the continuation may be skipped, called
/// once, or called multiple times by an interceptor.
pub type RpcNext<'a> = Arc<dyn Fn() -> BoxFuture<'a, RpcDispatchResult> + Send + Sync + 'a>;

/// The remaining RPC dispatch of a synchronous chain (Part F of the
/// go-shaped hot path plan): client-go's `RPCInterceptorFunc`, a plain
/// function the interceptor calls on the caller's goroutine.
pub type RpcNextBlocking<'a> = &'a (dyn Fn() -> RpcDispatchResult + Sync + 'a);

/// A decorator for an RPC sent to TiKV.
///
/// Implementations normally call `next` once and perform work before and after
/// awaiting it. They may instead return their own response or error.
#[doc(hidden)]
pub trait RpcInterceptorAny: Any {
    #[doc(hidden)]
    fn rpc_interceptor_as_any(&self) -> &dyn Any;
}

impl<T: Any> RpcInterceptorAny for T {
    fn rpc_interceptor_as_any(&self) -> &dyn Any {
        self
    }
}

pub trait RpcInterceptor: Send + Sync + RpcInterceptorAny {
    /// Stable name used when linking chains. A later interceptor with the same
    /// name replaces an earlier one.
    fn name(&self) -> &str;

    /// Downcasting hook used to flatten linked interceptor chains.
    ///
    /// This has a default implementation so downstream interceptors only need
    /// to implement client-go's public `Name` and `Wrap` contract.
    #[doc(hidden)]
    fn as_any(&self) -> &dyn Any {
        self.rpc_interceptor_as_any()
    }

    /// Returns `true` when this interceptor is currently a pass-through no-op
    /// (for example, an observability counter whose global switch is disabled).
    fn is_passthrough(&self) -> bool {
        false
    }

    /// Run this interceptor around `next`.
    fn wrap<'a>(
        &'a self,
        target: &'a str,
        request: &'a dyn Request,
        next: RpcNext<'a>,
    ) -> BoxFuture<'a, RpcDispatchResult>;

    /// Whether [`Self::wrap_blocking`] does what [`Self::wrap`] does. An
    /// interceptor that bounds `next` in time (a deadline around the async
    /// call) cannot bound a synchronous one, so the default is `false` and
    /// such a send keeps the async attempt.
    fn supports_blocking(&self) -> bool {
        false
    }

    /// [`Self::wrap`] on the caller's goroutine around a synchronous `next`
    /// (client-go's `Wrap(next RPCInterceptorFunc)`). The default runs the
    /// async wrap around it, waited for.
    fn wrap_blocking(&self, target: &str, request: &dyn Request, next: RpcNextBlocking<'_>) -> RpcDispatchResult {
        crate::go::block_on(self.wrap(
            target,
            request,
            Arc::new(move || Box::pin(async move { next() }) as BoxFuture<'_, RpcDispatchResult>),
        ))
    }
}

/// Shared interceptor handle accepted by transaction configuration methods.
pub type RpcInterceptorHandle = Arc<dyn RpcInterceptor>;


/// One allocation: the name is borrowed when static and the function is
/// held inline (the handle's `Arc` already shares it).
struct FunctionRpcInterceptor<F> {
    name: std::borrow::Cow<'static, str>,
    function: F,
}

impl<F> RpcInterceptor for FunctionRpcInterceptor<F>
where
    F: for<'a> Fn(&'a str, &'a dyn Request, RpcNext<'a>) -> BoxFuture<'a, RpcDispatchResult>
        + Send
        + Sync
        + 'static,
{
    fn name(&self) -> &str {
        &self.name
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn wrap<'a>(
        &'a self,
        target: &'a str,
        request: &'a dyn Request,
        next: RpcNext<'a>,
    ) -> BoxFuture<'a, RpcDispatchResult> {
        (self.function)(target, request, next)
    }
}

/// Construct an interceptor from an async wrapping function.
///
/// The closure must return a boxed future so it can borrow the request and
/// continuation for the duration of the dispatch:
///
/// ```rust
/// # use futures::future::BoxFuture;
/// # use tikv_client::{new_rpc_interceptor, RpcDispatchResult};
/// let interceptor = new_rpc_interceptor("log", |target, request, next| {
///     Box::pin(async move {
///         
///         next().await
///     }) as BoxFuture<'_, RpcDispatchResult>
/// });
/// ```
pub fn new_rpc_interceptor<F>(name: impl Into<std::borrow::Cow<'static, str>>, function: F) -> RpcInterceptorHandle
where
    F: for<'a> Fn(&'a str, &'a dyn Request, RpcNext<'a>) -> BoxFuture<'a, RpcDispatchResult>
        + Send
        + Sync
        + 'static,
{
    Arc::new(FunctionRpcInterceptor {
        name: name.into(),
        function,
    })
}

struct ConditionalRpcInterceptor<P, F> {
    name: &'static str,
    is_passthrough: P,
    /// Held inline: the interceptor is already one allocation.
    function: F,
}

impl<P, F> RpcInterceptor for ConditionalRpcInterceptor<P, F>
where
    P: Fn() -> bool + Send + Sync + 'static,
    F: for<'a> Fn(&'a str, &'a dyn Request, RpcNext<'a>) -> BoxFuture<'a, RpcDispatchResult>
        + Send
        + Sync
        + 'static,
{
    fn name(&self) -> &str {
        self.name
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn is_passthrough(&self) -> bool {
        (self.is_passthrough)()
    }

    fn wrap<'a>(
        &'a self,
        target: &'a str,
        request: &'a dyn Request,
        next: RpcNext<'a>,
    ) -> BoxFuture<'a, RpcDispatchResult> {
        (self.function)(target, request, next)
    }
}

/// Build a named RPC interceptor with a dynamic pass-through predicate so hot
/// dispatch paths can avoid closure/future boxing while the interceptor is off.
pub fn new_rpc_interceptor_with_passthrough<P, F>(
    name: &'static str,
    is_passthrough: P,
    function: F,
) -> RpcInterceptorHandle
where
    P: Fn() -> bool + Send + Sync + 'static,
    F: for<'a> Fn(&'a str, &'a dyn Request, RpcNext<'a>) -> BoxFuture<'a, RpcDispatchResult>
        + Send
        + Sync
        + 'static,
{
    Arc::new(ConditionalRpcInterceptor {
        name,
        is_passthrough,
        function,
    })
}

/// The context key client-go's `interceptor.WithRPCInterceptor` binds under.
struct RpcInterceptorCtxKey;

/// client-go `interceptor.WithRPCInterceptor`: a derived context whose RPCs
/// run inside `interceptor`, chained after the interceptor the context
/// already carries (`ChainRPCInterceptors(existing, interceptor)`).
#[must_use]
pub fn with_rpc_interceptor(
    ctx: &crate::trace::TraceContext,
    interceptor: RpcInterceptorHandle,
) -> crate::trace::TraceContext {
    let mut chain = get_rpc_interceptor_from_ctx(ctx).unwrap_or_default();
    chain.link(interceptor);
    ctx.with_value::<RpcInterceptorCtxKey, RpcInterceptorChain>(chain)
}

/// client-go `interceptor.GetRPCInterceptorFromCtx`: the interceptor bound by
/// [`with_rpc_interceptor`], or `None`.
#[must_use]
pub fn get_rpc_interceptor_from_ctx(
    ctx: &crate::trace::TraceContext,
) -> Option<RpcInterceptorChain> {
    ctx.value::<RpcInterceptorCtxKey, RpcInterceptorChain>().cloned()
}

/// A named, ordered collection of RPC interceptors.
///
/// Link order is execution order on entry: `first` executes before `second`,
/// and returns after it. Names are unique; linking a duplicate replaces its
/// earlier entry. Linking another chain flattens it.
///
/// The list is shared between clones and copied when one of them links, so
/// handing a chain to every request (a snapshot's to each of its reads) is a
/// reference-count increment.
#[derive(Clone, Default)]
pub struct RpcInterceptorChain {
    /// Shared by clones (a transaction and its snapshot each hold the
    /// chain) and copied on a change; `None` is the empty chain.
    /// A lone interceptor -- a read's own call slot, the common chain -- is
    /// held inline; a longer list is one allocation, built at its exact
    /// length by each link.
    interceptors: Links,
    /// A snapshot read's per-RPC accounting, run by the sender around the
    /// transport call (inside every linked interceptor); not an interceptor,
    /// so it neither counts in [`Self::len`] nor stops the chain being a
    /// pass-through, and linking this chain into another does not carry it.
    snapshot_read: Option<crate::transaction::SnapshotReadHook>,
    /// A commit's undetermined-prewrite tracking, run by the sender around
    /// the whole send (outside every linked interceptor); like
    /// `snapshot_read`, not an interceptor.
    prewrite_ambiguity: Option<crate::transaction::PrewriteAmbiguityHook>,
}

/// [`RpcInterceptorChain`]'s linked interceptors, in link order.
#[derive(Clone, Default)]
enum Links {
    #[default]
    None,
    One(RpcInterceptorHandle),
    Many(Arc<[RpcInterceptorHandle]>),
}

impl RpcInterceptorChain {
    /// Create an empty chain.
    pub fn new() -> Self {
        Self::default()
    }

    /// The linked interceptors, in link order.
    fn interceptors(&self) -> &[RpcInterceptorHandle] {
        match &self.interceptors {
            Links::None => &[],
            Links::One(interceptor) => std::slice::from_ref(interceptor),
            Links::Many(interceptors) => interceptors,
        }
    }

    /// Number of linked interceptors.
    pub fn len(&self) -> usize {
        self.interceptors().len()
    }

    /// Whether this chain has no interceptors.
    pub fn is_empty(&self) -> bool {
        self.interceptors().is_empty()
    }

    /// Whether every linked interceptor is currently a pass-through no-op.
    pub fn is_passthrough(&self) -> bool {
        self.interceptors().iter().all(|interceptor| interceptor.is_passthrough())
    }

    pub(crate) fn set_snapshot_read(&mut self, hook: crate::transaction::SnapshotReadHook) {
        self.snapshot_read = Some(hook);
    }

    pub(crate) fn snapshot_read(&self) -> Option<&crate::transaction::SnapshotReadHook> {
        self.snapshot_read.as_ref()
    }

    pub(crate) fn set_prewrite_ambiguity(&mut self, hook: crate::transaction::PrewriteAmbiguityHook) {
        self.prewrite_ambiguity = Some(hook);
    }

    pub(crate) fn prewrite_ambiguity(&self) -> Option<&crate::transaction::PrewriteAmbiguityHook> {
        self.prewrite_ambiguity.as_ref()
    }

    /// Link an interceptor, replacing a prior interceptor with the same name.
    pub fn link(&mut self, interceptor: RpcInterceptorHandle) -> &mut Self {
        if let Some(chain) = interceptor.as_any().downcast_ref::<RpcInterceptorChain>() {
            for interceptor in chain.interceptors().iter().cloned() {
                self.link(interceptor);
            }
            return self;
        }
        // A same-named interceptor is replaced: it leaves its place and the
        // new one goes last.
        let current = self.interceptors();
        if current.is_empty() {
            self.interceptors = Links::One(interceptor);
            return self;
        }
        let next: Arc<[RpcInterceptorHandle]> =
            if current.iter().any(|existing| existing.name() == interceptor.name()) {
                let name = interceptor.name().to_owned();
                current
                    .iter()
                    .filter(|existing| existing.name() != name)
                    .cloned()
                    .chain(std::iter::once(interceptor))
                    .collect::<Vec<_>>()
                    .into()
            } else {
                // Exact-size: `Arc::from_iter` allocates the list once.
                current.iter().cloned().chain(std::iter::once(interceptor)).collect()
            };
        self.interceptors = match next.len() {
            1 => Links::One(Arc::clone(&next[0])),
            _ => Links::Many(next),
        };
        self
    }

    /// Whether every interceptor of `other` is already linked here (the same
    /// handle), so linking `other` would change nothing.
    pub(crate) fn contains_all(&self, other: &Self) -> bool {
        other.interceptors().iter().all(|wanted| {
            self.interceptors()
                .iter()
                .any(|existing| Arc::ptr_eq(existing, wanted))
        })
    }

    fn dispatch_from<'a>(
        interceptors: &'a [RpcInterceptorHandle],
        target: &'a str,
        request: &'a dyn Request,
        next: RpcNext<'a>,
    ) -> BoxFuture<'a, RpcDispatchResult> {
        match interceptors.split_first() {
            None => next(),
            Some((interceptor, remaining)) => {
                let downstream =
                    Arc::new(move || Self::dispatch_from(remaining, target, request, next.clone()));
                interceptor.wrap(target, request, downstream)
            }
        }
    }

    /// The linked interceptors' names, in execution order.
    #[cfg(test)]
    pub(crate) fn names(&self) -> Vec<String> {
        self.interceptors()
            .iter()
            .map(|interceptor| interceptor.name().to_owned())
            .collect()
    }

    pub(crate) fn dispatch<'a>(
        &'a self,
        target: &'a str,
        request: &'a dyn Request,
        next: RpcNext<'a>,
    ) -> BoxFuture<'a, RpcDispatchResult> {
        Self::dispatch_from(self.interceptors(), target, request, next)
    }

    fn dispatch_from_blocking(
        interceptors: &[RpcInterceptorHandle],
        target: &str,
        request: &dyn Request,
        next: RpcNextBlocking<'_>,
    ) -> RpcDispatchResult {
        match interceptors.split_first() {
            None => next(),
            // A pass-through interceptor's wrap is a no-op.
            Some((interceptor, remaining)) if interceptor.is_passthrough() => {
                Self::dispatch_from_blocking(remaining, target, request, next)
            }
            Some((interceptor, remaining)) => {
                let downstream = || Self::dispatch_from_blocking(remaining, target, request, next);
                interceptor.wrap_blocking(target, request, &downstream)
            }
        }
    }

    /// [`Self::dispatch`] on the caller's goroutine, for a chain whose
    /// every interceptor [`RpcInterceptor::supports_blocking`].
    pub(crate) fn dispatch_blocking(
        &self,
        target: &str,
        request: &dyn Request,
        next: RpcNextBlocking<'_>,
    ) -> RpcDispatchResult {
        Self::dispatch_from_blocking(self.interceptors(), target, request, next)
    }

    /// Whether every linked interceptor that is not a pass-through supports
    /// the synchronous wrap.
    pub(crate) fn supports_blocking(&self) -> bool {
        self.interceptors()
            .iter()
            .all(|interceptor| interceptor.is_passthrough() || interceptor.supports_blocking())
    }
}

impl RpcInterceptor for RpcInterceptorChain {
    fn name(&self) -> &str {
        "interceptor-chain"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn is_passthrough(&self) -> bool {
        RpcInterceptorChain::is_passthrough(self)
    }

    fn wrap<'a>(
        &'a self,
        target: &'a str,
        request: &'a dyn Request,
        next: RpcNext<'a>,
    ) -> BoxFuture<'a, RpcDispatchResult> {
        self.dispatch(target, request, next)
    }

    fn supports_blocking(&self) -> bool {
        RpcInterceptorChain::supports_blocking(self)
    }

    fn wrap_blocking(&self, target: &str, request: &dyn Request, next: RpcNextBlocking<'_>) -> RpcDispatchResult {
        self.dispatch_blocking(target, request, next)
    }
}

/// Chain interceptors in parameter order, using the same duplicate-name rule
/// as [`RpcInterceptorChain::link`].
pub fn chain_rpc_interceptors(
    first: RpcInterceptorHandle,
    rest: impl IntoIterator<Item = RpcInterceptorHandle>,
) -> RpcInterceptorChain {
    let mut chain = RpcInterceptorChain::new();
    chain.link(first);
    for interceptor in rest {
        chain.link(interceptor);
    }
    chain
}

#[derive(Default)]
struct MockInterceptorState {
    begin: AtomicUsize,
    end: AtomicUsize,
    exec_log: Mutex<Vec<String>>,
}

struct MockInterceptorEndGuard {
    state: Arc<MockInterceptorState>,
}

impl Drop for MockInterceptorEndGuard {
    fn drop(&mut self) {
        self.state.end.fetch_add(1, Ordering::SeqCst);
    }
}

/// Creates named interceptors and records their entry/return counts and order.
///
/// This is the public test-support manager shipped by client-go's
/// `tikvrpc/interceptor` package. Clones observe the same counters and log.
#[derive(Clone, Default)]
pub struct MockInterceptorManager {
    state: Arc<MockInterceptorState>,
}

impl MockInterceptorManager {
    /// Create an empty manager.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create a named interceptor whose executions are recorded by this manager.
    pub fn create_mock_interceptor(&self, name: impl Into<String>) -> RpcInterceptorHandle {
        let name = name.into();
        let manager = self.clone();
        new_rpc_interceptor(name.clone(), move |_, _, next| {
            let manager = manager.clone();
            let name = name.clone();
            Box::pin(async move {
                manager
                    .state
                    .exec_log
                    .lock()
                    .expect("mock interceptor log mutex poisoned")
                    .push(name);
                manager.state.begin.fetch_add(1, Ordering::SeqCst);
                let _end = MockInterceptorEndGuard {
                    state: manager.state.clone(),
                };
                next().await
            })
        })
    }

    /// Clear all counters and recorded names.
    pub fn reset(&self) {
        self.state.begin.store(0, Ordering::SeqCst);
        self.state.end.store(0, Ordering::SeqCst);
        self.state
            .exec_log
            .lock()
            .expect("mock interceptor log mutex poisoned")
            .clear();
    }

    /// Number of interceptor entries since construction or reset.
    pub fn begin_count(&self) -> usize {
        self.state.begin.load(Ordering::SeqCst)
    }

    /// Number of interceptor returns since construction or reset.
    pub fn end_count(&self) -> usize {
        self.state.end.load(Ordering::SeqCst)
    }

    /// Interceptor names in entry order.
    pub fn exec_log(&self) -> Vec<String> {
        self.state
            .exec_log
            .lock()
            .expect("mock interceptor log mutex poisoned")
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use super::*;
    use async_trait::async_trait;

    struct TestRequest;

    #[async_trait]
    impl Request for TestRequest {
        async fn dispatch(
            &self,
            _: &crate::proto::tikvpb::tikv_client::TikvClient<crate::go::transport::Channel>,
            _: std::time::Duration,
        ) -> Result<Box<dyn Any>> {
            unreachable!("interceptor unit test does not use transport dispatch")
        }

        fn label(&self) -> &'static str {
            "test"
        }

        fn as_any(&self) -> &dyn Any {
            self
        }

        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }

        fn set_leader(&mut self, _: &crate::region::RegionWithLeader) -> Result<()> {
            Ok(())
        }

        fn set_api_version(&mut self, _: crate::proto::kvrpcpb::ApiVersion) {}
    }

    #[test]
    fn source_test_interceptor() {
        let manager = MockInterceptorManager::default();
        let mut chain = RpcInterceptorChain::new();
        chain
            .link(manager.create_mock_interceptor("INTERCEPTOR-1"))
            .link(manager.create_mock_interceptor("INTERCEPTOR-2"));

        let request = TestRequest;
        futures::executor::block_on(chain.wrap(
            "",
            &request,
            Arc::new(|| Box::pin(async { Ok(Box::new(()) as Box<dyn Any>) })),
        ))
        .unwrap();

        assert_eq!(manager.begin_count(), 2);
        assert_eq!(manager.end_count(), 2);
        assert_eq!(manager.exec_log(), ["INTERCEPTOR-1", "INTERCEPTOR-2"]);
    }

    #[test]
    fn source_test_append_chained_interceptor() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let count = Arc::new(AtomicUsize::new(0));
        let interceptor = |name: &'static str| {
            let events = events.clone();
            new_rpc_interceptor(name, move |_, _, next| {
                let events = events.clone();
                Box::pin(async move {
                    events.lock().unwrap().push(format!("begin-{name}"));
                    let result = next().await;
                    events.lock().unwrap().push(format!("end-{name}"));
                    result
                })
            })
        };
        let mut chain = RpcInterceptorChain::new();
        chain.link(interceptor("first"));
        chain.link(interceptor("second"));
        chain.link(interceptor("first"));
        assert_eq!(chain.len(), 2);

        let request = TestRequest;
        let count_for_next = count.clone();
        futures::executor::block_on(chain.dispatch(
            "127.0.0.1:20160",
            &request,
            Arc::new(move || {
                let count_for_next = count_for_next.clone();
                Box::pin(async move {
                    count_for_next.fetch_add(1, Ordering::SeqCst);
                    Ok(Box::new(()) as Box<dyn Any>)
                })
            }),
        ))
        .unwrap();

        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert_eq!(
            *events.lock().unwrap(),
            ["begin-second", "begin-first", "end-first", "end-second"]
        );
    }

    #[test]
    fn source_uncovered_mock_manager_reset_and_clone_share_state() {
        let manager = MockInterceptorManager::new();
        let clone = manager.clone();
        let interceptor = manager.create_mock_interceptor("shared");
        let request = TestRequest;
        futures::executor::block_on(interceptor.wrap(
            "",
            &request,
            Arc::new(|| Box::pin(async { Ok(Box::new(()) as Box<dyn Any>) })),
        ))
        .unwrap();
        assert_eq!(clone.begin_count(), 1);
        assert_eq!(clone.end_count(), 1);
        assert_eq!(clone.exec_log(), ["shared"]);

        clone.reset();
        assert_eq!(manager.begin_count(), 0);
        assert_eq!(manager.end_count(), 0);
        assert!(manager.exec_log().is_empty());
    }

    #[test]
    fn source_uncovered_continuation_can_dispatch_more_than_once() {
        let calls = Arc::new(AtomicUsize::new(0));
        let interceptor = new_rpc_interceptor("repeat", |_, _, next| {
            Box::pin(async move {
                next().await?;
                next().await
            })
        });
        let calls_for_next = calls.clone();
        let request = TestRequest;
        futures::executor::block_on(interceptor.wrap(
            "",
            &request,
            Arc::new(move || {
                let call = calls_for_next.fetch_add(1, Ordering::SeqCst) + 1;
                Box::pin(async move { Ok(Box::new(call) as Box<dyn Any>) })
            }),
        ))
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn source_uncovered_link_flattens_chains_and_keeps_last_duplicate() {
        let interceptor = |name: &'static str| {
            new_rpc_interceptor(name, move |_, _, next| {
                Box::pin(async move { next().await })
            })
        };
        let mut nested = RpcInterceptorChain::new();
        nested
            .link(interceptor("first"))
            .link(interceptor("second"));

        let chain = chain_rpc_interceptors(
            Arc::new(nested),
            [interceptor("third"), interceptor("first")],
        );
        assert_eq!(chain.name(), "interceptor-chain");
        assert_eq!(chain.len(), 3);
        assert!(!chain.is_empty());

        let events = Arc::new(Mutex::new(Vec::new()));
        let event_interceptor = |name: &'static str| {
            let events = events.clone();
            new_rpc_interceptor(name, move |_, _, next| {
                let events = events.clone();
                Box::pin(async move {
                    events.lock().unwrap().push(name);
                    next().await
                })
            })
        };
        let mut first = RpcInterceptorChain::new();
        first
            .link(event_interceptor("first"))
            .link(event_interceptor("second"));
        let chain = chain_rpc_interceptors(
            Arc::new(first),
            [event_interceptor("third"), event_interceptor("first")],
        );
        let request = TestRequest;
        futures::executor::block_on(chain.wrap(
            "",
            &request,
            Arc::new(|| Box::pin(async { Ok(Box::new(()) as Box<dyn Any>) })),
        ))
        .unwrap();
        assert_eq!(*events.lock().unwrap(), ["second", "third", "first"]);
    }

    #[test]
    fn source_test_intercepted_client() {
        let executed = Arc::new(AtomicUsize::new(0));
        let executed_by_interceptor = executed.clone();
        let interceptor = new_rpc_interceptor("test", move |_, _, next| {
            let executed_by_interceptor = executed_by_interceptor.clone();
            Box::pin(async move {
                executed_by_interceptor.fetch_add(1, Ordering::SeqCst);
                next().await
            })
        });
        let request = TestRequest;
        futures::executor::block_on(interceptor.wrap(
            "",
            &request,
            Arc::new(|| Box::pin(async { Ok(Box::new(()) as Box<dyn Any>) })),
        ))
        .unwrap();

        assert_eq!(executed.load(Ordering::SeqCst), 1);
    }

    /// client-go `WithRPCInterceptor` chains a second interceptor after the
    /// context's first, and `GetRPCInterceptorFromCtx` sees both in order.
    #[test]
    fn ctx_interceptors_chain_in_binding_order() {
        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        let record = |name: &'static str| {
            let order = Arc::clone(&order);
            new_rpc_interceptor(name, move |_, _, next| {
                order.lock().unwrap().push(name);
                next()
            })
        };
        let ctx = crate::trace::TraceContext::new();
        assert!(get_rpc_interceptor_from_ctx(&ctx).is_none());
        let ctx = with_rpc_interceptor(&ctx, record("first"));
        let ctx = with_rpc_interceptor(&ctx, record("second"));
        let chain = get_rpc_interceptor_from_ctx(&ctx).expect("bound");
        let request = crate::proto::kvrpcpb::GetRequest::default();
        let next: RpcNext<'_> = Arc::new(|| {
            Box::pin(async { Ok(Box::new(()) as Box<dyn Any>) })
                as futures::future::BoxFuture<'_, RpcDispatchResult>
        });
        futures::executor::block_on(chain.wrap("store", &request, next)).unwrap();
        assert_eq!(*order.lock().unwrap(), vec!["first", "second"]);
    }


    /// Clones share the list until one links: the linking chain changes, the
    /// others keep what they had.
    #[test]
    fn a_cloned_chain_is_unchanged_by_linking_the_clone() {
        let noop = |name: &'static str| new_rpc_interceptor(name, |_, _, next| next());
        let mut original = chain_rpc_interceptors(noop("a"), [noop("b")]);
        let shared = original.clone();
        let mut linked = original.clone();
        linked.link(noop("c"));
        linked.link(noop("a"));
        assert_eq!(original.names(), ["a", "b"]);
        assert_eq!(shared.names(), ["a", "b"]);
        assert_eq!(linked.names(), ["b", "c", "a"]);
        original.link(noop("b"));
        assert_eq!(original.names(), ["a", "b"]);
        assert_eq!(shared.names(), ["a", "b"]);
        // `original` replaced its `b`; `shared` still holds the one it had.
        assert!(!original.contains_all(&shared) && !shared.contains_all(&original));
        assert!(shared.contains_all(&shared.clone()));
    }
}
