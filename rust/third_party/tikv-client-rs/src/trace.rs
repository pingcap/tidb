// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Client-side tracing hooks and TiKV trace-control flags.

use std::any::{Any, TypeId};
use std::borrow::Cow;
use std::fmt;
use std::future::Future;
use std::ops::{BitOr, BitOrAssign};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use lazy_static::lazy_static;

use crate::proto::kvrpcpb;

/// One source `spanInfo` node reconstructed from TiKV `ExecDetailsV2`.
///
/// `duration` is the duration explicitly reported for this node. A zero value
/// is intentionally retained for formatting; timeline construction derives it
/// from synchronous children exactly as client-go's `calcDur` does.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionDetailSpan {
    pub name: &'static str,
    pub duration: Duration,
    pub asynchronous: bool,
    pub children: Vec<ExecutionDetailSpan>,
}

impl ExecutionDetailSpan {
    fn leaf(name: &'static str, nanos: u64) -> Self {
        Self {
            name,
            duration: Duration::from_nanos(nanos),
            asynchronous: false,
            children: Vec::new(),
        }
    }

    fn calculate_duration(&mut self) -> Duration {
        if self.duration.is_zero() {
            self.duration = self
                .children
                .iter_mut()
                .filter_map(|child| {
                    let duration = child.calculate_duration();
                    (!child.asynchronous).then_some(duration)
                })
                .sum();
        }
        self.duration
    }

    fn calculate_timeline_durations(&mut self) {
        self.calculate_duration();
        for child in &mut self.children {
            child.calculate_timeline_durations();
        }
    }

    fn append_timeline(
        &self,
        start_offset: Duration,
        output: &mut Vec<ExecutionDetailTiming>,
    ) -> Duration {
        if self.duration.is_zero() {
            return start_offset;
        }
        let mut child_offset = start_offset;
        for child in &self.children {
            child_offset = child.append_timeline(child_offset, output);
        }
        output.push(ExecutionDetailTiming {
            name: self.name,
            start_offset,
            duration: self.duration,
            asynchronous: self.asynchronous,
        });
        if self.asynchronous {
            start_offset
        } else {
            start_offset + self.duration
        }
    }

    /// client-go `spanInfo.addTo`: report this normalized tree as historical
    /// client spans starting at `start`, returning where a following sibling
    /// starts.
    fn add_client_spans(&self, parent: &ClientSpanContext, start: Instant) -> Instant {
        if self.duration.is_zero() {
            return start;
        }
        let end = start + self.duration;
        let id = NEXT_CLIENT_SPAN_ID.fetch_add(1, AtomicOrdering::Relaxed);
        (parent.handler)(ClientSpanEvent::Start {
            id,
            parent: parent.parent,
            name: Cow::Borrowed(self.name),
            at: start,
        });
        let context = ClientSpanContext {
            handler: parent.handler.clone(),
            parent: Some(id),
        };
        let mut child_start = start;
        for child in &self.children {
            child_start = child.add_client_spans(&context, child_start);
        }
        if self.asynchronous {
            context.tag("async", "true".to_owned());
        }
        (parent.handler)(ClientSpanEvent::Finish { id, at: end });
        if self.asynchronous {
            start
        } else {
            end
        }
    }

    /// Return child-before-parent span timings, matching the finish order of
    /// client-go's recursive `spanInfo.addTo` implementation.
    pub fn timeline(&self) -> Vec<ExecutionDetailTiming> {
        let mut normalized = self.clone();
        normalized.calculate_timeline_durations();
        let mut output = Vec::new();
        normalized.append_timeline(Duration::ZERO, &mut output);
        output
    }
}

impl fmt::Display for ExecutionDetailSpan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.name)?;
        if self.asynchronous {
            formatter.write_str("'")?;
        }
        if !self.duration.is_zero() {
            write!(formatter, "[{}]", format_go_duration(self.duration))?;
        }
        if !self.children.is_empty() {
            formatter.write_str("{")?;
            for child in &self.children {
                write!(formatter, " {child}")?;
            }
            formatter.write_str(" }")?;
        }
        Ok(())
    }
}

/// Historical timing for one emitted execution-detail span.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionDetailTiming {
    pub name: &'static str,
    pub start_offset: Duration,
    pub duration: Duration,
    pub asynchronous: bool,
}

/// Per-task sink used by [`with_trace_exec_details`]. The first argument is
/// the physical RPC start instant; the tree supplies source-exact offsets.
pub type ExecutionDetailsTraceHandler = Arc<dyn Fn(Instant, &ExecutionDetailSpan) + Send + Sync>;

static EXECUTION_DETAILS_TRACE_HANDLER: crate::go::TaskLocal<ExecutionDetailsTraceHandler> = crate::go::TaskLocal::new();

/// Enable TiKV execution-detail tracing for one asynchronous operation.
///
/// This is the native async counterpart of client-go's
/// `ContextWithTraceExecDetails`: every physical RPC awaited by `future`
/// reports its reconstructed historical span tree to `handler`.
pub fn with_trace_exec_details<F>(
    handler: ExecutionDetailsTraceHandler,
    future: F,
) -> impl Future<Output = F::Output>
where
    F: Future,
{
    EXECUTION_DETAILS_TRACE_HANDLER.scope(handler, future)
}

/// [`with_trace_exec_details`] for the synchronous client-go stack.
pub fn with_trace_exec_details_blocking<R>(handler: ExecutionDetailsTraceHandler, run: impl FnOnce() -> R) -> R {
    EXECUTION_DETAILS_TRACE_HANDLER.sync_scope(handler, run)
}

pub(crate) fn current_execution_details_trace_handler() -> Option<ExecutionDetailsTraceHandler> {
    EXECUTION_DETAILS_TRACE_HANDLER
        .try_with(ExecutionDetailsTraceHandler::clone)
        .ok()
}

/// Return whether the current asynchronous scope requests TiKV execution details.
pub fn trace_exec_details_enabled() -> bool {
    EXECUTION_DETAILS_TRACE_HANDLER.try_with(|_| ()).is_ok()
}

/// One event of a client-go opentracing span, reported to the handler of
/// [`with_client_spans`].
///
/// client-go opens its spans as children of the span in a `context.Context`
/// (`opentracing.SpanFromContext(ctx)`), which is how TiDB's `TRACE`
/// statement shows them. Two contexts matter, exactly as in client-go:
///
/// - the caller's `ctx`, which a span replaces only for the work it encloses
///   (`ctx = opentracing.ContextWithSpan(ctx, span)`), and
/// - a Backoffer's `bo.ctx`, which `bo.SetCtx` replaces for every later use
///   of that Backoffer and is never restored. A retry after a region error
///   therefore reports under the finished `tikv.onRegionError` span, and a
///   second `regionRequest.SendReqCtx` on one Backoffer nests under the
///   first.
///
/// `parent` and `id` name a span by its `Start` id; `None` is the caller's
/// own span, the one current when [`with_client_spans`] was entered. A
/// `Log` is client-go's `logutil.Event`/`Eventf` and a `Tag` its
/// `span.SetTag`; either may name a span that has already finished.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClientSpanEvent {
    Start {
        id: u64,
        parent: Option<u64>,
        name: Cow<'static, str>,
        at: Instant,
    },
    Finish {
        id: u64,
        at: Instant,
    },
    Log {
        id: Option<u64>,
        at: Instant,
        event: String,
    },
    /// `value` is Go's `%v` of the tagged value, which is how TiDB's TRACE
    /// prints span tags.
    Tag {
        id: Option<u64>,
        key: Cow<'static, str>,
        value: String,
    },
}

/// Sink for [`ClientSpanEvent`]s. It is called synchronously on the task
/// that produced the event, so it should only record.
pub type ClientSpanHandler = Arc<dyn Fn(ClientSpanEvent) + Send + Sync>;

/// A client-go context's span: the handler plus the span work started from
/// this context reports under (`None` is the caller's span).
///
/// Tokio task locals do not follow `tokio::spawn`; capture this with
/// [`current_client_span_context`] before spawning and re-enter it with
/// [`with_client_span_context`] inside the spawned task.
#[derive(Clone)]
pub struct ClientSpanContext {
    handler: ClientSpanHandler,
    parent: Option<u64>,
}

impl fmt::Debug for ClientSpanContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClientSpanContext")
            .field("parent", &self.parent)
            .finish_non_exhaustive()
    }
}

impl ClientSpanContext {
    /// client-go `logutil.Event` on this context's span.
    pub(crate) fn log(&self, event: String) {
        (self.handler)(ClientSpanEvent::Log {
            id: self.parent,
            at: Instant::now(),
            event,
        });
    }

    /// client-go `logutil.SetTag` on this context's span.
    pub(crate) fn tag(&self, key: &'static str, value: String) {
        (self.handler)(ClientSpanEvent::Tag {
            id: self.parent,
            key: Cow::Borrowed(key),
            value,
        });
    }
}

/// The span of a client-go Backoffer's `bo.ctx`.
///
/// Cloning shares the slot, as passing `bo` by pointer does; [`Self::copied`]
/// is Go's `bo.Clone()`/`bo.Fork()`, which copy the ctx. An untraced slot
/// (the Backoffer was built outside any [`with_client_spans`] scope, Go's
/// `NewBackoffer(ctx)` on a ctx without a span) never reports anything.
#[derive(Clone, Default)]
pub(crate) struct BoSpanSlot(Option<Arc<std::sync::Mutex<ClientSpanContext>>>);

impl BoSpanSlot {
    pub(crate) fn new(context: Option<ClientSpanContext>) -> Self {
        Self(context.map(|context| Arc::new(std::sync::Mutex::new(context))))
    }

    /// Go `retry.NewBackoffer(ctx, ...)` in the current task.
    pub(crate) fn from_current() -> Self {
        Self::new(current_client_span_context())
    }

    /// Go `bo.Clone()` / `bo.Fork()`.
    pub(crate) fn copied(&self) -> Self {
        Self::new(self.get())
    }

    pub(crate) fn is_traced(&self) -> bool {
        self.0.is_some()
    }

    /// Go `bo.GetCtx()`'s span.
    pub(crate) fn get(&self) -> Option<ClientSpanContext> {
        self.0.as_ref().map(|slot| {
            slot.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        })
    }

    /// Go `bo.SetCtx(opentracing.ContextWithSpan(bo.GetCtx(), span))`.
    fn set(&self, context: ClientSpanContext) {
        if let Some(slot) = &self.0 {
            *slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = context;
        }
    }

    /// client-go's `span1 := StartSpan(name, ChildOf(bo.ctx's span));
    /// bo.SetCtx(ContextWithSpan(bo.GetCtx(), span1))`: the span becomes the
    /// Backoffer's ctx and stays so after it finishes.
    pub(crate) fn start_span(&self, name: &'static str) -> Option<ClientSpan> {
        let span = ClientSpan::start(&self.get()?, Cow::Borrowed(name));
        self.set(span.context());
        Some(span)
    }
}

/// What the current task's client-go code reports under: a plain ctx, or a
/// Backoffer's mutable ctx while code that client-go runs with
/// `bo.GetCtx()` is executing.
#[derive(Clone)]
enum ClientSpanScope {
    Ctx(ClientSpanContext),
    Bo(BoSpanSlot),
}

impl ClientSpanScope {
    fn context(&self) -> Option<ClientSpanContext> {
        match self {
            Self::Ctx(context) => Some(context.clone()),
            Self::Bo(slot) => slot.get(),
        }
    }
}

static CLIENT_SPAN_SCOPE: crate::go::TaskLocal<ClientSpanScope> = crate::go::TaskLocal::new();
static SEND_REQ_SPAN: crate::go::TaskLocal<SendReqSpan> = crate::go::TaskLocal::new();
static ASYNC_FIRST_SEND: crate::go::TaskLocal<Arc<AtomicBool>> = crate::go::TaskLocal::new();
static RPC_SEND_ASYNC: crate::go::TaskLocal<bool> = crate::go::TaskLocal::new();

/// Span ids are unique per process; zero is never allocated.
static NEXT_CLIENT_SPAN_ID: AtomicU64 = AtomicU64::new(1);

/// Report client-go's opentracing spans for one asynchronous operation.
///
/// Every client span opened while `future` runs (`regionRequest.SendReqCtx`,
/// `tikvSnapshot.get`, `twoPhaseCommitter.prewriteMutations`, ...) and every
/// span log event and tag reaches `handler`. A [`crate::retry::RetryBackoffer`]
/// takes the scope it is created in as its `bo.ctx`, as Go's
/// `NewBackoffer(ctx)` does, so create the Backoffers you pass to the client
/// inside the scope. Spans the client opens in tasks it spawns for this
/// operation inherit the scope. Outside a scope nothing is recorded; each
/// would-be span costs one task-local lookup.
pub fn with_client_spans<F>(
    handler: ClientSpanHandler,
    future: F,
) -> impl Future<Output = F::Output>
where
    F: Future,
{
    CLIENT_SPAN_SCOPE.scope(
        ClientSpanScope::Ctx(ClientSpanContext {
            handler,
            parent: None,
        }),
        future,
    )
}

/// [`with_client_spans`] for the synchronous client-go stack.
pub fn with_client_spans_blocking<R>(handler: ClientSpanHandler, run: impl FnOnce() -> R) -> R {
    CLIENT_SPAN_SCOPE.sync_scope(
        ClientSpanScope::Ctx(ClientSpanContext {
            handler,
            parent: None,
        }),
        run,
    )
}

/// The context the current task's client-go code reports under, if any.
pub fn current_client_span_context() -> Option<ClientSpanContext> {
    CLIENT_SPAN_SCOPE
        .try_with(ClientSpanScope::context)
        .ok()
        .flatten()
}

/// Run `future` under a context captured by [`current_client_span_context`],
/// typically in a task spawned for the operation that owned it. `None` runs
/// `future` unchanged.
pub fn with_client_span_context<F>(
    context: Option<ClientSpanContext>,
    future: F,
) -> impl Future<Output = F::Output>
where
    F: Future,
{
    match context {
        Some(context) => futures::future::Either::Left(
            CLIENT_SPAN_SCOPE.scope(ClientSpanScope::Ctx(context), future),
        ),
        None => futures::future::Either::Right(future),
    }
}

/// Whether the current task reports client spans.
pub fn client_spans_enabled() -> bool {
    current_client_span_context().is_some()
}

/// The Backoffer ctx installed by [`with_bo_span_slot`], if the current task
/// runs Backoffer-scoped client-go code.
pub(crate) fn current_bo_slot() -> Option<BoSpanSlot> {
    CLIENT_SPAN_SCOPE
        .try_with(|scope| match scope {
            ClientSpanScope::Bo(slot) => Some(slot.clone()),
            ClientSpanScope::Ctx(_) => None,
        })
        .ok()
        .flatten()
}

/// Whether any client span scope, traced or not, is installed.
pub(crate) fn client_span_scope_present() -> bool {
    CLIENT_SPAN_SCOPE.try_with(|_| ()).is_ok()
}

/// Run `future` as client-go code that uses `bo.GetCtx()`: everything it
/// reports goes under the Backoffer's current ctx, which can change while
/// it runs. Without any scope in the task an untraced slot changes nothing.
pub(crate) fn with_bo_span_slot<F: Future>(
    slot: BoSpanSlot,
    future: F,
) -> impl Future<Output = F::Output> {
    Traced::new(
        &CLIENT_SPAN_SCOPE,
        move || {
            let scope = (slot.is_traced() || client_span_scope_present())
                .then(|| ClientSpanScope::Bo(slot));
            (scope, None::<()>)
        },
        future,
    )
}

/// [`with_bo_span_slot`] for the synchronous client-go stack: `run` and
/// everything it calls report under the Backoffer's ctx, also while the
/// goroutine parks.
pub(crate) fn with_bo_span_slot_blocking<R>(slot: BoSpanSlot, run: impl FnOnce() -> R) -> R {
    if slot.is_traced() || client_span_scope_present() {
        CLIENT_SPAN_SCOPE.sync_scope(ClientSpanScope::Bo(slot), run)
    } else {
        run()
    }
}

/// Capture the current scope for a future about to be spawned. A Backoffer
/// ctx is copied, as client-go forks its Backoffer for a goroutine.
pub(crate) fn inherit_client_spans<F>(future: F) -> impl Future<Output = F::Output>
where
    F: Future,
{
    let scope = CLIENT_SPAN_SCOPE
        .try_with(|scope| match scope {
            ClientSpanScope::Bo(slot) => ClientSpanScope::Bo(slot.copied()),
            ClientSpanScope::Ctx(context) => ClientSpanScope::Ctx(context.clone()),
        })
        .ok();
    // An `Either`, not an `async` block: the spawned task holds `future`
    // once, where the block would hold it as a capture and as its awaitee.
    match scope {
        Some(scope) => futures::future::Either::Left(CLIENT_SPAN_SCOPE.scope(scope, future)),
        None => futures::future::Either::Right(future),
    }
}

/// One open client span. Dropping it finishes the span, as client-go's
/// `defer span1.Finish()`, including when the owning future is cancelled.
pub(crate) struct ClientSpan {
    handler: ClientSpanHandler,
    id: u64,
}

impl ClientSpan {
    /// client-go `span.Tracer().StartSpan(name, opentracing.ChildOf(...))`
    /// under `context`'s span.
    pub(crate) fn start(context: &ClientSpanContext, name: Cow<'static, str>) -> Self {
        let id = NEXT_CLIENT_SPAN_ID.fetch_add(1, AtomicOrdering::Relaxed);
        (context.handler)(ClientSpanEvent::Start {
            id,
            parent: context.parent,
            name,
            at: Instant::now(),
        });
        Self {
            handler: context.handler.clone(),
            id,
        }
    }

    /// The context whose span is this span
    /// (`opentracing.ContextWithSpan(ctx, span1)`).
    pub(crate) fn context(&self) -> ClientSpanContext {
        ClientSpanContext {
            handler: self.handler.clone(),
            parent: Some(self.id),
        }
    }

    #[cfg(test)]
    /// Run `future` with this span as its ctx span.
    pub(crate) fn scope<F: Future>(&self, future: F) -> impl Future<Output = F::Output> {
        CLIENT_SPAN_SCOPE.scope(ClientSpanScope::Ctx(self.context()), future)
    }
}

impl Drop for ClientSpan {
    fn drop(&mut self) {
        (self.handler)(ClientSpanEvent::Finish {
            id: self.id,
            at: Instant::now(),
        });
    }
}

/// A client-go span opened from `bo.GetCtx()` that `bo.SetCtx`s itself and
/// is never restored (`regionRequest.onSendFail`, `tikv.onRegionError`).
/// Outside Backoffer-scoped code it is a plain child of the current ctx.
pub(crate) fn start_bo_client_span(name: &'static str) -> Option<ClientSpan> {
    match current_bo_slot() {
        Some(slot) => slot.start_span(name),
        None => current_client_span_context()
            .map(|context| ClientSpan::start(&context, Cow::Borrowed(name))),
    }
}

#[cfg(test)]
/// A client-go span that becomes the ctx span of the work it encloses:
/// `span1 := StartSpan(name, ChildOf(ctx span)); ctx = ContextWithSpan(ctx, span1)`.
pub(crate) fn client_span<F: Future>(
    name: &'static str,
    future: F,
) -> impl Future<Output = F::Output> {
    client_span_named(move || Cow::Borrowed(name), future)
}

/// [`client_span`] for the synchronous client-go stack: the span is the ctx
/// span of `run` and finishes when `run` returns (client-go's
/// `defer span1.Finish()`).
pub(crate) fn client_span_blocking<R>(name: &'static str, run: impl FnOnce() -> R) -> R {
    match current_client_span_context() {
        None => run(),
        Some(context) => {
            let span = ClientSpan::start(&context, Cow::Borrowed(name));
            let result = CLIENT_SPAN_SCOPE.sync_scope(ClientSpanScope::Ctx(span.context()), run);
            drop(span);
            result
        }
    }
}

/// [`client_span`] with a name built only when spans are reported.
pub(crate) fn client_span_named<F: Future>(
    name: impl FnOnce() -> Cow<'static, str>,
    future: F,
) -> impl Future<Output = F::Output> {
    Traced::new(
        &CLIENT_SPAN_SCOPE,
        move || match current_client_span_context() {
            None => (None, None),
            Some(context) => {
                let span = ClientSpan::start(&context, name());
                (Some(ClientSpanScope::Ctx(span.context())), Some(span))
            }
        },
        future,
    )
}

/// A client-go span whose derived ctx is discarded, so work it encloses still
/// reports to the enclosing ctx (`tikvSnapshot.get`, `pdclient.GetTSAsync`,
/// and the region-cache loads whose derived ctx reaches only PD calls).
pub(crate) fn detached_client_span<F: Future>(
    name: &'static str,
    future: F,
) -> impl Future<Output = F::Output> {
    Traced::new(
        &CLIENT_SPAN_SCOPE,
        move || {
            let span = current_client_span_context()
                .map(|context| ClientSpan::start(&context, Cow::Borrowed(name)));
            (None, span)
        },
        future,
    )
}

/// client-go `logutil.Eventf(ctx, ...)`: a log event on the current ctx span.
/// `event` runs only when the task reports client spans.
pub(crate) fn client_span_event(event: impl FnOnce() -> String) {
    if let Some(context) = current_client_span_context() {
        context.log(event());
    }
}

/// client-go `logutil.SetTag(ctx, key, value)` on the current ctx span.
pub(crate) fn client_span_tag(key: &'static str, value: impl FnOnce() -> String) {
    if let Some(context) = current_client_span_context() {
        context.tag(key, value());
    }
}

/// The `regionRequest.SendReqCtx` span of the region request running in
/// this task, kept where a lock-resolving plan inside the request can reach
/// it: client-go's caller loop resolves locks and re-sends after
/// `SendReqCtx` has returned, under the same Backoffer.
#[derive(Clone)]
struct SendReqSpan(Arc<std::sync::Mutex<(BoSpanSlot, Option<ClientSpan>)>>);

impl SendReqSpan {
    fn finish(&self) {
        let span = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .1
            .take();
        drop(span);
    }

    fn restart(&self) {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        drop(state.1.take());
        state.1 = state.0.start_span("regionRequest.SendReqCtx");
    }
}

impl TracedGuard for SendReqSpan {
    fn complete(self) {
        self.finish();
    }
}

/// What ends with a [`Traced`] future: completed when the future completes,
/// only dropped when the future is dropped first.
trait TracedGuard {
    fn complete(self);
}

impl TracedGuard for () {
    fn complete(self) {}
}

impl TracedGuard for ClientSpan {
    fn complete(self) {}
}

/// The future of a tracing wrapper. When it is first polled, `setup` makes
/// the choice the wrapper's `async fn` body used to make: an optional value
/// of `key` to run `future` under, and an optional guard that ends with it.
///
/// An `async fn` wrapper keeps its argument future beside the scoped future
/// it awaits, so each wrapper layer held the wrapped future again. Under its
/// spans the commit future reached 1.25 MB. This future holds `future` once.
///
/// Like [`tokio::task::futures::TaskLocalFuture`], it sets the scope on every
/// poll and drops `future` inside the scope when `future` completes. A
/// future dropped before it completes is dropped outside the scope, and no
/// destructor here reads the tracing task-locals.
#[pin_project::pin_project]
struct Traced<F, S, T: 'static, G> {
    // Dropped first, as the awaited future of the wrapper's `async fn` was.
    #[pin]
    future: Option<F>,
    key: &'static crate::go::TaskLocal<T>,
    setup: Option<S>,
    scope: Option<T>,
    guard: Option<G>,
}

impl<F, S, T, G> Traced<F, S, T, G>
where
    F: Future,
    S: FnOnce() -> (Option<T>, Option<G>),
    T: Clone + 'static,
    G: TracedGuard,
{
    fn new(key: &'static crate::go::TaskLocal<T>, setup: S, future: F) -> Self {
        Self {
            future: Some(future),
            key,
            setup: Some(setup),
            scope: None,
            guard: None,
        }
    }
}

impl<F, S, T, G> Future for Traced<F, S, T, G>
where
    F: Future,
    S: FnOnce() -> (Option<T>, Option<G>),
    T: Clone + 'static,
    G: TracedGuard,
{
    type Output = F::Output;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.project();
        if let Some(setup) = this.setup.take() {
            (*this.scope, *this.guard) = setup();
        }
        let future = this.future;
        let poll = match this.scope.as_ref() {
            Some(value) => this
                .key
                .sync_scope(value.clone(), || poll_until_dropped(future, cx)),
            None => poll_until_dropped(future, cx),
        };
        if poll.is_ready() {
            if let Some(guard) = this.guard.take() {
                guard.complete();
            }
        }
        poll
    }

}

/// Polls `future`, dropping it in place once it completes, as
/// `TaskLocalFuture` does inside its scope.
fn poll_until_dropped<F: Future>(
    mut future: std::pin::Pin<&mut Option<F>>,
    cx: &mut std::task::Context<'_>,
) -> std::task::Poll<F::Output> {
    let output = std::task::ready!(future
        .as_mut()
        .as_pin_mut()
        .expect("a traced future is not polled after it completes")
        .poll(cx));
    future.set(None);
    std::task::Poll::Ready(output)
}

/// client-go `RegionRequestSender.SendReqCtx(bo, ...)`: `future` is one
/// region request on the Backoffer `slot`, reporting under a
/// `regionRequest.SendReqCtx` span that `bo.SetCtx`s itself. When `open` is
/// false no span opens until a re-send (client-go's callback `SendReqAsync`
/// opens none).
#[pin_project::pin_project(project = SendReqCtxProj)]
enum SendReqCtxFuture<F: Future, T: Future<Output = F::Output>> {
    Direct(#[pin] F),
    Traced(#[pin] std::pin::Pin<Box<T>>),
}

impl<F: Future, T: Future<Output = F::Output>> Future for SendReqCtxFuture<F, T> {
    type Output = F::Output;

    #[inline]
    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        match self.project() {
            SendReqCtxProj::Direct(fut) => fut.poll(cx),
            SendReqCtxProj::Traced(fut) => fut.poll(cx),
        }
    }
}

pub(crate) fn send_req_ctx<F: Future>(
    slot: BoSpanSlot,
    open: bool,
    future: F,
) -> impl Future<Output = F::Output> {
    if !slot.is_traced() {
        return SendReqCtxFuture::Direct(future);
    }
    let request_slot = slot.clone();
    SendReqCtxFuture::Traced(Box::pin(Traced::new(
        &SEND_REQ_SPAN,
        move || {
            if !slot.is_traced() {
                return (None, None);
            }
            let span = if open {
                slot.start_span("regionRequest.SendReqCtx")
            } else {
                None
            };
            let cell = SendReqSpan(Arc::new(std::sync::Mutex::new((slot, span))));
            (Some(cell.clone()), Some(cell))
        },
        with_bo_span_slot(request_slot, future),
    )))
}

/// The region request's `SendReqCtx` returned to its caller loop, which is
/// about to resolve locks.
pub(crate) fn finish_send_req_span() {
    let _ = SEND_REQ_SPAN.try_with(SendReqSpan::finish);
}

/// The caller loop sends the request again with a new `SendReqCtx` on the
/// same Backoffer.
pub(crate) fn restart_send_req_span() {
    let _ = SEND_REQ_SPAN.try_with(SendReqSpan::restart);
}

/// client-go's callback BatchGet sends a region's first attempt with
/// `SendReqAsync`, which opens no `SendReqCtx` and logs no send event, over
/// `rpcClient.SendRequestAsync`; its retries go through `sendReqState.next`.
pub(crate) fn with_async_first_send<F: Future>(future: F) -> impl Future<Output = F::Output> {
    Traced::new(
        &ASYNC_FIRST_SEND,
        || {
            let first = client_spans_enabled().then(|| Arc::new(AtomicBool::new(true)));
            (first, None::<()>)
        },
        future,
    )
}

/// Whether this physical send is the first attempt of a callback BatchGet
/// region; it consumes that state.
pub(crate) fn take_async_first_send() -> bool {
    ASYNC_FIRST_SEND
        .try_with(|first| first.swap(false, AtomicOrdering::Relaxed))
        .unwrap_or(false)
}

/// Run one physical RPC as `RPCClient.SendRequestAsync` when `asynchronous`.
pub(crate) fn with_rpc_send_async<F: Future>(
    asynchronous: bool,
    future: F,
) -> impl Future<Output = F::Output> {
    if !asynchronous {
        return futures::future::Either::Right(future);
    }
    futures::future::Either::Left(RPC_SEND_ASYNC.scope(true, future))
}

pub(crate) fn rpc_send_async() -> bool {
    RPC_SEND_ASYNC.try_with(|value| *value).unwrap_or(false)
}

/// Build client-go's exact execution-detail span tree.
pub fn build_execution_detail_span(
    details: &kvrpcpb::ExecDetailsV2,
) -> Option<ExecutionDetailSpan> {
    let (rpc_duration, wait_duration, process_duration, suspend_duration, has_v2) =
        if let Some(time) = details.time_detail_v2.as_ref() {
            (
                time.total_rpc_wall_time_ns,
                time.wait_wall_time_ns,
                time.process_wall_time_ns,
                time.process_suspend_wall_time_ns,
                true,
            )
        } else {
            let time = details.time_detail.as_ref()?;
            (
                time.total_rpc_wall_time_ns,
                time.wait_wall_time_ms.saturating_mul(1_000_000),
                time.process_wall_time_ms.saturating_mul(1_000_000),
                0,
                false,
            )
        };

    let mut wait = ExecutionDetailSpan::leaf("tikv.Wait", wait_duration);
    let mut process = ExecutionDetailSpan::leaf("tikv.Process", process_duration);
    if let Some(scan) = details.scan_detail_v2.as_ref() {
        wait.children.push(ExecutionDetailSpan::leaf(
            "tikv.GetSnapshot",
            scan.get_snapshot_nanos,
        ));
        if details.write_detail.is_none() {
            process.children.push(ExecutionDetailSpan::leaf(
                "tikv.RocksDBBlockRead",
                scan.rocksdb_block_read_nanos,
            ));
        }
    }

    let mut root = ExecutionDetailSpan::leaf("tikv.RPC", rpc_duration);
    root.children.push(wait);
    root.children.push(process);
    if has_v2 {
        root.children
            .push(ExecutionDetailSpan::leaf("tikv.Suspend", suspend_duration));
    }

    if let Some(write) = details.write_detail.as_ref() {
        let mut persist_log = ExecutionDetailSpan::leaf("tikv.PersistLog", write.persist_log_nanos);
        persist_log.asynchronous = true;
        persist_log.children = vec![
            ExecutionDetailSpan::leaf(
                "tikv.RaftDBWriteWait",
                write.raft_db_write_leader_wait_nanos,
            ),
            ExecutionDetailSpan::leaf("tikv.RaftDBWriteWAL", write.raft_db_sync_log_nanos),
            ExecutionDetailSpan::leaf(
                "tikv.RaftDBWriteMemtable",
                write.raft_db_write_memtable_nanos,
            ),
        ];
        let mut apply_log = ExecutionDetailSpan::leaf("tikv.ApplyLog", write.apply_log_nanos);
        apply_log.children = vec![
            ExecutionDetailSpan::leaf("tikv.ApplyMutexLock", write.apply_mutex_lock_nanos),
            ExecutionDetailSpan::leaf(
                "tikv.ApplyWriteLeaderWait",
                write.apply_write_leader_wait_nanos,
            ),
            ExecutionDetailSpan::leaf("tikv.ApplyWriteWAL", write.apply_write_wal_nanos),
            ExecutionDetailSpan::leaf("tikv.ApplyWriteMemtable", write.apply_write_memtable_nanos),
        ];
        root.children.push(ExecutionDetailSpan {
            name: "tikv.AsyncWrite",
            duration: Duration::ZERO,
            asynchronous: false,
            children: vec![
                ExecutionDetailSpan::leaf("tikv.StoreBatchWait", write.store_batch_wait_nanos),
                ExecutionDetailSpan::leaf("tikv.ProposeSendWait", write.propose_send_wait_nanos),
                persist_log,
                ExecutionDetailSpan::leaf("tikv.CommitLog", write.commit_log_nanos),
                ExecutionDetailSpan::leaf("tikv.ApplyBatchWait", write.apply_batch_wait_nanos),
                apply_log,
            ],
        });
    }
    Some(root)
}

pub(crate) fn trace_exec_details_response(
    started_at: crate::util::monotonic::Instant,
    response: &dyn Any,
) {
    let Ok(handler) = EXECUTION_DETAILS_TRACE_HANDLER.try_with(ExecutionDetailsTraceHandler::clone)
    else {
        return;
    };
    // The handler's spans run on std's clock: the same instant on it.
    let started_at = Instant::now() - started_at.elapsed();
    let Some(details) = crate::store::exec_details_v2(response) else {
        return;
    };
    let Some(span) = build_execution_detail_span(details) else {
        return;
    };
    handler(started_at, &span);
    // client-go `spanInfo.addTo(spanRPC, start)`: with execution details
    // enabled, the reconstructed tree also hangs under the RPC's span.
    if let Some(context) = current_client_span_context() {
        let mut normalized = span;
        normalized.calculate_timeline_durations();
        normalized.add_client_spans(&context, started_at);
    }
}

pub(crate) fn format_go_duration(duration: Duration) -> String {
    let nanos = duration.as_nanos();
    if nanos == 0 {
        return "0s".to_owned();
    }
    fn decimal(whole: u128, remainder: u128, width: usize, suffix: &str) -> String {
        if remainder == 0 {
            return format!("{whole}{suffix}");
        }
        let fraction = format!("{remainder:0width$}")
            .trim_end_matches('0')
            .to_owned();
        format!("{whole}.{fraction}{suffix}")
    }
    if nanos < 1_000 {
        return format!("{nanos}ns");
    }
    if nanos < 1_000_000 {
        return decimal(nanos / 1_000, nanos % 1_000, 3, "µs");
    }
    if nanos < 1_000_000_000 {
        return decimal(nanos / 1_000_000, nanos % 1_000_000, 6, "ms");
    }

    let seconds = nanos / 1_000_000_000;
    let fraction = nanos % 1_000_000_000;
    let hours = seconds / 3_600;
    let minutes = (seconds % 3_600) / 60;
    let seconds = seconds % 60;
    let seconds = decimal(seconds, fraction, 9, "s");
    if hours > 0 {
        format!("{hours}h{minutes}m{seconds}")
    } else if minutes > 0 {
        format!("{minutes}m{seconds}")
    } else {
        seconds
    }
}

/// Trace logging control bits sent to TiKV.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[repr(transparent)]
pub struct TraceControlFlags(pub u64);

impl TraceControlFlags {
    pub const IMMEDIATE_LOG: Self = Self(1 << 0);
    pub const TIKV_CATEGORY_REQUEST: Self = Self(1 << 1);
    pub const TIKV_CATEGORY_WRITE_DETAILS: Self = Self(1 << 2);
    pub const TIKV_CATEGORY_READ_DETAILS: Self = Self(1 << 3);

    pub const fn has(self, flag: Self) -> bool {
        self.0 & flag.0 != 0
    }

    pub const fn with(self, flag: Self) -> Self {
        Self(self.0 | flag.0)
    }
}

impl BitOr for TraceControlFlags {
    type Output = Self;

    fn bitor(self, right: Self) -> Self::Output {
        Self(self.0 | right.0)
    }
}

impl BitOrAssign for TraceControlFlags {
    fn bitor_assign(&mut self, right: Self) {
        self.0 |= right.0;
    }
}

/// Client trace-event family. Known values match client-go, while the public
/// numeric representation retains unknown values introduced by consumers or
/// future client-go versions.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
#[repr(transparent)]
pub struct Category(pub u32);

#[allow(non_upper_case_globals)]
impl Category {
    pub const TransactionTwoPhaseCommit: Self = Self(0);
    pub const TransactionLockResolve: Self = Self(1);
    pub const KvRequest: Self = Self(2);
    pub const RegionCache: Self = Self(3);

    pub const fn from_raw(value: u32) -> Self {
        Self(value)
    }

    pub const fn as_raw(self) -> u32 {
        self.0
    }
}

/// Native structured field passed to a trace event handler.
#[derive(Clone)]
pub struct TraceField {
    pub name: String,
    value: Arc<dyn Any + Send + Sync>,
}

impl TraceField {
    pub fn new<V>(name: impl Into<String>, value: V) -> Self
    where
        V: Any + Send + Sync,
    {
        Self {
            name: name.into(),
            value: Arc::new(value),
        }
    }

    pub fn value<V: Any + Send + Sync>(&self) -> Option<&V> {
        self.value.downcast_ref()
    }
}

impl std::fmt::Debug for TraceField {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TraceField")
            .field("name", &self.name)
            .field("value_type", &self.value.type_id())
            .finish()
    }
}

/// Go's valueCtx. The erased value lives in the node's allocation, and each
/// derived context keeps its parent's values alive.
struct ContextValue<V: ?Sized = dyn Any + Send + Sync> {
    key: TypeId,
    parent: Option<Arc<ContextValue>>,
    value: V,
}

impl<V: ?Sized> Drop for ContextValue<V> {
    fn drop(&mut self) {
        // Release a long, uniquely owned chain without recursing through
        // Arc::drop. A shared parent still belongs to another context.
        let mut parent = self.parent.take();
        while let Some(mut node) = parent {
            parent = crate::util::sync::unique_mut(&mut node).and_then(|node| node.parent.take());
        }
    }
}

/// Immutable context supporting type-keyed values and trace-ID propagation.
#[derive(Clone, Default)]
pub struct TraceContext {
    values: Option<Arc<ContextValue>>,
    /// Go `ContextWithTraceID`: shared with every request sent under the
    /// context.
    trace_id: Option<Bytes>,
    // The values every request reads have a field, which a derived context
    // sets without an allocation and a reader finds without a walk.
    /// client-go `retry.TxnStartKey`.
    pub(crate) txn_start_ts: Option<u64>,
    /// client-go `util.ExecDetailsKey`.
    pub(crate) exec_details: Option<Arc<crate::util::ExecDetails>>,
    /// client-go's `interceptorCtxKey`.
    pub(crate) rpc_interceptor: Option<Arc<crate::interceptor::RpcInterceptorChain>>,
}

/// The statement a context's requests name in `kvrpcpb.Context.source_stmt`
/// (TiDB `tracing.TraceInfo`).
struct SourceStmtKey;

impl TraceContext {
    pub fn new() -> Self {
        Self::default()
    }

    /// True when neither values nor a trace ID are attached.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.values.is_none()
            && self.trace_id.is_none()
            && self.txn_start_ts.is_none()
            && self.exec_details.is_none()
            && self.rpc_interceptor.is_none()
    }

    /// Return a derived context with a value keyed by the marker type `K`.
    pub fn with_value<K, V>(&self, value: V) -> Self
    where
        K: 'static,
        V: Any + Send + Sync,
    {
        let mut derived = self.clone();
        derived.values = Some(Arc::new(ContextValue {
            key: TypeId::of::<K>(),
            parent: derived.values.take(),
            value,
        }));
        derived
    }

    pub fn value<K, V>(&self) -> Option<&V>
    where
        K: 'static,
        V: Any + Send + Sync,
    {
        let key = TypeId::of::<K>();
        let mut node = self.values.as_deref();
        while let Some(current) = node {
            if current.key == key {
                return current.value.downcast_ref();
            }
            node = current.parent.as_deref();
        }
        None
    }

    pub fn with_trace_id(&self, trace_id: impl Into<Bytes>) -> Self {
        let mut derived = self.clone();
        derived.set_trace_id(trace_id);
        derived
    }

    /// [`Self::with_trace_id`] on a context its caller owns.
    pub fn set_trace_id(&mut self, trace_id: impl Into<Bytes>) {
        self.trace_id = Some(trace_id.into());
    }

    /// A context whose requests carry `source` (TiDB
    /// `tracing.ContextWithTraceInfo`, which its `injectTraceClient` writes
    /// into every request).
    pub fn with_source_stmt(&self, source: kvrpcpb::SourceStmt) -> Self {
        self.with_value::<SourceStmtKey, _>(source)
    }

    /// The statement the context's requests come from.
    pub fn source_stmt(&self) -> Option<&kvrpcpb::SourceStmt> {
        self.value::<SourceStmtKey, _>()
    }

    /// Writes the context's trace fields into a request's: client-go
    /// `SendReqCtx`'s `req.TraceId` (when the context has one) and
    /// `req.TraceControlFlags`, and TiDB `injectTraceClient`'s source
    /// statement.
    pub(crate) fn stamp(&self, context: &mut kvrpcpb::Context) {
        if let Some(trace_id) = self.shared_trace_id() {
            context.trace_id = trace_id.clone();
        }
        context.trace_control_flags = trace_control_flags(self).0;
        self.stamp_source_stmt(context);
    }

    pub(crate) fn stamp_source_stmt(&self, context: &mut kvrpcpb::Context) {
        if let Some(source) = self.source_stmt() {
            let slot = context.source_stmt.get_or_insert_with(Default::default);
            slot.connection_id = source.connection_id;
            slot.session_alias.clone_from(&source.session_alias);
        }
    }

    pub fn trace_id(&self) -> Option<&[u8]> {
        self.trace_id.as_deref()
    }

    /// The non-empty trace ID, as the bytes its requests share.
    pub(crate) fn shared_trace_id(&self) -> Option<&Bytes> {
        self.trace_id.as_ref().filter(|trace_id| !trace_id.is_empty())
    }
}

pub type TraceEventHandler =
    Arc<dyn Fn(&TraceContext, Category, &str, &[TraceField]) + Send + Sync>;
pub type CategoryEnabledHandler = Arc<dyn Fn(Category) -> bool + Send + Sync>;
pub type TraceControlExtractor = Arc<dyn Fn(&TraceContext) -> TraceControlFlags + Send + Sync>;
/// Native counterpart of grpc-opentracing's global text-map injector.
/// Implementations add the active trace carrier to outgoing gRPC metadata.
pub type GrpcTraceMetadataInjector = Arc<dyn Fn(&mut tonic::metadata::MetadataMap) + Send + Sync>;

fn no_op_event(_: &TraceContext, _: Category, _: &str, _: &[TraceField]) {}
fn no_categories(_: Category) -> bool {
    false
}
fn default_trace_control(_: &TraceContext) -> TraceControlFlags {
    TraceControlFlags::TIKV_CATEGORY_REQUEST
}
fn no_op_grpc_trace_injector(_: &mut tonic::metadata::MetadataMap) {}

// The installed handlers, read on every request (Go keeps them in plain
// package variables). A load takes no lock and writes no shared counter;
// installing one is rare.
lazy_static! {
    static ref TRACE_EVENT_HANDLER: arc_swap::ArcSwap<TraceEventHandler> =
        arc_swap::ArcSwap::from_pointee(Arc::new(no_op_event));
    static ref CATEGORY_ENABLED_HANDLER: arc_swap::ArcSwap<CategoryEnabledHandler> =
        arc_swap::ArcSwap::from_pointee(Arc::new(no_categories));
    static ref TRACE_CONTROL_EXTRACTOR: arc_swap::ArcSwap<TraceControlExtractor> =
        arc_swap::ArcSwap::from_pointee(Arc::new(default_trace_control));
    static ref GRPC_TRACE_METADATA_INJECTOR: arc_swap::ArcSwap<GrpcTraceMetadataInjector> =
        arc_swap::ArcSwap::from_pointee(Arc::new(no_op_grpc_trace_injector));
}

static GRPC_OPEN_TRACING_ENABLED: crate::go::TaskLocal<bool> = crate::go::TaskLocal::new();
static ACTIVE_TRACE_CONTEXT: crate::go::TaskLocal<TraceContext> = crate::go::TaskLocal::new();

/// Run an asynchronous client operation with an active trace context.
///
/// This is Rust's task-local counterpart to passing client-go's
/// `context.Context` through a request. Request plans capture the context so
/// it survives region fan-out into independently spawned tasks.
pub fn with_trace_context<F>(context: TraceContext, future: F) -> impl Future<Output = F::Output>
where
    F: Future,
{
    ACTIVE_TRACE_CONTEXT.scope(context, future)
}

/// [`with_trace_context`] for synchronous code: `run` and everything it
/// starts on this thread see `context` as the active one, with no executor
/// of its own (so `run` may block on futures itself).
pub fn with_trace_context_sync<R>(context: TraceContext, run: impl FnOnce() -> R) -> R {
    ACTIVE_TRACE_CONTEXT.sync_scope(context, run)
}

/// [`with_trace_context`] for the synchronous client-go stack: `run` and
/// everything it calls see `context`, also while the goroutine parks on a
/// future, as Go's `ctx` travels with the call ([`crate::go::TaskLocal`]).
pub fn with_trace_context_blocking<R>(context: TraceContext, run: impl FnOnce() -> R) -> R {
    ACTIVE_TRACE_CONTEXT.sync_scope(context, run)
}

/// Scope a future spawned for one shard of a request to the spawning task's
/// trace context, as client-go's batch goroutines share the request's `ctx`.
/// A caller with a large shard future boxes it before the wrappers, so the
/// scope moves a pointer; the spawn then holds the wrapped future in the one
/// allocation of its goroutine.
pub(crate) fn inherit_trace_context<F>(future: F) -> impl Future<Output = F::Output>
where
    F: Future,
{
    // An empty or absent context reads as none, so a shard of a caller
    // without one needs no scope (on a new goroutine, a scope is its
    // task-local table's first allocation).
    match current_active_trace_context() {
        Some(context) => futures::future::Either::Left(ACTIVE_TRACE_CONTEXT.scope(context, future)),
        None => futures::future::Either::Right(future),
    }
}

#[cfg(test)]
#[pin_project::pin_project(project = InheritedShardProj)]
pub(crate) enum InheritedShardFuture<F: Future> {
    Direct(#[pin] F),
    TraceOnly(#[pin] crate::go::TaskLocalFuture<TraceContext, F>),
    Full(#[pin] std::pin::Pin<Box<dyn Future<Output = F::Output> + Send>>),
}

#[cfg(test)]
impl<F: Future> Future for InheritedShardFuture<F> {
    type Output = F::Output;

    #[inline]
    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        match self.project() {
            InheritedShardProj::Direct(fut) => fut.poll(cx),
            InheritedShardProj::TraceOnly(fut) => fut.poll(cx),
            InheritedShardProj::Full(fut) => fut.poll(cx),
        }
    }
}

#[cfg(test)]
/// Scope a spawned shard future to the caller's active trace context,
/// background RPC cancellation, and client span scope without nested `Either`
/// copies or an extra `Box::pin` heap allocation on the common path.
pub(crate) fn inherit_shard_context<F>(future: F) -> InheritedShardFuture<F>
where
F: Future + Send + 'static,
{
let trace_ctx = current_active_trace_context();
let bg_cancel = crate::async_util::background_rpc_cancellation();
let client_span = CLIENT_SPAN_SCOPE
    .try_with(|scope| match scope {
        ClientSpanScope::Bo(slot) => ClientSpanScope::Bo(slot.copied()),
        ClientSpanScope::Ctx(context) => ClientSpanScope::Ctx(context.clone()),
    })
    .ok();
match (trace_ctx, bg_cancel, client_span) {
    (None, None, None) => InheritedShardFuture::Direct(future),
    (Some(ctx), None, None) => {
        InheritedShardFuture::TraceOnly(ACTIVE_TRACE_CONTEXT.scope(ctx, future))
    }
    (trace_ctx, bg_cancel, client_span) => {
        let scoped: std::pin::Pin<Box<dyn Future<Output = F::Output> + Send>> =
            match (trace_ctx, bg_cancel, client_span) {
                (Some(ctx), Some(owner), Some(span)) => Box::pin(ACTIVE_TRACE_CONTEXT.scope(
                    ctx,
                    crate::async_util::with_background_rpc_context(
                        owner,
                        CLIENT_SPAN_SCOPE.scope(span, future),
                    ),
                )),
                (Some(ctx), Some(owner), None) => Box::pin(ACTIVE_TRACE_CONTEXT.scope(
                    ctx,
                    crate::async_util::with_background_rpc_context(owner, future),
                )),
                (Some(ctx), None, Some(span)) => Box::pin(
                    ACTIVE_TRACE_CONTEXT.scope(ctx, CLIENT_SPAN_SCOPE.scope(span, future)),
                ),
                (None, Some(owner), Some(span)) => Box::pin(
                    crate::async_util::with_background_rpc_context(
                        owner,
                        CLIENT_SPAN_SCOPE.scope(span, future),
                    ),
                ),
                (None, Some(owner), None) => {
                    Box::pin(crate::async_util::with_background_rpc_context(owner, future))
                }
                (None, None, Some(span)) => Box::pin(CLIENT_SPAN_SCOPE.scope(span, future)),
                (None, None, None) | (Some(_), None, None) => unreachable!(),
            };
        InheritedShardFuture::Full(scoped)
    }
}
}


/// Look at the active trace context without cloning it.
pub fn with_active_trace_context<R>(read: impl FnOnce(&TraceContext) -> R) -> Option<R> {
    ACTIVE_TRACE_CONTEXT.try_with(read).ok()
}

/// The active non-empty trace context scoped to the running task, or `None`.
#[inline]
pub fn current_active_trace_context() -> Option<TraceContext> {
    ACTIVE_TRACE_CONTEXT
        .try_with(|ctx| (!ctx.is_empty()).then(|| ctx.clone()))
        .ok()
        .flatten()
}

/// The trace context the running task is scoped to (client-go's `ctx`), or an
/// empty one.
pub fn current_trace_context() -> TraceContext {
    ACTIVE_TRACE_CONTEXT
        .try_with(TraceContext::clone)
        .ok()
        .unwrap_or_default()
}

static TRACE_EVENT_CUSTOM: AtomicBool = AtomicBool::new(false);
static CATEGORY_ENABLED_CUSTOM: AtomicBool = AtomicBool::new(false);
static TRACE_CONTROL_CUSTOM: AtomicBool = AtomicBool::new(false);
static GRPC_TRACE_INJECTOR_CUSTOM: AtomicBool = AtomicBool::new(false);

/// Replace the event handler; `None` restores the no-op implementation.
pub fn set_trace_event_handler(handler: Option<TraceEventHandler>) {
    let is_custom = handler.is_some();
    TRACE_EVENT_HANDLER.store(Arc::new(handler.unwrap_or_else(|| Arc::new(no_op_event))));
    TRACE_EVENT_CUSTOM.store(is_custom, AtomicOrdering::Release);
}

/// Replace the category predicate; `None` restores the always-disabled implementation.
pub fn set_category_enabled_handler(handler: Option<CategoryEnabledHandler>) {
    let is_custom = handler.is_some();
    CATEGORY_ENABLED_HANDLER.store(Arc::new(handler.unwrap_or_else(|| Arc::new(no_categories))));
    CATEGORY_ENABLED_CUSTOM.store(is_custom, AtomicOrdering::Release);
}

/// Emit an event through the currently registered handler.
#[inline]
pub fn trace_event(context: &TraceContext, category: Category, name: &str, fields: &[TraceField]) {
    if !TRACE_EVENT_CUSTOM.load(AtomicOrdering::Acquire) {
        return;
    }
    (TRACE_EVENT_HANDLER.load())(context, category, name, fields);
}

#[inline]
pub fn is_category_enabled(category: Category) -> bool {
    if !CATEGORY_ENABLED_CUSTOM.load(AtomicOrdering::Acquire) {
        return false;
    }
    (CATEGORY_ENABLED_HANDLER.load())(category)
}

/// Replace the control extractor; `None` restores request-category tracing.
pub fn set_trace_control_extractor(extractor: Option<TraceControlExtractor>) {
    let is_custom = extractor.is_some();
    TRACE_CONTROL_EXTRACTOR.store(Arc::new(extractor.unwrap_or_else(|| Arc::new(default_trace_control))));
    TRACE_CONTROL_CUSTOM.store(is_custom, AtomicOrdering::Release);
}

/// Installs the process-wide carrier injector used when
/// [`crate::Config::open_tracing_enable`] is true. `None` restores the no-op
/// global tracer behavior.
pub fn set_grpc_trace_metadata_injector(injector: Option<GrpcTraceMetadataInjector>) {
    let is_custom = injector.is_some();
    GRPC_TRACE_METADATA_INJECTOR.store(Arc::new(injector.unwrap_or_else(|| Arc::new(no_op_grpc_trace_injector))));
    GRPC_TRACE_INJECTOR_CUSTOM.store(is_custom, AtomicOrdering::Release);
}

pub(crate) fn with_grpc_open_tracing<F>(enabled: bool, future: F) -> impl Future<Output = F::Output>
where
    F: Future,
{
    GRPC_OPEN_TRACING_ENABLED.scope(enabled, future)
}

struct OutgoingMetadataKey;

/// Go `metadata.AppendToOutgoingContext`: every gRPC call made under the
/// returned context sends `pairs` in its header.
pub fn context_with_outgoing_metadata(
    context: &TraceContext,
    pairs: Vec<(&'static str, String)>,
) -> TraceContext {
    context.with_value::<OutgoingMetadataKey, _>(pairs)
}

pub fn outgoing_metadata_from_context(context: &TraceContext) -> &[(&'static str, String)] {
    context
        .value::<OutgoingMetadataKey, Vec<(&'static str, String)>>()
        .map_or(&[], Vec::as_slice)
}

/// Adds the running context's outgoing metadata to one gRPC call.
pub(crate) fn append_outgoing_metadata(call: &mut tonic::metadata::MetadataMap) {
    with_active_trace_context(|context| {
        for (key, value) in outgoing_metadata_from_context(context) {
            if let Ok(value) = value.parse() {
                call.append(*key, value);
            }
        }
    });
}

pub(crate) fn inject_current_grpc_trace_metadata(metadata: &mut tonic::metadata::MetadataMap) {
    if !GRPC_TRACE_INJECTOR_CUSTOM.load(AtomicOrdering::Acquire) {
        return;
    }
    if GRPC_OPEN_TRACING_ENABLED.try_with(|enabled| *enabled) != Ok(true) {
        return;
    }
    (GRPC_TRACE_METADATA_INJECTOR.load())(metadata);
}

pub(crate) fn inject_grpc_trace_metadata(
    metadata: &mut tonic::metadata::MetadataMap,
    enabled: bool,
) {
    if !enabled || !GRPC_TRACE_INJECTOR_CUSTOM.load(AtomicOrdering::Acquire) {
        return;
    }
    (GRPC_TRACE_METADATA_INJECTOR.load())(metadata);
}

#[inline]
pub fn trace_control_flags(context: &TraceContext) -> TraceControlFlags {
    if !TRACE_CONTROL_CUSTOM.load(AtomicOrdering::Acquire) {
        return default_trace_control(context);
    }
    (TRACE_CONTROL_EXTRACTOR.load())(context)
}

pub fn immediate_logging_enabled(context: &TraceContext) -> bool {
    trace_control_flags(context).has(TraceControlFlags::IMMEDIATE_LOG)
}

#[derive(Clone, Copy)]
pub(crate) enum TransactionBatchKind {
    Prewrite,
    Commit,
}

#[doc(hidden)]
#[derive(Clone)]
pub struct TransactionBatchTrace {
    pub(crate) context: TraceContext,
    pub(crate) kind: TransactionBatchKind,
    pub(crate) start_ts: u64,
    pub(crate) commit_ts: u64,
    pub(crate) region_id: u64,
    pub(crate) is_primary: bool,
    pub(crate) key_count: usize,
}

impl TransactionBatchTrace {
    pub(crate) fn emit_start(&self) {
        if !is_category_enabled(Category::TransactionTwoPhaseCommit) {
            return;
        }
        let mut fields = vec![TraceField::new("startTS", self.start_ts)];
        if matches!(self.kind, TransactionBatchKind::Commit) {
            fields.push(TraceField::new("commitTS", self.commit_ts));
        }
        fields.extend([
            TraceField::new("regionID", self.region_id),
            TraceField::new("isPrimary", self.is_primary),
            TraceField::new("keyCount", self.key_count),
        ]);
        trace_event(
            &self.context,
            Category::TransactionTwoPhaseCommit,
            match self.kind {
                TransactionBatchKind::Prewrite => "prewrite.batch.start",
                TransactionBatchKind::Commit => "commit.batch.start",
            },
            &fields,
        );
    }

    pub(crate) fn emit_result(&self, success: bool, response_error: bool) {
        // client-go's commit path emits a false result only when SendReq
        // itself fails. A key error carried by CommitResponse returns without
        // a commit.batch.result event. Prewrite emits its terminal result for
        // both request and response errors.
        if response_error && matches!(self.kind, TransactionBatchKind::Commit) {
            return;
        }
        if !is_category_enabled(Category::TransactionTwoPhaseCommit) {
            return;
        }
        trace_event(
            &self.context,
            Category::TransactionTwoPhaseCommit,
            match self.kind {
                TransactionBatchKind::Prewrite => "prewrite.batch.result",
                TransactionBatchKind::Commit => "commit.batch.result",
            },
            &[
                TraceField::new("regionID", self.region_id),
                TraceField::new("success", success),
            ],
        );
    }
}

#[cfg(test)]
mod tests {
    #![allow(non_snake_case)]

    use super::*;
    use serial_test::serial;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

    fn reset_handlers() {
        set_trace_event_handler(None);
        set_category_enabled_handler(None);
        set_trace_control_extractor(None);
        set_grpc_trace_metadata_injector(None);
    }

    /// A spawned task's inherited client-span scope holds the task's future
    /// once.
    #[test]
    fn inherited_client_spans_hold_their_future_once() {
        let buffer = [0u8; 4096];
        let future = async move {
            std::future::ready(()).await;
            buffer.len()
        };
        let inner = std::mem::size_of_val(&future);
        let inherited = inherit_client_spans(future);
        let size = std::mem::size_of_val(&inherited);
        assert!(size < inner + 256, "{size} bytes for a {inner}-byte future");
    }

    #[test]
    fn source_go_trace_flags_test_TestTraceControlFlags_Has() {
        let flags = TraceControlFlags::IMMEDIATE_LOG | TraceControlFlags::TIKV_CATEGORY_REQUEST;
        assert!(flags.has(TraceControlFlags::IMMEDIATE_LOG));
        assert!(flags.has(TraceControlFlags::TIKV_CATEGORY_REQUEST));
        assert!(!flags.has(TraceControlFlags::TIKV_CATEGORY_WRITE_DETAILS));
        assert!(!flags.has(TraceControlFlags::TIKV_CATEGORY_READ_DETAILS));
        assert!(!TraceControlFlags::default().has(TraceControlFlags::IMMEDIATE_LOG));
    }

    #[test]
    fn source_go_trace_flags_test_TestTraceControlFlags_With() {
        let mut flags = TraceControlFlags::default();
        flags = flags.with(TraceControlFlags::IMMEDIATE_LOG);
        assert!(flags.has(TraceControlFlags::IMMEDIATE_LOG));
        assert!(!flags.has(TraceControlFlags::TIKV_CATEGORY_REQUEST));
        flags = flags.with(TraceControlFlags::TIKV_CATEGORY_REQUEST);
        assert!(flags.has(TraceControlFlags::IMMEDIATE_LOG));
        assert!(flags.has(TraceControlFlags::TIKV_CATEGORY_REQUEST));
        flags = flags.with(TraceControlFlags::IMMEDIATE_LOG);
        assert!(flags.has(TraceControlFlags::IMMEDIATE_LOG));
    }

    #[test]
    fn source_go_trace_flags_test_TestTraceControlFlags_CombinedOperations() {
        let flags = TraceControlFlags::default()
            .with(TraceControlFlags::IMMEDIATE_LOG)
            .with(TraceControlFlags::TIKV_CATEGORY_REQUEST)
            .with(TraceControlFlags::TIKV_CATEGORY_WRITE_DETAILS)
            .with(TraceControlFlags::TIKV_CATEGORY_READ_DETAILS);
        assert!(flags.has(TraceControlFlags::IMMEDIATE_LOG));
        assert!(flags.has(TraceControlFlags::TIKV_CATEGORY_REQUEST));
        assert!(flags.has(TraceControlFlags::TIKV_CATEGORY_WRITE_DETAILS));
        assert!(flags.has(TraceControlFlags::TIKV_CATEGORY_READ_DETAILS));
    }

    #[test]
    fn source_go_trace_flags_test_TestTraceControlFlags_BitValues() {
        assert_eq!(TraceControlFlags::IMMEDIATE_LOG, TraceControlFlags(1 << 0));
        assert_eq!(
            TraceControlFlags::TIKV_CATEGORY_REQUEST,
            TraceControlFlags(1 << 1)
        );
        assert_eq!(
            TraceControlFlags::TIKV_CATEGORY_WRITE_DETAILS,
            TraceControlFlags(1 << 2)
        );
        assert_eq!(
            TraceControlFlags::TIKV_CATEGORY_READ_DETAILS,
            TraceControlFlags(1 << 3)
        );
        assert_ne!(
            TraceControlFlags::IMMEDIATE_LOG,
            TraceControlFlags::TIKV_CATEGORY_REQUEST
        );
        assert_ne!(
            TraceControlFlags::TIKV_CATEGORY_WRITE_DETAILS,
            TraceControlFlags::TIKV_CATEGORY_READ_DETAILS
        );
        assert_eq!(
            (TraceControlFlags::IMMEDIATE_LOG
                | TraceControlFlags::TIKV_CATEGORY_REQUEST
                | TraceControlFlags::TIKV_CATEGORY_WRITE_DETAILS
                | TraceControlFlags::TIKV_CATEGORY_READ_DETAILS)
                .0,
            0b1111
        );
    }

    #[test]
    #[serial]
    fn source_go_trace_trace_test_TestTraceControlExtractor() {
        reset_handlers();
        let context = TraceContext::new();
        let default_flags = trace_control_flags(&context);
        assert_eq!(default_flags, TraceControlFlags::TIKV_CATEGORY_REQUEST);
        assert!(default_flags.has(TraceControlFlags::TIKV_CATEGORY_REQUEST));
        assert!(!default_flags.has(TraceControlFlags::IMMEDIATE_LOG));
        assert!(!immediate_logging_enabled(&context));

        set_trace_control_extractor(Some(Arc::new(|_| {
            TraceControlFlags::IMMEDIATE_LOG | TraceControlFlags::TIKV_CATEGORY_REQUEST
        })));
        let flags = trace_control_flags(&context);
        assert!(flags.has(TraceControlFlags::IMMEDIATE_LOG));
        assert!(flags.has(TraceControlFlags::TIKV_CATEGORY_REQUEST));
        assert!(!flags.has(TraceControlFlags::TIKV_CATEGORY_WRITE_DETAILS));
        assert!(immediate_logging_enabled(&context));

        struct FlagsKey;
        set_trace_control_extractor(Some(Arc::new(|context| {
            context
                .value::<FlagsKey, TraceControlFlags>()
                .copied()
                .unwrap_or_default()
        })));
        assert_eq!(trace_control_flags(&context), TraceControlFlags::default());
        assert!(!immediate_logging_enabled(&context));
        let detailed = context.with_value::<FlagsKey, _>(
            TraceControlFlags::TIKV_CATEGORY_WRITE_DETAILS
                | TraceControlFlags::TIKV_CATEGORY_READ_DETAILS,
        );
        assert!(trace_control_flags(&detailed).has(TraceControlFlags::TIKV_CATEGORY_WRITE_DETAILS));
        assert!(trace_control_flags(&detailed).has(TraceControlFlags::TIKV_CATEGORY_READ_DETAILS));
        assert!(!trace_control_flags(&detailed).has(TraceControlFlags::IMMEDIATE_LOG));
        assert!(!immediate_logging_enabled(&detailed));

        let immediate = context.with_value::<FlagsKey, _>(TraceControlFlags::IMMEDIATE_LOG);
        assert!(immediate_logging_enabled(&immediate));

        set_trace_control_extractor(None);
        assert_eq!(
            trace_control_flags(&detailed),
            TraceControlFlags::TIKV_CATEGORY_REQUEST
        );
        assert!(!immediate_logging_enabled(&detailed));
        reset_handlers();
    }

    #[test]
    #[serial]
    fn source_go_trace_trace_test_TestTraceEventFunc() {
        reset_handlers();
        let called = Arc::new(AtomicBool::new(false));
        let observed = called.clone();
        set_trace_event_handler(Some(Arc::new(move |_, category, name, fields| {
            assert_eq!(category, Category::TransactionTwoPhaseCommit);
            assert_eq!(name, "test");
            assert_eq!(fields.len(), 1);
            assert_eq!(fields[0].name, "key");
            assert_eq!(fields[0].value::<&str>(), Some(&"value"));
            observed.store(true, Ordering::SeqCst);
        })));
        trace_event(
            &TraceContext::new(),
            Category::TransactionTwoPhaseCommit,
            "test",
            &[TraceField::new("key", "value")],
        );
        assert!(called.load(Ordering::SeqCst));

        called.store(false, Ordering::SeqCst);
        set_trace_event_handler(None);
        trace_event(
            &TraceContext::new(),
            Category::TransactionTwoPhaseCommit,
            "test",
            &[TraceField::new("key", "value")],
        );
        assert!(!called.load(Ordering::SeqCst));
        reset_handlers();
    }

    #[test]
    #[serial]
    fn source_go_trace_trace_test_TestIsCategoryEnabledFunc() {
        reset_handlers();
        assert!(!is_category_enabled(Category::TransactionTwoPhaseCommit));
        set_category_enabled_handler(Some(Arc::new(|category| {
            category == Category::TransactionTwoPhaseCommit
        })));
        assert!(is_category_enabled(Category::TransactionTwoPhaseCommit));
        assert!(!is_category_enabled(Category::TransactionLockResolve));
        set_category_enabled_handler(None);
        assert!(!is_category_enabled(Category::TransactionTwoPhaseCommit));
        reset_handlers();
    }

    #[test]
    #[serial]
    fn source_uncovered_unknown_category_values_reach_registered_handlers() {
        reset_handlers();
        assert_eq!(Category::default(), Category::TransactionTwoPhaseCommit);
        let unknown = Category(99);
        set_category_enabled_handler(Some(Arc::new(move |category| category == unknown)));
        assert!(is_category_enabled(unknown));

        let observed = Arc::new(AtomicU32::new(0));
        let event_category = observed.clone();
        set_trace_event_handler(Some(Arc::new(move |_, category, _, _| {
            event_category.store(category.0, Ordering::SeqCst);
        })));
        trace_event(&TraceContext::new(), unknown, "future.category", &[]);
        assert_eq!(observed.load(Ordering::SeqCst), 99);
        reset_handlers();
    }

    #[test]
    fn source_go_trace_trace_test_TestTraceIDContext() {
        let context = TraceContext::new();
        assert_eq!(context.trace_id(), None);
        let first = context.with_trace_id(vec![1, 2, 3, 4, 5]);
        assert_eq!(first.trace_id(), Some(&[1, 2, 3, 4, 5][..]));
        let second = first.with_trace_id(vec![6, 7, 8, 9, 10]);
        assert_eq!(second.trace_id(), Some(&[6, 7, 8, 9, 10][..]));
        assert_eq!(first.trace_id(), Some(&[1, 2, 3, 4, 5][..]));
    }

    #[test]
    fn capturing_a_trace_context_shares_its_value_storage() {
        struct Statement;
        struct Request;
        let caller = TraceContext::new()
            .with_value::<Statement, _>(17_u64)
            .with_trace_id(vec![1, 2]);
        with_trace_context_sync(caller.clone(), || {
            let captured = current_trace_context();
            assert!(Arc::ptr_eq(
                caller.values.as_ref().unwrap(),
                captured.values.as_ref().unwrap(),
            ));
            let child = captured.with_value::<Request, _>(true);
            let shadow = child
                .with_value::<Statement, _>("new")
                .with_trace_id(vec![3]);
            assert_eq!(shadow.value::<Statement, u64>(), None);
            assert_eq!(shadow.value::<Statement, &str>(), Some(&"new"));
            assert_eq!(shadow.value::<Request, bool>(), Some(&true));
            assert_eq!(child.value::<Statement, u64>(), Some(&17));
            assert_eq!(caller.value::<Request, bool>(), None);
            assert_eq!(current_trace_context().trace_id(), Some(&[1, 2][..]));
        });
    }

    #[test]
    fn dropping_deeply_derived_contexts_leaves_the_shared_parent_readable() {
        struct Key;
        let parent = TraceContext::new().with_value::<Key, _>(0);
        let mut child = parent.clone();
        for value in 1..100_000 {
            child = child.with_value::<Key, _>(value);
        }
        assert_eq!(child.value::<Key, i32>(), Some(&99_999));
        drop(child);
        assert_eq!(parent.value::<Key, i32>(), Some(&0));
    }

    #[tokio::test]
    async fn task_local_trace_context_is_nested_and_restored() {
        struct Marker;

        assert_eq!(current_trace_context().trace_id(), None);
        let outer = TraceContext::new()
            .with_trace_id(vec![1])
            .with_value::<Marker, _>("outer");
        with_trace_context(outer, async {
            assert_eq!(current_trace_context().trace_id(), Some(&[1][..]));
            assert_eq!(
                current_trace_context().value::<Marker, &str>(),
                Some(&"outer")
            );
            with_trace_context(TraceContext::new().with_trace_id(vec![2]), async {
                assert_eq!(current_trace_context().trace_id(), Some(&[2][..]));
            })
            .await;
            assert_eq!(current_trace_context().trace_id(), Some(&[1][..]));
        })
        .await;
        assert_eq!(current_trace_context().trace_id(), None);
    }

    fn timing_millis(span: &ExecutionDetailSpan) -> Vec<(&'static str, u128, u128, bool)> {
        span.timeline()
            .into_iter()
            .map(|timing| {
                (
                    timing.name,
                    timing.start_offset.as_millis(),
                    timing.duration.as_millis(),
                    timing.asynchronous,
                )
            })
            .collect()
    }

    #[test]
    fn execution_detail_tree_and_historical_timeline_match_client_go() {
        assert_eq!(
            build_execution_detail_span(&kvrpcpb::ExecDetailsV2::default()),
            None
        );

        let rpc_only = build_execution_detail_span(&kvrpcpb::ExecDetailsV2 {
            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                total_rpc_wall_time_ns: 1_000_000_000,
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            rpc_only.to_string(),
            "tikv.RPC[1s]{ tikv.Wait tikv.Process tikv.Suspend }"
        );
        assert_eq!(
            timing_millis(&rpc_only),
            vec![("tikv.RPC", 0, 1_000, false)]
        );

        let time = kvrpcpb::TimeDetailV2 {
            total_rpc_wall_time_ns: 1_000_000_000,
            wait_wall_time_ns: 100_000_000,
            process_wall_time_ns: 500_000_000,
            process_suspend_wall_time_ns: 50_000_000,
            ..Default::default()
        };
        let timed = build_execution_detail_span(&kvrpcpb::ExecDetailsV2 {
            time_detail_v2: Some(time.clone()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            timed.to_string(),
            "tikv.RPC[1s]{ tikv.Wait[100ms] tikv.Process[500ms] tikv.Suspend[50ms] }"
        );
        assert_eq!(
            timing_millis(&timed),
            vec![
                ("tikv.Wait", 0, 100, false),
                ("tikv.Process", 100, 500, false),
                ("tikv.Suspend", 600, 50, false),
                ("tikv.RPC", 0, 1_000, false),
            ]
        );

        let scan = kvrpcpb::ScanDetailV2 {
            get_snapshot_nanos: 80_000_000,
            rocksdb_block_read_nanos: 200_000_000,
            ..Default::default()
        };
        let read = build_execution_detail_span(&kvrpcpb::ExecDetailsV2 {
            time_detail_v2: Some(time.clone()),
            scan_detail_v2: Some(scan.clone()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            read.to_string(),
            "tikv.RPC[1s]{ tikv.Wait[100ms]{ tikv.GetSnapshot[80ms] } tikv.Process[500ms]{ tikv.RocksDBBlockRead[200ms] } tikv.Suspend[50ms] }"
        );
        assert_eq!(
            timing_millis(&read),
            vec![
                ("tikv.GetSnapshot", 0, 80, false),
                ("tikv.Wait", 0, 100, false),
                ("tikv.RocksDBBlockRead", 100, 200, false),
                ("tikv.Process", 100, 500, false),
                ("tikv.Suspend", 600, 50, false),
                ("tikv.RPC", 0, 1_000, false),
            ]
        );

        let empty_write = build_execution_detail_span(&kvrpcpb::ExecDetailsV2 {
            time_detail_v2: Some(time),
            scan_detail_v2: Some(scan),
            write_detail: Some(kvrpcpb::WriteDetail::default()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            empty_write.to_string(),
            "tikv.RPC[1s]{ tikv.Wait[100ms]{ tikv.GetSnapshot[80ms] } tikv.Process[500ms] tikv.Suspend[50ms] tikv.AsyncWrite{ tikv.StoreBatchWait tikv.ProposeSendWait tikv.PersistLog'{ tikv.RaftDBWriteWait tikv.RaftDBWriteWAL tikv.RaftDBWriteMemtable } tikv.CommitLog tikv.ApplyBatchWait tikv.ApplyLog{ tikv.ApplyMutexLock tikv.ApplyWriteLeaderWait tikv.ApplyWriteWAL tikv.ApplyWriteMemtable } } }"
        );
        assert_eq!(
            timing_millis(&empty_write),
            vec![
                ("tikv.GetSnapshot", 0, 80, false),
                ("tikv.Wait", 0, 100, false),
                ("tikv.Process", 100, 500, false),
                ("tikv.Suspend", 600, 50, false),
                ("tikv.RPC", 0, 1_000, false),
            ]
        );

        let write = build_execution_detail_span(&kvrpcpb::ExecDetailsV2 {
            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                total_rpc_wall_time_ns: 1_000_000_000,
                ..Default::default()
            }),
            scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                get_snapshot_nanos: 80_000_000,
                ..Default::default()
            }),
            write_detail: Some(kvrpcpb::WriteDetail {
                store_batch_wait_nanos: 10_000_000,
                propose_send_wait_nanos: 10_000_000,
                persist_log_nanos: 100_000_000,
                raft_db_write_leader_wait_nanos: 20_000_000,
                raft_db_sync_log_nanos: 30_000_000,
                raft_db_write_memtable_nanos: 30_000_000,
                commit_log_nanos: 200_000_000,
                apply_batch_wait_nanos: 20_000_000,
                apply_log_nanos: 300_000_000,
                apply_mutex_lock_nanos: 10_000_000,
                apply_write_leader_wait_nanos: 10_000_000,
                apply_write_wal_nanos: 80_000_000,
                apply_write_memtable_nanos: 50_000_000,
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            write.to_string(),
            "tikv.RPC[1s]{ tikv.Wait{ tikv.GetSnapshot[80ms] } tikv.Process tikv.Suspend tikv.AsyncWrite{ tikv.StoreBatchWait[10ms] tikv.ProposeSendWait[10ms] tikv.PersistLog'[100ms]{ tikv.RaftDBWriteWait[20ms] tikv.RaftDBWriteWAL[30ms] tikv.RaftDBWriteMemtable[30ms] } tikv.CommitLog[200ms] tikv.ApplyBatchWait[20ms] tikv.ApplyLog[300ms]{ tikv.ApplyMutexLock[10ms] tikv.ApplyWriteLeaderWait[10ms] tikv.ApplyWriteWAL[80ms] tikv.ApplyWriteMemtable[50ms] } } }"
        );
        assert_eq!(
            timing_millis(&write),
            vec![
                ("tikv.GetSnapshot", 0, 80, false),
                ("tikv.Wait", 0, 80, false),
                ("tikv.StoreBatchWait", 80, 10, false),
                ("tikv.ProposeSendWait", 90, 10, false),
                ("tikv.RaftDBWriteWait", 100, 20, false),
                ("tikv.RaftDBWriteWAL", 120, 30, false),
                ("tikv.RaftDBWriteMemtable", 150, 30, false),
                ("tikv.PersistLog", 100, 100, true),
                ("tikv.CommitLog", 100, 200, false),
                ("tikv.ApplyBatchWait", 300, 20, false),
                ("tikv.ApplyMutexLock", 320, 10, false),
                ("tikv.ApplyWriteLeaderWait", 330, 10, false),
                ("tikv.ApplyWriteWAL", 340, 80, false),
                ("tikv.ApplyWriteMemtable", 420, 50, false),
                ("tikv.ApplyLog", 320, 300, false),
                ("tikv.AsyncWrite", 80, 540, false),
                ("tikv.RPC", 0, 1_000, false),
            ]
        );

        let legacy = build_execution_detail_span(&kvrpcpb::ExecDetailsV2 {
            time_detail: Some(kvrpcpb::TimeDetail {
                wait_wall_time_ms: 2,
                process_wall_time_ms: 3,
                total_rpc_wall_time_ns: 6_000_000,
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            legacy.to_string(),
            "tikv.RPC[6ms]{ tikv.Wait[2ms] tikv.Process[3ms] }"
        );
    }

    #[tokio::test]
    async fn execution_detail_scope_is_task_local_and_opt_in() {
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = observed.clone();
        let response = kvrpcpb::GetResponse {
            exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                    total_rpc_wall_time_ns: 1_000_000,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        let before = Instant::now();
        let start = crate::util::monotonic::Instant::now();
        trace_exec_details_response(start, &response);
        assert!(observed.lock().unwrap().is_empty());

        with_trace_exec_details(
            Arc::new(move |started_at, span| {
                sink.lock().unwrap().push((started_at, span.to_string()));
            }),
            async {
                trace_exec_details_response(start, &response);
            },
        )
        .await;
        let observed = observed.lock().unwrap();
        assert_eq!(observed.len(), 1);
        // The RPC's start, on the handler's clock.
        assert!(before <= observed[0].0 && observed[0].0 <= Instant::now());
        assert_eq!(
            observed[0].1,
            "tikv.RPC[1ms]{ tikv.Wait tikv.Process tikv.Suspend }"
        );
    }
}

/// Recording and rendering of [`ClientSpanEvent`]s for tests across the crate.
#[cfg(test)]
pub(crate) mod client_span_testing {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use super::{ClientSpanEvent, ClientSpanHandler};

    pub(crate) type Recorded = Arc<Mutex<Vec<ClientSpanEvent>>>;

    pub(crate) fn recorder() -> (ClientSpanHandler, Recorded) {
        let recorded = Recorded::default();
        let sink = recorded.clone();
        (
            Arc::new(move |event| sink.lock().unwrap().push(event)),
            recorded,
        )
    }

    /// One line per span start (indented two spaces per ancestor), per log
    /// event (`- event`) and per tag (`- tag key=value`), the latter two one
    /// level below their span, in event order. Like an opentracing recorder,
    /// a child or log may name a span that has finished (client-go's
    /// Backoffer ctx outlives its spans). Panics on a span that never
    /// finishes, finishes twice, or a parent that was never started.
    pub(crate) fn render(recorded: &Recorded) -> Vec<String> {
        let events = recorded.lock().unwrap().clone();
        let mut depth = HashMap::new();
        let mut open = std::collections::HashSet::new();
        let mut lines = Vec::new();
        let level_below = |depth: &HashMap<u64, usize>, id: Option<u64>| {
            id.map_or(0, |id| {
                depth.get(&id).expect("event names an unknown span") + 1
            })
        };
        for event in events {
            match event {
                ClientSpanEvent::Start {
                    id, parent, name, ..
                } => {
                    let level = level_below(&depth, parent);
                    depth.insert(id, level);
                    open.insert(id);
                    lines.push(format!("{}{name}", "  ".repeat(level)));
                }
                ClientSpanEvent::Finish { id, .. } => {
                    assert!(open.remove(&id), "span {id} finished twice");
                }
                ClientSpanEvent::Log { id, event, .. } => {
                    let level = level_below(&depth, id);
                    lines.push(format!("{}- {event}", "  ".repeat(level)));
                }
                ClientSpanEvent::Tag { id, key, value } => {
                    let level = level_below(&depth, id);
                    lines.push(format!("{}- tag {key}={value}", "  ".repeat(level)));
                }
            }
        }
        assert!(open.is_empty(), "unfinished spans: {open:?}");
        lines
    }

    /// [`render`] with the store address cut from send events.
    pub(crate) fn render_without_addresses(recorded: &Recorded) -> Vec<String> {
        render(recorded)
            .into_iter()
            .map(|line| match line.find(" at ") {
                Some(at) if line.contains("- send ") => line[..at].to_owned(),
                _ => line,
            })
            .collect()
    }
}

#[cfg(test)]
mod client_span_tests {
    use std::borrow::Cow;

    use super::client_span_testing::{recorder, render};
    use super::*;
    use crate::TimestampExt;

    #[tokio::test]
    async fn nothing_is_built_or_recorded_outside_a_scope() {
        assert!(!client_spans_enabled());
        assert!(current_client_span_context().is_none());
        assert!(start_bo_client_span("unused").is_none());
        assert!(!BoSpanSlot::from_current().is_traced());
        client_span_named(
            || -> Cow<'static, str> { panic!("a span name was built without a scope") },
            async {},
        )
        .await;
        client_span_tag("unused", || panic!("a tag was formatted without a scope"));
        client_span_event(|| panic!("an event was formatted without a scope"));
        assert_eq!(client_span("unused", async { 7 }).await, 7);

        // A scope in one task does not reach another task.
        let (handler, recorded) = recorder();
        with_client_spans(handler, async {
            tokio::spawn(client_span("detached task", async {}))
                .await
                .unwrap();
        })
        .await;
        assert!(recorded.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn spans_nest_like_go_ctx_spans_and_follow_inherited_spawns() {
        let (handler, recorded) = recorder();
        with_client_spans(handler, async {
            client_span("outer", async {
                detached_client_span("leaf", async {
                    client_span_event(|| "inside leaf".to_owned());
                })
                .await;
                tokio::spawn(inherit_client_spans(client_span("spawned", async {
                    client_span_event(|| "inside spawned".to_owned());
                })))
                .await
                .unwrap();
            })
            .await;
            client_span_event(|| "at root".to_owned());
        })
        .await;
        assert_eq!(
            render(&recorded),
            vec![
                "outer",
                "  leaf",
                "  - inside leaf",
                "  spawned",
                "    - inside spawned",
                "- at root",
            ]
        );
    }

    fn mock_transaction(
        rpc: Arc<crate::mock::MockPdClient>,
    ) -> crate::Transaction<crate::mock::MockPdClient> {
        crate::Transaction::new(
            crate::Timestamp::from_version(1),
            rpc,
            crate::TransactionOptions::new_optimistic()
                .heartbeat_option(crate::transaction::HeartbeatOption::NoHeartbeat)
                .drop_check(crate::CheckLevel::None),
            crate::request::Keyspace::Disable,
        )
    }

    fn mock_pd(
        answer: impl Fn(&dyn Any) -> Box<dyn Any> + Send + Sync + 'static,
    ) -> Arc<crate::mock::MockPdClient> {
        let rpc = Arc::new(crate::mock::MockPdClient::new(
            crate::mock::MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
                Ok(answer(request))
            }),
        ));
        rpc.set_timestamp(crate::Timestamp::from_version(10));
        rpc
    }

    fn default_response(request: &dyn Any) -> Box<dyn Any> {
        if request.downcast_ref::<kvrpcpb::GetRequest>().is_some() {
            return Box::new(kvrpcpb::GetResponse {
                value: b"v".to_vec(),
                ..Default::default()
            });
        }
        if request.downcast_ref::<kvrpcpb::BatchGetRequest>().is_some() {
            return Box::<kvrpcpb::BatchGetResponse>::default();
        }
        if request.downcast_ref::<kvrpcpb::PrewriteRequest>().is_some() {
            return Box::<kvrpcpb::PrewriteResponse>::default();
        }
        if request.downcast_ref::<kvrpcpb::CommitRequest>().is_some() {
            return Box::<kvrpcpb::CommitResponse>::default();
        }
        panic!("unexpected request");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn point_get_reports_a_snapshot_get_beside_its_region_request() {
        let transaction = mock_transaction(mock_pd(default_response));
        let (handler, recorded) = recorder();
        let value = with_client_spans(handler, transaction.get(vec![5_u8])).await;
        assert_eq!(value.unwrap(), Some(b"v".to_vec()));
        // client-go `KVSnapshot.get` discards the ctx carrying its span, so
        // the region request is its sibling.
        let lines = render(&recorded);
        assert_eq!(lines[..2], ["tikvSnapshot.get", "regionRequest.SendReqCtx"]);
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert!(
            lines[2].starts_with("  - send Get request to region 1 at "),
            "{lines:?}"
        );

        // A cached read opens no span.
        let (handler, recorded) = recorder();
        with_client_spans(handler, transaction.get(vec![5_u8]))
            .await
            .unwrap();
        assert!(recorded.lock().unwrap().is_empty());

        // Without a scope nothing reaches a handler.
        let (_handler, recorded) = recorder();
        transaction.get(vec![6_u8]).await.unwrap();
        assert!(recorded.lock().unwrap().is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn batch_get_reports_one_region_request_per_region_task() {
        let transaction = mock_transaction(mock_pd(default_response));
        let (handler, recorded) = recorder();
        let pairs = with_client_spans(handler, transaction.batch_get(vec![vec![5_u8], vec![11]]))
            .await
            .unwrap();
        assert_eq!(pairs.count(), 0);
        let mut lines = render(&recorded);
        lines.sort();
        assert_eq!(lines.len(), 4, "{lines:?}");
        assert!(lines[0].starts_with("  - send BatchGet request to region 1 at "));
        assert!(lines[1].starts_with("  - send BatchGet request to region 2 at "));
        assert_eq!(
            lines[2..],
            ["regionRequest.SendReqCtx", "regionRequest.SendReqCtx"]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn two_phase_commit_reports_client_go_committer_spans() {
        let mut transaction = mock_transaction(mock_pd(default_response));
        transaction.put(vec![5_u8], b"a".to_vec()).await.unwrap();
        transaction.put(vec![11_u8], b"b".to_vec()).await.unwrap();
        let (handler, recorded) = recorder();
        let commit_ts = with_client_spans(handler, transaction.commit())
            .await
            .unwrap();
        assert_eq!(commit_ts.unwrap().version(), 10);
        let lines = render(&recorded)
            .into_iter()
            .map(|line| match line.find(" request to region ") {
                Some(at) => line[..at + " request to region N".len()].to_owned(),
                None => line,
            })
            .collect::<Vec<_>>();
        assert_eq!(lines.len(), 13, "{lines:#?}");
        assert_eq!(
            lines[..2],
            ["tikvTxn.Commit", "  twoPhaseCommitter.prewriteMutations"]
        );
        // The two prewrite batches run concurrently.
        let mut batches = lines[2..6].to_vec();
        batches.sort();
        assert_eq!(
            batches,
            [
                "      - send Prewrite request to region 1",
                "      - send Prewrite request to region 2",
                "    regionRequest.SendReqCtx",
                "    regionRequest.SendReqCtx",
            ]
        );
        // Secondaries commit in the background on the store's context, outside
        // the caller's trace, as in client-go.
        assert_eq!(
            lines[6..],
            [
                "  - start get commit ts",
                "  TiKVStore.getTimestampWithRetry",
                "  - finish get commit ts",
                "  - tag commitTs=10",
                "  twoPhaseCommitter.commitMutations",
                "    regionRequest.SendReqCtx",
                "      - send Commit request to region 1",
            ]
        );
    }

    #[tokio::test]
    async fn a_backoffer_ctx_keeps_the_last_span_set_on_it() {
        let (handler, recorded) = recorder();
        with_client_spans(handler, async {
            let bo = BoSpanSlot::from_current();
            let first = bo.start_span("first");
            drop(first);
            // client-go never restores `bo.ctx`: the next span nests under
            // the finished one, and a Clone/Fork copies the ctx it has now.
            let forked = bo.copied();
            let second = bo.start_span("second");
            drop(second);
            drop(forked.start_span("forked"));
            with_bo_span_slot(bo, async {
                client_span_event(|| "after".to_owned());
            })
            .await;
        })
        .await;
        assert_eq!(
            render(&recorded),
            ["first", "  second", "  forked", "    - after"]
        );
    }

    async fn get_lines(rpc: Arc<crate::mock::MockPdClient>, key: u8) -> Vec<String> {
        let (handler, recorded) = recorder();
        let transaction = mock_transaction(rpc);
        with_client_spans(handler, transaction.get(vec![key]))
            .await
            .unwrap();
        client_span_testing::render_without_addresses(&recorded)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_region_error_retry_reports_under_the_finished_on_region_error_span() {
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = attempts.clone();
        let rpc = mock_pd(move |request| {
            if request.downcast_ref::<kvrpcpb::GetRequest>().is_some()
                && counter.fetch_add(1, AtomicOrdering::SeqCst) == 0
            {
                return Box::new(kvrpcpb::GetResponse {
                    region_error: Some(Box::new(crate::proto::errorpb::Error {
                        not_leader: Some(crate::proto::errorpb::NotLeader {
                            region_id: 1,
                            leader: None,
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                });
            }
            default_response(request)
        });
        // client-go's `onRegionError` sets the Backoffer's ctx and never
        // restores it, so its backoff and the retry's send report under it.
        assert_eq!(
            get_lines(rpc, 5).await,
            [
                "tikvSnapshot.get",
                "regionRequest.SendReqCtx",
                "  - send Get request to region 1",
                "  tikv.onRegionError",
                "    tikv.backoff.regionScheduling",
                "    - send Get request to region 1",
            ]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn lock_resolution_runs_after_send_req_ctx_on_its_backoffer() {
        let gets = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = gets.clone();
        let rpc = mock_pd(move |request| {
            if request.downcast_ref::<kvrpcpb::GetRequest>().is_some()
                && counter.fetch_add(1, AtomicOrdering::SeqCst) == 0
            {
                return Box::new(kvrpcpb::GetResponse {
                    error: Some(Box::new(kvrpcpb::KeyError {
                        locked: Some(kvrpcpb::LockInfo {
                            primary_lock: vec![5],
                            lock_version: 2,
                            key: vec![5],
                            lock_ttl: 3000,
                            txn_size: 1,
                            lock_type: kvrpcpb::Op::Put as i32,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                });
            }
            if request
                .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
                .is_some()
            {
                return Box::new(kvrpcpb::CheckTxnStatusResponse {
                    commit_version: 8,
                    action: kvrpcpb::Action::NoAction as i32,
                    ..Default::default()
                });
            }
            if request
                .downcast_ref::<kvrpcpb::ResolveLockRequest>()
                .is_some()
            {
                return Box::<kvrpcpb::ResolveLockResponse>::default();
            }
            default_response(request)
        });
        // client-go's caller loop resolves the lock and sends again after
        // `SendReqCtx` returned, on the same Backoffer: each later
        // `SendReqCtx` nests under the previous one.
        assert_eq!(
            get_lines(rpc, 5).await,
            [
                "tikvSnapshot.get",
                "regionRequest.SendReqCtx",
                "  - send Get request to region 1",
                "  regionRequest.SendReqCtx",
                "    - send CheckTxnStatus request to region 1",
                "    regionRequest.SendReqCtx",
                "      - send Get request to region 1",
            ]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn callback_batch_get_first_attempts_open_no_sender_span() {
        let mut transaction = mock_transaction(mock_pd(default_response));
        transaction.set_enable_async_batch_get(true);
        let (handler, recorded) = recorder();
        with_client_spans(handler, transaction.batch_get(vec![vec![5_u8], vec![11]]))
            .await
            .unwrap()
            .for_each(drop);
        // `SendReqAsync` opens no span and logs no send event; the RPC span
        // is `rpcClient.SendRequestAsync`, which the mock transport skips.
        assert!(render(&recorded).is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn one_pc_prewrite_reports_under_the_linearizability_timestamp_fetch() {
        let rpc = mock_pd(|request| {
            if request.downcast_ref::<kvrpcpb::PrewriteRequest>().is_some() {
                return Box::new(kvrpcpb::PrewriteResponse {
                    one_pc_commit_ts: 11,
                    ..Default::default()
                });
            }
            default_response(request)
        });
        let mut transaction = crate::Transaction::new(
            crate::Timestamp::from_version(1),
            rpc,
            crate::TransactionOptions::new_optimistic()
                .try_one_pc()
                .heartbeat_option(crate::transaction::HeartbeatOption::NoHeartbeat)
                .drop_check(crate::CheckLevel::None),
            crate::request::Keyspace::Disable,
        );
        transaction.put(vec![5_u8], b"a".to_vec()).await.unwrap();
        let (handler, recorded) = recorder();
        with_client_spans(handler, transaction.commit())
            .await
            .unwrap();
        // client-go fetches the linearizability timestamp with the prewrite
        // Backoffer, whose ctx `getTimestampWithRetry` sets: the prewrite
        // reports under that finished span.
        assert_eq!(
            client_span_testing::render_without_addresses(&recorded),
            [
                "tikvTxn.Commit",
                "  TiKVStore.getTimestampWithRetry",
                "    twoPhaseCommitter.prewriteMutations",
                "      regionRequest.SendReqCtx",
                "        - send Prewrite request to region 1",
            ]
        );
    }

    #[test]
    fn asynchronous_execution_detail_spans_carry_go_s_async_tag() {
        let span = build_execution_detail_span(&kvrpcpb::ExecDetailsV2 {
            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                total_rpc_wall_time_ns: 1_000,
                ..Default::default()
            }),
            write_detail: Some(kvrpcpb::WriteDetail {
                persist_log_nanos: 10,
                commit_log_nanos: 20,
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap();
        let (handler, recorded) = recorder();
        let mut normalized = span;
        normalized.calculate_timeline_durations();
        normalized.add_client_spans(
            &ClientSpanContext {
                handler,
                parent: None,
            },
            Instant::now(),
        );
        assert_eq!(
            render(&recorded),
            [
                "tikv.RPC",
                "  tikv.AsyncWrite",
                "    tikv.PersistLog",
                "      - tag async=true",
                "    tikv.CommitLog",
            ]
        );
    }

    #[tokio::test]
    async fn a_cancelled_span_still_finishes() {
        let (handler, recorded) = recorder();
        with_client_spans(handler, async {
            let pending = client_span("cancelled", std::future::pending::<()>());
            tokio::select! {
                biased;
                _ = pending => unreachable!(),
                _ = async {} => {}
            }
        })
        .await;
        assert_eq!(render(&recorded), vec!["cancelled"]);
    }
}
