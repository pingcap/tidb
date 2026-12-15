// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Request scopes for an executor that can switch stacks inside a future's poll.
//! A Tokio task local alone is still installed when a synchronous wait parks
//! the stack. A sibling on that thread must start with its own slots instead.

use super::{ClientSpanScope, ExecutionDetailsTraceHandler, SendReqSpan, TraceContext};
use crate::async_util::Cancellation;
use crate::traffic::NetworkTrafficDetails;
use crate::util::ExecDetails;
use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};

type Visit = fn(&mut dyn FnMut(&RequestScopes));
static VISIT: OnceLock<Visit> = OnceLock::new();

/// Install the executor's accessor before starting client work. For a
/// stackful task, invoke the visitor once with that task's stable storage.
/// A visitor can suspend in the middle of a poll. Resolve each call from
/// the scheduler's current task and keep no thread-local owner across the
/// callback. Another task can enter and leave its scope out of order.
/// Outside such a task, skip the visitor to use the normal poll-local slots.
/// Repeated installation leaves the original accessor in place.
pub fn set_provider(visit: fn(&mut dyn FnMut(&RequestScopes))) {
    let _ = VISIT.set(visit);
}

// All client scopes use the same owner. Keep a distinct borrow per slot:
// a reader of one slot can enter another scope while it is running.
macro_rules! slots {
    ($($vis:vis $key:ident: $ty:ty),+ $(,)?) => {
        /// Private values owned by one stack. Start empty, including for
        /// child tasks. Shards inherit only explicitly propagated values.
        #[derive(Default)]
        #[allow(non_snake_case)]
        pub struct RequestScopes {
            $($key: RefCell<Option<$ty>>,)+
        }
        $($vis static $key: Key<$ty> = Key(|slots| &slots.$key);)+
    };
}

slots! {
    pub(super) ACTIVE_TRACE_CONTEXT: TraceContext,
    pub(super) EXECUTION_DETAILS_TRACE_HANDLER: ExecutionDetailsTraceHandler,
    pub(super) CLIENT_SPAN_SCOPE: ClientSpanScope,
    pub(super) SEND_REQ_SPAN: SendReqSpan,
    pub(super) ASYNC_FIRST_SEND: Arc<AtomicBool>,
    pub(super) RPC_SEND_ASYNC: bool,
    pub(super) GRPC_OPEN_TRACING_ENABLED: bool,
    pub(crate) CURRENT_EXEC_DETAILS: Arc<ExecDetails>,
    pub(crate) NETWORK_TRAFFIC_DETAILS: Arc<NetworkTrafficDetails>,
    pub(crate) RPC_CANCELLATION: Cancellation,
    pub(crate) BACKGROUND_RPC_CANCELLATION: Cancellation,
}

thread_local! {
    static FALLBACK: RequestScopes = RequestScopes::default();
}

fn with_slots<R>(f: impl FnOnce(&RequestScopes) -> R) -> Option<R> {
    let mut f = Some(f);
    let mut result = None;
    if let Some(visit) = VISIT.get() {
        visit(&mut |slots| {
            result = Some(f.take().expect("one owner per client scope")(slots));
        });
    }
    match f {
        Some(run) => FALLBACK.try_with(run).ok(),
        None => result,
    }
}

pub(crate) struct Key<T: 'static>(fn(&RequestScopes) -> &RefCell<Option<T>>);

struct Restore<'a, T> {
    cell: &'a RefCell<Option<T>>,
    value: &'a mut Option<T>,
}

impl<T> Drop for Restore<'_, T> {
    fn drop(&mut self) {
        std::mem::swap(&mut *self.cell.borrow_mut(), self.value);
    }
}

impl<T> Key<T> {
    pub(crate) fn try_with<R>(&self, f: impl FnOnce(&T) -> R) -> Result<R, ()> {
        with_slots(|slots| (self.0)(slots).borrow().as_ref().map(f))
            .flatten()
            .ok_or(())
    }

    fn enter<R>(&self, value: &mut Option<T>, run: impl FnOnce() -> R) -> Option<R> {
        with_slots(|slots| {
            let cell = (self.0)(slots);
            std::mem::swap(&mut *cell.try_borrow_mut().ok()?, value);
            // No borrow spans user code. Restore this exact owner's slot
            // after a stack switch, including when the inner future unwinds.
            let _restore = Restore { cell, value };
            Some(run())
        })
        .flatten()
    }

    pub(crate) fn sync_scope<R>(&self, value: T, run: impl FnOnce() -> R) -> R {
        self.enter(&mut Some(value), run)
            .expect("client scope unavailable")
    }

    pub(crate) fn scope<F: Future>(&'static self, value: T, future: F) -> Scoped<T, F> {
        Scoped {
            key: self,
            value: Some(value),
            future: Some(future),
        }
    }
}

#[pin_project::pin_project(PinnedDrop, !Unpin)]
pub(crate) struct Scoped<T: 'static, F> {
    key: &'static Key<T>,
    value: Option<T>,
    #[pin]
    future: Option<F>,
}

impl<T, F: Future> Future for Scoped<T, F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = self.project();
        this.key
            .enter(this.value, || super::poll_until_dropped(this.future, cx))
            .expect("client scope unavailable")
    }
}

#[pin_project::pinned_drop]
impl<T, F> PinnedDrop for Scoped<T, F> {
    fn drop(self: Pin<&mut Self>) {
        let mut this = self.project();
        // Match TaskLocalFuture on cancellation. If a reader holds this
        // slot or thread locals are destroyed, normal field drop takes over.
        if std::mem::needs_drop::<F>() && this.future.is_some() {
            let _ = this.key.enter(this.value, || this.future.set(None));
        }
    }
}

#[cfg(test)]
mod tests;
