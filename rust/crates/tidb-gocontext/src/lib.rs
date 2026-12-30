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

//! Go's `context` package on goroutines: the context itself is client-go's
//! too ([`gostd::context`]); here are its parts that need TiDB's channels and
//! goroutines.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::time::Duration;

pub use gostd::context::*;
use tidb_goruntime::chan::{Receiver, RecvTimeoutError, Sender};
use tidb_goruntime::sync::Mutex;

struct DoneChannel {
    open: Mutex<Option<Sender<()>>>,
    receiver: Receiver<()>,
}

/// What Go's `context` does with channels and goroutines.
pub trait GoContext {
    /// Go `ctx.Done()`: a channel that disconnects once the context ends.
    /// `context.Background()`'s never does.
    fn done(&self) -> Receiver<()>;

    /// Go's `select { case <-ctx.Done(): ... case <-time.After(d): }`:
    /// whether the context ended before `d` elapsed.
    fn sleep(&self, d: Duration) -> bool;

    /// Go `context.AfterFunc(ctx, f)`: calls `f` on its own goroutine once the
    /// context is done.
    fn after_func(&self, f: impl FnOnce() + Send + 'static) -> AfterFunc;
}

impl GoContext for Context {
    fn done(&self) -> Receiver<()> {
        let make = || {
            let (sender, receiver) = tidb_goruntime::chan::bounded(0);
            DoneChannel { open: Mutex::new(Some(sender)), receiver }
        };
        let close = |done: &DoneChannel| drop(done.open.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take());
        self.done_channel(make, close).map_or_else(tidb_goruntime::chan::never, |done| done.receiver.clone())
    }

    fn sleep(&self, d: Duration) -> bool {
        matches!(self.done().recv_timeout(d), Err(RecvTimeoutError::Disconnected))
    }

    fn after_func(&self, f: impl FnOnce() + Send + 'static) -> AfterFunc {
        self.on_done(move || drop(tidb_goruntime::goroutine::spawn(f)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `context.AfterFunc`: the end of the parent calls the function once;
    /// `stop` before that prevents the call and answers true, after it false.
    #[test]
    fn after_func_runs_once_the_parent_is_done() {
        let watched = |parent: &Context| {
            let (called, calls) = tidb_goruntime::chan::unbounded::<()>();
            (parent.after_func(move || called.send(()).expect("the test listens")), calls)
        };
        let soon = Duration::from_secs(30);

        let (parent, cancel) = Context::with_cancel(&Context::background());
        let (after, calls) = watched(&parent);
        assert!(calls.try_recv().is_err());
        cancel.cancel();
        calls.recv_timeout(soon).expect("the cancelled parent calls it");
        assert!(!after.stop());
        assert!(calls.try_recv().is_err());

        let (parent, cancel) = Context::with_cancel(&Context::background());
        let (after, calls) = watched(&parent);
        assert!(after.stop());
        cancel.cancel();
        // The closure is dropped uncalled, so the channel is closed.
        assert!(calls.recv_timeout(soon).is_err());

        // A parent that is done already.
        let (after, calls) = watched(&parent);
        calls.recv_timeout(soon).expect("a done parent calls it at once");
        assert!(!after.stop());

        let (parent, _cancel) = Context::with_timeout(&Context::background(), Duration::from_millis(5));
        let (_after, calls) = watched(&parent);
        calls.recv_timeout(soon).expect("the deadline of the parent calls it");
    }

    #[test]
    fn timeout_ends_with_deadline_exceeded() {
        let (ctx, _cancel) = Context::with_timeout(&Context::background(), Duration::from_millis(20));
        assert!(ctx.sleep(Duration::from_secs(5)));
        assert_eq!(ctx.err(), Some(CtxError::DeadlineExceeded));

        let (ctx, cancel) = Context::with_timeout(&Context::background(), Duration::from_secs(60));
        cancel.cancel();
        assert_eq!(ctx.err(), Some(CtxError::Canceled));
        assert!(!Context::background().sleep(Duration::from_millis(1)));
    }

    /// `Done()` is one channel, closed for good at the deadline of an ancestor
    /// that is gone, or by a cancel before the first call.
    #[test]
    fn done_is_one_channel_closed_once_the_context_ends() {
        let background = Context::background();
        let (later, cancel_later) = Context::with_timeout(&background, Duration::from_secs(60));
        let (parent, cancel_parent) = Context::with_timeout(&background, Duration::from_millis(5));
        let (child, _) = Context::with_timeout(&parent, Duration::from_secs(60));
        assert_eq!(child.deadline(), parent.deadline());
        drop((parent, cancel_parent));
        let done = child.done();
        assert_eq!(done.recv_timeout(Duration::from_secs(2)), Err(RecvTimeoutError::Disconnected));
        assert!(done.same_channel(&child.done()));
        assert_eq!(child.err(), Some(CtxError::DeadlineExceeded));
        assert_eq!(later.err(), None);
        cancel_later.cancel();
        assert!(later.done().recv().is_err());
        assert!(later.done().same_channel(&later.done()));
    }
}
