//! Where the PD client's own goroutines run.
//!
//! pd-client starts goroutines for its TSO dispatcher, its TSO streams'
//! receive loops and its gRPC connections, and Go's scheduler runs a woken
//! goroutine on the waker's P. A tokio task stays on the runtime it was
//! spawned on instead, so each hand-off between those tasks (a request to the
//! dispatcher, a batch to the connection, a response to the receive loop)
//! may park and unpark another thread of that runtime. The embedder can give
//! the PD client a home, an executor that runs them all on one thread with a
//! tokio runtime context: the client's goroutines then hand off within that
//! thread. Without a home they run on the caller's runtime.

use std::future::Future;
use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll};

use tokio::sync::oneshot;

/// A future the home runs to completion.
pub type Job = Pin<Box<dyn Future<Output = ()> + Send>>;

static HOME: OnceLock<fn(Job)> = OnceLock::new();

/// Installs the executor that runs the PD client's goroutines; the first
/// installation wins. Install it before connecting to PD.
pub fn set_home(spawn: fn(Job)) {
    let _ = HOME.set(spawn);
}

/// A goroutine [`spawn`] started; awaiting it waits for its end, and it
/// runs on when dropped.
pub(crate) struct Task<T>(oneshot::Receiver<T>);

/// The goroutine ended without a value: it panicked or its executor shut
/// down.
#[derive(Debug)]
pub(crate) struct Abandoned;

impl<T> Future for Task<T> {
    type Output = Result<T, Abandoned>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx).map_err(|_| Abandoned)
    }
}

/// Go `go f()` for the PD client: on the home when there is one, else on
/// the current runtime.
pub(crate) fn spawn<F>(future: F) -> Task<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (done, task) = oneshot::channel();
    let job = async move {
        let _ = done.send(future.await);
    };
    match HOME.get() {
        Some(home) => home(Box::pin(job)),
        None => drop(tokio::spawn(job)),
    }
    Task(task)
}

/// The executor of the PD client's gRPC channels: their connection tasks
/// are PD client goroutines too.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Executor;

impl hyper::rt::Executor<Pin<Box<dyn Future<Output = ()> + Send>>> for Executor {
    fn execute(&self, future: Pin<Box<dyn Future<Output = ()> + Send>>) {
        match HOME.get() {
            Some(home) => home(future),
            None => drop(tokio::spawn(future)),
        }
    }
}
