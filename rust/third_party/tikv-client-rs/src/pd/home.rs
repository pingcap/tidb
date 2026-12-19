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

thread_local! {
    /// The home of the PD goroutines this thread starts instead of [`HOME`]
    /// ([`with_local_home`]).
    static LOCAL_HOME: std::cell::RefCell<Option<tokio::runtime::Handle>> = const { std::cell::RefCell::new(None) };
}

/// Runs `f` with the PD client goroutines it starts (a per-thread TSO
/// stream's receive loop and connection) homed on `handle`, the thread's
/// own runtime, instead of the shared home.
pub(crate) fn with_local_home<R>(handle: &tokio::runtime::Handle, f: impl FnOnce() -> R) -> R {
    struct Restore(Option<tokio::runtime::Handle>);
    impl Drop for Restore {
        fn drop(&mut self) {
            let previous = self.0.take();
            LOCAL_HOME.with(|local| *local.borrow_mut() = previous);
        }
    }
    let _restore = Restore(LOCAL_HOME.with(|local| local.borrow_mut().replace(handle.clone())));
    f()
}

fn local_home() -> Option<tokio::runtime::Handle> {
    LOCAL_HOME.with(|local| local.borrow().clone())
}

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
    match (local_home(), HOME.get()) {
        (Some(local), _) => spawn_local_home(&local, Box::pin(job)),
        (None, Some(home)) => home(Box::pin(job)),
        (None, None) => drop(tokio::spawn(job)),
    }
    Task(task)
}

/// The executor of the PD client's gRPC channels: their connection tasks
/// are PD client goroutines too.
/// A channel made under [`with_local_home`] keeps that home.
#[derive(Clone, Debug)]
pub(crate) struct Executor(Option<tokio::runtime::Handle>);

impl Executor {
    /// The executor for a channel made now on this thread.
    pub(crate) fn current() -> Self {
        Self(local_home())
    }
}

impl hyper::rt::Executor<Pin<Box<dyn Future<Output = ()> + Send>>> for Executor {
    fn execute(&self, future: Pin<Box<dyn Future<Output = ()> + Send>>) {
        match (&self.0, HOME.get()) {
            (Some(local), _) => spawn_local_home(local, future),
            (None, Some(home)) => home(future),
            (None, None) => drop(tokio::spawn(future)),
        }
    }
}

/// A PD goroutine homed on this thread ([`with_local_home`]; its spawns
/// happen on the home thread): a goroutine of the embedder there
/// ([`crate::go::go_local`]), so the timestamp it answers readies the
/// waiting caller on the same thread, as Go's dispatcher readies it on its P.
/// A tokio task waking a goroutine waits until the thread has run its other
/// tasks and turned its I/O driver. Without the embedder's goroutines, a
/// task on the home runtime.
fn spawn_local_home(local: &tokio::runtime::Handle, job: Job) {
    if let Err(job) = crate::go::go_local(job) {
        drop(local.spawn(job));
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    static LOCAL_SPAWNS: AtomicUsize = AtomicUsize::new(0);

    /// On the embedder's goroutines, a PD goroutine homed on this thread (a
    /// per-thread TSO stream's receive loop or connection) starts as a
    /// goroutine there, so the timestamp it answers readies its caller on
    /// the same thread. (Installs the process-wide spawner: nextest runs it
    /// alone.)
    #[tokio::test]
    async fn a_locally_homed_pd_goroutine_is_a_local_goroutine() {
        crate::go::set_spawner(crate::go::Spawner {
            applies: || true,
            spawn: |job| drop(tokio::spawn(job)),
            spawn_local: |job| {
                LOCAL_SPAWNS.fetch_add(1, Ordering::SeqCst);
                drop(tokio::spawn(job));
            },
            gosched: || {},
            sleep: |wait| Box::pin(crate::go::transport::sleep(wait)),
            set_priority: |_| {},
        });
        let handle = tokio::runtime::Handle::current();
        let before = LOCAL_SPAWNS.load(Ordering::SeqCst);
        let task = with_local_home(&handle, || spawn(async { 7 }));
        assert_eq!(task.await.unwrap(), 7);
        assert_eq!(LOCAL_SPAWNS.load(Ordering::SeqCst) - before, 1);
    }
}
