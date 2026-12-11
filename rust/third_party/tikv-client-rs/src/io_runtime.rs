// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The I/O runtime the clients of a process run their network work on.
//!
//! Go has one scheduler, and client-go, PD's client and etcd's client start
//! goroutines on it. Here a runtime is threads, so every client is given the
//! same [`IoRuntime`] when it is built and starts its tasks on it: the batch
//! send and receive loops of each store connection, PD and timestamp
//! streams, and the calls of synchronous callers. Its threads move bytes
//! only; work that grows with a query runs elsewhere.
//!
//! [`IoRuntime::block_on`] is the one way a synchronous caller waits: it
//! parks, and the reply wakes it (client-go's `sendBatchRequest` waits on its
//! entry's channel the same way).

use std::future::Future;
use std::sync::Arc;

use tokio::runtime::{Handle, Runtime, RuntimeFlavor};

/// A handle on one I/O runtime, shared by every client of the process.
///
/// A client's background work stops with the client (its tasks hold it
/// weakly or watch its close), not with the runtime.
#[derive(Clone)]
pub struct IoRuntime {
    runtime: Arc<Runtime>,
}

impl std::fmt::Debug for IoRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IoRuntime")
            .field("workers", &self.runtime.metrics().num_workers())
            .finish()
    }
}

impl PartialEq for IoRuntime {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.runtime, &other.runtime)
    }
}

impl Eq for IoRuntime {}

impl IoRuntime {
    /// Builds a multi-thread runtime of `workers` threads named
    /// `thread_name`, with I/O and time drivers.
    pub fn new(workers: usize, thread_name: &str) -> std::io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers.max(1))
            .thread_name(thread_name)
            .enable_all()
            .build()?;
        Ok(Self::from_runtime(Arc::new(runtime)))
    }

    /// Wraps a runtime its owner built: a multi-thread runtime with I/O and
    /// time drivers. The owner keeps a reference for as long as any client
    /// uses it, so the last one is never dropped on one of its own threads
    /// (the process keeps its runtime in a static).
    pub fn from_runtime(runtime: Arc<Runtime>) -> Self {
        Self { runtime }
    }

    /// The runtime's handle, to spawn tasks on.
    pub fn handle(&self) -> &Handle {
        self.runtime.handle()
    }

    /// The runtime itself, for APIs that take one.
    pub fn runtime(&self) -> &Arc<Runtime> {
        &self.runtime
    }

    /// Runs `future` to completion from synchronous code: the caller polls it
    /// with the runtime entered, parks while it waits, and is woken by the
    /// task that completes it (a reply on the I/O runtime). A caller that is
    /// itself a worker of a multi-thread runtime hands its worker back while
    /// it waits; one on a current-thread runtime waits on a scoped thread.
    pub fn block_on<F>(&self, future: F) -> F::Output
    where
        F: Future + Send,
        F::Output: Send,
    {
        match Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(|| self.runtime.block_on(future))
            }
            Ok(_) => std::thread::scope(|scope| {
                scope
                    .spawn(|| self.runtime.block_on(future))
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            }),
            Err(_) => self.runtime.block_on(future),
        }
    }
}
