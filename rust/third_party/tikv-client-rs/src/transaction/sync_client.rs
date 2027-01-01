use crate::{
    transaction::gc::CleanupLocksResult,
    transaction::{
        client::Client, sync_snapshot::SyncSnapshot, sync_transaction::SyncTransaction,
        ResolveLocksOptions,
    },
    BoundRange, Config, Error, Result, Timestamp, TransactionOptions,
};
use std::sync::Arc;

/// Detects whether a Tokio async runtime is already running on the current thread.
///
/// When the synchronous transaction client is used from within an existing async
/// runtime, blocking operations (such as `block_on`) can cause deadlocks or other
/// unexpected blocking behavior. This helper checks for a currently active Tokio
/// runtime and returns `Error::NestedRuntimeError` if one is found, allowing callers
/// to detect and handle incorrect use of the synchronous client from within an
/// existing async runtime instead of risking deadlocks or unexpected blocking.
///
/// Note: checks only for Tokio runtimes, not other async runtimes.
///
/// # Error Handling
///
/// If this function returns `Error::NestedRuntimeError`, callers should:
/// - Use the async [`TransactionClient`](crate::TransactionClient) instead of `SyncTransactionClient`
/// - Move the `SyncTransactionClient` creation and usage outside of the async context
/// - Consider restructuring the code to avoid mixing sync and async execution contexts
pub(crate) fn check_nested_runtime() -> Result<()> {
    if tokio::runtime::Handle::try_current().is_ok() {
        return Err(Error::NestedRuntimeError(String::new()));
    }
    Ok(())
}

/// A caller-side blocking bridge for the synchronous clients. When `applies`
/// says so for the calling context, `run` drives the future to completion
/// there (given the client's runtime) instead of `Runtime::block_on`: an
/// embedder whose synchronous code runs on user-space threads (stackful
/// coroutines) waits without blocking the OS thread.
#[derive(Clone, Copy)]
pub struct BlockingBridge {
    /// Whether the calling context waits through `run`.
    pub applies: fn() -> bool,
    /// Drives the future to completion.
    pub run_in: fn(&tokio::runtime::Handle, std::pin::Pin<&mut dyn std::future::Future<Output = ()>>),
    /// Drives a client call that does not need a Tokio context.
    pub run: fn(std::pin::Pin<&mut dyn std::future::Future<Output = ()>>),
}

static BLOCKING_BRIDGE: std::sync::OnceLock<BlockingBridge> = std::sync::OnceLock::new();

/// Installs the process's [`BlockingBridge`]; the first installation wins.
pub fn set_blocking_bridge(bridge: BlockingBridge) {
    let _ = BLOCKING_BRIDGE.set(bridge);
}

/// Drives `future` through the installed [`BlockingBridge`] where it applies
/// to the calling context; gives the future back where it does not.
pub(crate) fn block_on_bridge<F: std::future::Future>(
    handle: &tokio::runtime::Handle,
    future: F,
) -> std::result::Result<F::Output, F> {
    let Some(bridge) = BLOCKING_BRIDGE.get().filter(|bridge| (bridge.applies)()) else {
        return Err(future);
    };
    let output = std::cell::Cell::new(None);
    {
        let mut future = std::pin::pin!(async { output.set(Some(future.await)) });
        (bridge.run_in)(handle, future.as_mut());
    }
    Ok(output.into_inner().expect("blocking bridge completed the future"))
}

/// Whether the caller is an embedder's goroutine, whose waits go through the
/// [`BlockingBridge`] (and which may park, so it holds no thread-local
/// runtime guard across a call).
pub(crate) fn on_bridged_goroutine() -> bool {
    BLOCKING_BRIDGE.get().is_some_and(|bridge| (bridge.applies)())
}

/// Runs `run` inside `runtime`'s context unless the caller is a goroutine:
/// its waits park through the bridge and need no tokio context, and a
/// runtime guard held across a park would be dropped out of order once
/// another goroutine on the same thread entered its own.
pub fn in_runtime_unless_goroutine<R>(runtime: &tokio::runtime::Runtime, run: impl FnOnce() -> R) -> R {
    if on_bridged_goroutine() {
        return run();
    }
    let _runtime = runtime.enter();
    run()
}

/// The client's async transaction API over the synchronous client-go stack
/// (Go has only the synchronous one): on an embedder's goroutine `run` is
/// the call itself, whose waits park the goroutine; elsewhere it runs in
/// place on a multi-threaded tokio runtime, the worker handing its other
/// tasks off while it blocks.
///
/// On a current-thread tokio runtime, which cannot block in place, `run`
/// runs as is: a call that never waits completes, and one that waits fails
/// at its wait.
pub(crate) fn run_sync<R>(run: impl FnOnce() -> R) -> R {
    let mut run = Some(run);
    let mut output = None;
    call_in_place(&mut || output = run.take().map(|run| run()));
    output.expect("the synchronous call ran")
}

/// [`run_sync`] for every closure type: the choice of context is compiled
/// once, and each closure's body once instead of once per context.
#[inline(never)]
fn call_in_place(run: &mut dyn FnMut()) {
    if on_bridged_goroutine() {
        return run();
    }
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(run)
        }
        _ => run(),
    }
}

/// Go's blocking wait, for the synchronous client-go stack (Part F of the
/// go-shaped hot path plan): parks the calling goroutine until `future`
/// completes, through the embedder's [`BlockingBridge`]. Outside a goroutine
/// (the client's own tests) it blocks the thread: in place on a
/// multi-threaded tokio runtime, else on a local executor.
pub(crate) fn block_on_bridged<F: std::future::Future>(future: F) -> F::Output {
    let output = std::cell::Cell::new(None);
    {
        // Polled where it was pinned: an async block awaiting it would move
        // the whole future (a request plan's, kilobytes) into its own state.
        let future = std::pin::pin!(future);
        drive(std::pin::pin!(Capture { future, output: &output }));
    }
    output.into_inner().expect("the blocking wait completed its future")
}

/// Drives `future` to completion on the calling goroutine, or thread. One
/// function for every future type: tokio's and the local executor's loops
/// are compiled once, not into each caller that waits.
#[inline(never)]
fn drive(future: std::pin::Pin<&mut dyn std::future::Future<Output = ()>>) {
    match BLOCKING_BRIDGE.get().filter(|bridge| (bridge.applies)()) {
        Some(bridge) => (bridge.run)(future),
        None => drive_on_thread(future),
    }
}

#[cold]
#[inline(never)]
fn drive_on_thread(future: std::pin::Pin<&mut dyn std::future::Future<Output = ()>>) {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => tokio::task::block_in_place(|| handle.block_on(future)),
        Err(_) => futures::executor::block_on(future),
    }
}

/// A pinned future whose output is stored aside, as a unit future a
/// [`BlockingBridge`] drives.
struct Capture<'a, F: std::future::Future> {
    future: std::pin::Pin<&'a mut F>,
    output: &'a std::cell::Cell<Option<F::Output>>,
}

impl<F: std::future::Future> std::future::Future for Capture<'_, F> {
    type Output = ();

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        match self.future.as_mut().poll(cx) {
            std::task::Poll::Ready(output) => {
                self.output.set(Some(output));
                std::task::Poll::Ready(())
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

/// Run a `Result`-returning future on the given Tokio runtime with nested-runtime detection.
///
/// This is a thin wrapper around [`crate::io_runtime::wait`] (the caller polls the future
/// with the runtime's handle current and parks between polls, without entering the
/// runtime per call) that first checks whether a Tokio runtime is already active in the
/// current context. If a nested runtime
/// is detected, it returns [`Error::NestedRuntimeError`] instead of attempting to block,
/// which helps prevent potential deadlocks and provides clearer error messages when
/// `block_on` is misused from within an existing async runtime.
///
/// # Returns
///
/// - `Ok(T)` with the successful result produced by the provided future when no nested
///   runtime is detected and the future completes successfully.
/// - `Err(Error::NestedRuntimeError)` if a Tokio runtime is already active on the current
///   thread when this function is called.
/// - `Err(e)` for any other [`Error`] produced by the future itself.
#[inline(always)]
pub(crate) fn safe_block_on<F, T>(runtime: &tokio::runtime::Runtime, future: F) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    if let Some(bridge) = BLOCKING_BRIDGE.get().filter(|bridge| (bridge.applies)()) {
        let output = std::cell::Cell::new(None);
        {
            let mut future = std::pin::pin!(async { output.set(Some(future.await)) });
            (bridge.run)(future.as_mut());
        }
        return output.into_inner().expect("blocking bridge completed the future");
    }
    check_nested_runtime()?;
    if runtime.handle().runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread {
        // Only the owner's `block_on` drives a current-thread runtime.
        return runtime.block_on(future);
    }
    if std::mem::size_of::<F>() > 256 {
        crate::io_runtime::wait(runtime.handle(), Box::pin(future))
    } else {
        crate::io_runtime::wait(runtime.handle(), future)
    }
}

/// Synchronous TiKV transactional client.
///
/// This is a synchronous wrapper around the async [`TransactionClient`](crate::TransactionClient).
/// All methods block the current thread until completion.
///
/// For async operations, use [`TransactionClient`](crate::TransactionClient) instead.
pub struct SyncTransactionClient {
    client: Client,
    runtime: Arc<tokio::runtime::Runtime>,
}

impl SyncTransactionClient {
    /// Create a synchronous transactional [`SyncTransactionClient`] and connect to the TiKV cluster.
    ///
    /// See usage example in the documentation of [`TransactionClient::new`](crate::TransactionClient::new).
    pub fn new<S: Into<String>>(pd_endpoints: Vec<S>) -> Result<Self> {
        Self::new_with_config(pd_endpoints, Config::default())
    }

    /// Create a synchronous transactional [`SyncTransactionClient`] with a custom configuration.
    ///
    /// See usage example in the documentation of [`TransactionClient::new_with_config`](crate::TransactionClient::new_with_config).
    pub fn new_with_config<S: Into<String>>(pd_endpoints: Vec<S>, config: Config) -> Result<Self> {
        check_nested_runtime()?;

        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?,
        );
        let client = runtime.block_on(Client::new_with_config(pd_endpoints, config))?;
        Ok(Self { client, runtime })
    }

    /// Creates a new optimistic [`SyncTransaction`].
    ///
    /// Use the transaction to issue requests like [`get`](SyncTransaction::get) or
    /// [`put`](SyncTransaction::put).
    ///
    /// This is a synchronous version of [`TransactionClient::begin_optimistic`](crate::TransactionClient::begin_optimistic).
    pub fn begin_optimistic(&self) -> Result<SyncTransaction> {
        let inner = safe_block_on(&self.runtime, self.client.begin_optimistic())?;
        Ok(SyncTransaction::new(inner, Arc::clone(&self.runtime)))
    }

    /// Creates a new pessimistic [`SyncTransaction`].
    ///
    /// This is a synchronous version of [`TransactionClient::begin_pessimistic`](crate::TransactionClient::begin_pessimistic).
    pub fn begin_pessimistic(&self) -> Result<SyncTransaction> {
        let inner = safe_block_on(&self.runtime, self.client.begin_pessimistic())?;
        Ok(SyncTransaction::new(inner, Arc::clone(&self.runtime)))
    }

    /// Create a new customized [`SyncTransaction`].
    ///
    /// This is a synchronous version of [`TransactionClient::begin_with_options`](crate::TransactionClient::begin_with_options).
    pub fn begin_with_options(&self, options: TransactionOptions) -> Result<SyncTransaction> {
        let inner = safe_block_on(&self.runtime, self.client.begin_with_options(options))?;
        Ok(SyncTransaction::new(inner, Arc::clone(&self.runtime)))
    }

    /// Create a new read-only [`SyncSnapshot`] at the given [`Timestamp`].
    ///
    /// This is a synchronous version of [`TransactionClient::snapshot`](crate::TransactionClient::snapshot).
    pub fn snapshot(&self, timestamp: Timestamp, options: TransactionOptions) -> SyncSnapshot {
        let inner = self.client.snapshot(timestamp, options);
        SyncSnapshot::new(inner, Arc::clone(&self.runtime))
    }

    /// Retrieve the current [`Timestamp`].
    ///
    /// This is a synchronous version of [`TransactionClient::current_timestamp`](crate::TransactionClient::current_timestamp).
    pub fn current_timestamp(&self) -> Result<Timestamp> {
        safe_block_on(&self.runtime, self.client.current_timestamp())
    }

    /// Request garbage collection (GC) of the TiKV cluster.
    ///
    /// This is a synchronous version of [`TransactionClient::gc`](crate::TransactionClient::gc).
    pub fn gc(&self, safepoint: Timestamp) -> Result<bool> {
        safe_block_on(&self.runtime, self.client.gc(safepoint))
    }

    /// Clean up all locks in the specified range.
    ///
    /// This is a synchronous version of [`TransactionClient::cleanup_locks`](crate::TransactionClient::cleanup_locks).
    pub fn cleanup_locks(
        &self,
        range: impl Into<BoundRange>,
        safepoint: &Timestamp,
        options: ResolveLocksOptions,
    ) -> Result<CleanupLocksResult> {
        safe_block_on(
            &self.runtime,
            self.client.cleanup_locks(range, safepoint, options),
        )
    }

    /// Cleans up all keys in a range and quickly reclaim disk space.
    ///
    /// The range can span over multiple regions.
    ///
    /// Note that the request will directly delete data from RocksDB, and all MVCC will be erased.
    ///
    /// This interface is intended for special scenarios that resemble operations like "drop table" or "drop database" in TiDB.
    ///
    /// This is a synchronous version of [`TransactionClient::unsafe_destroy_range`](crate::TransactionClient::unsafe_destroy_range).
    pub fn unsafe_destroy_range(&self, range: impl Into<BoundRange>) -> Result<()> {
        safe_block_on(&self.runtime, self.client.unsafe_destroy_range(range))
    }

    /// Scan all locks in the specified range.
    ///
    /// This is only available for integration tests.
    ///
    /// Note: `batch_size` must be >= expected number of locks.
    ///
    /// This is a synchronous version of [`TransactionClient::scan_locks`](crate::TransactionClient::scan_locks).
    #[cfg(feature = "integration-tests")]
    pub fn scan_locks(
        &self,
        safepoint: &Timestamp,
        range: impl Into<BoundRange>,
        batch_size: u32,
    ) -> Result<Vec<crate::proto::kvrpcpb::LockInfo>> {
        safe_block_on(
            &self.runtime,
            self.client.scan_locks(safepoint, range, batch_size),
        )
    }
}

impl Clone for SyncTransactionClient {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            runtime: Arc::clone(&self.runtime),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_check_nested_runtime_outside_async() {
        // When called outside an async context, should return Ok(())
        let result = check_nested_runtime();
        assert!(
            result.is_ok(),
            "check_nested_runtime should succeed outside async context"
        );
    }

    #[test]
    fn test_check_nested_runtime_inside_async() {
        // When called inside an async context, should return Err
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let result = check_nested_runtime();
            assert!(
                result.is_err(),
                "check_nested_runtime should fail inside async context"
            );

            // Verify the error type is correct
            match result.unwrap_err() {
                Error::NestedRuntimeError(_) => {
                    // Expected case - test passes
                }
                other => panic!("Expected NestedRuntimeError, got: {:?}", other),
            }
        });
    }

    #[test]
    fn test_safe_block_on_outside_async() {
        // safe_block_on should work when called outside an async context
        let rt = tokio::runtime::Runtime::new().unwrap();
        let result = safe_block_on(&rt, async { Ok::<_, Error>(42) });
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), 42);
    }

    #[test]
    fn test_safe_block_on_inside_async() {
        // safe_block_on should fail when called inside an async context
        let outer_rt = tokio::runtime::Runtime::new().unwrap();

        // Create the inner runtime OUTSIDE the async context
        let inner_rt = tokio::runtime::Runtime::new().unwrap();

        outer_rt.block_on(async {
            let result = safe_block_on(&inner_rt, async { Ok::<_, Error>(42) });

            assert!(
                result.is_err(),
                "safe_block_on should fail inside async context"
            );

            // Verify the error type is correct
            match result.unwrap_err() {
                Error::NestedRuntimeError(_) => {
                    // Expected case - test passes
                }
                other => panic!("Expected NestedRuntimeError, got: {:?}", other),
            }
        });
    }

    #[test]
    fn test_nested_runtime_error_matching() {
        // Verify that NestedRuntimeError can be matched on programmatically
        let outer_rt = tokio::runtime::Runtime::new().unwrap();

        outer_rt.block_on(async {
            let result = check_nested_runtime();

            assert!(result.is_err());

            // Demonstrate type-safe error matching
            match result.unwrap_err() {
                Error::NestedRuntimeError(_) => {
                    // Expected case - test passes
                }
                other => panic!("Expected NestedRuntimeError, got: {:?}", other),
            }
        });
    }

    /// An installed bridge drives the synchronous client's futures where
    /// it applies, even inside a runtime context that `block_on` refuses.
    #[test]
    fn an_applicable_blocking_bridge_drives_the_future() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static RUNS: AtomicUsize = AtomicUsize::new(0);
        super::set_blocking_bridge(super::BlockingBridge {
            applies: || true,
            run_in: |_, future| futures::executor::block_on(future),
            run: |future| {
                RUNS.fetch_add(1, Ordering::SeqCst);
                futures::executor::block_on(future);
            },
        });
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let outer = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let value = outer.block_on(async { super::safe_block_on(&runtime, async { Ok(5) }) });
        assert_eq!(value.unwrap(), 5);
        assert_eq!(RUNS.load(Ordering::SeqCst), 1);
    }
}
