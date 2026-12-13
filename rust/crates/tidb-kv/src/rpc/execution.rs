// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Shared native scheduling with connection-scoped task lifetimes.

use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, Wake, Waker};

use tokio::runtime::{Handle, Runtime};

/// Workers driving the transport runtime; see [`execution_runtime`].
///
/// One worker mirrors Go's per-store-connection `batchSendLoop`/`batchRecvLoop`
/// goroutine and kept up on a 4-core box, but the direct unary cop path spawns
/// its full send/receive/decode body here: under a 100-thread load the single
/// worker queues completions and adds delay per request. Size it like the
/// query runtime (one worker per available core) so the h2 framing and
/// response decode scale the way gRPC-go's per-connection goroutines spread
/// across `GOMAXPROCS`.


/// The transport runtime: tonic/h2 framing, the batch stream loops, PD and
/// TTL keep-alive. Connection scopes and transport joins own their lifetime,
/// not this runtime.
///
/// Worker sizing: one worker mirrors Go's per-store-connection
/// `batchSendLoop`/`batchRecvLoop` goroutine and kept up on a 4-core box, but
/// the direct unary cop path spawns its full send/receive/decode body here:
/// under a 100-thread load the single worker queues completions and adds
/// delay per request. Size it like the query runtime (one worker per
/// available core) so the h2 framing and response decode scale the way
/// gRPC-go's per-connection goroutines spread across `GOMAXPROCS`.
/// client-go serializes that work per store connection (`batchSendLoop` and
/// `batchRecvLoop` are one goroutine each), and it costs a few microseconds
/// per request, so one worker keeps up. Sizing this pool to the core count
/// instead made every TiKV response wake a second, idle worker that stole
/// nothing and parked again (Tokio's `notify_parked_local`): measured under
/// sysbench on a 4-core node, that was ~2.5 extra context switches per
/// statement and 11% of the node's CPU. Work that scales with the query --
/// the coprocessor response workers -- runs on [`query_worker_runtime`], the
/// way Go's `copIteratorWorker` goroutines run across every P while the
/// transport stays one loop per store. `block_in_place` callers still hand
/// their core to a fresh thread, so a blocking section never stalls the
/// transport.
pub fn execution_runtime() -> Result<&'static Runtime, String> {
    static RUNTIME: OnceLock<Result<Runtime, String>> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(go_max_procs())
                .thread_name("tikv-execution")
                .enable_all()
                .build()
                .map_err(|error| error.to_string())
        })
        .as_ref()
        .map_err(Clone::clone)
}

/// Parallelism captured for the fixed query runtime and cop task admission.
/// Go stores `runtime.GOMAXPROCS(0)` in `copr.Store.numcpu` at store creation;
/// neither a new iterator nor an RPC needs to query the OS again.
#[must_use]
pub fn go_max_procs() -> usize {
    tidb_goruntime::proc::gomaxprocs()
}

/// The runtime for query-scaled work: one worker per available core, the
/// way Go's `copIteratorWorker` goroutines spread over `GOMAXPROCS`. It is
/// distinct from [`execution_runtime`] so a TiKV response completing on the
/// transport worker hands the coprocessor task over once (a remote wake of
/// one parked worker) instead of racing an idle sibling for it, while the
/// response decoding of every session no longer serialises on the single
/// transport thread.
pub fn query_worker_runtime() -> Result<&'static Runtime, String> {
    static RUNTIME: OnceLock<Result<Runtime, String>> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(go_max_procs())
                .thread_name("tikv-query-worker")
                .enable_all()
                .build()
                .map_err(|error| error.to_string())
        })
        .as_ref()
        .map_err(Clone::clone)
}

struct ThreadWake(std::thread::Thread);

impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

/// Waits for a native future under the caller's `ctx`: Go's
/// `select { case r := <-done: ...; case <-ctx.Done(): return ctx.Err() }`.
/// A blocking caller returns its Tokio worker before parking; the context's
/// own timer ends it at its deadline.
pub fn wait_with_call<F: Future>(
    future: F,
    ctx: &tidb_gocontext::Context,
) -> Result<F::Output, tidb_gocontext::CtxError> {
    thread_local! {
        static WAKE: Waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
    }
    if tidb_goruntime::proc::is_goroutine() {
        let mut future = std::pin::pin!(future);
        let mut done = std::pin::pin!(ctx.done_async());
        let wait = std::future::poll_fn(|cx| {
            if done.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(ctx.err().unwrap_or(tidb_gocontext::CtxError::Canceled)));
            }
            future.as_mut().poll(cx).map(|result| match ctx.err() {
                Some(error) => Err(error),
                None => Ok(result),
            })
        });
        return match execution_runtime() {
            Ok(runtime) => tidb_goruntime::proc::block_on_in(runtime.handle(), wait),
            Err(_) => tidb_goruntime::proc::block_on(wait),
        };
    }
    blocking(|| {
        let mut future = std::pin::pin!(future);
        let mut done = std::pin::pin!(ctx.done_async());
        WAKE.with(|waker| {
            let mut cx = Context::from_waker(waker);
            loop {
                if done.as_mut().poll(&mut cx).is_ready() {
                    return Err(ctx.err().unwrap_or(tidb_gocontext::CtxError::Canceled));
                }
                if let Poll::Ready(result) = future.as_mut().poll(&mut cx) {
                    return match ctx.err() {
                        Some(error) => Err(error),
                        None => Ok(result),
                    };
                }
                // unpark retains a permit if publication or cancellation
                // raced the poll; a spurious wakeup polls both again.
                std::thread::park();
            }
        })
    })
}

fn blocking<T>(work: impl FnOnce() -> T) -> T {
    // A goroutine's worker is a current-thread runtime whatever runtime the
    // goroutine has entered: no worker to hand back.
    if tidb_goruntime::proc::is_goroutine() {
        return work();
    }
    if Handle::try_current()
        .is_ok_and(|handle| handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
    {
        tokio::task::block_in_place(work)
    } else {
        work()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    /// Go's `select` over the result and `ctx.Done()`: the result when it
    /// comes first; `ctx.Err()` once the context ends first, whether
    /// cancelled or past its deadline.
    #[test]
    fn wait_with_call_returns_the_result_or_ctx_err() {
        results_or_ctx_err();
    }

    /// The same waits from a goroutine, which suspends instead of parking
    /// its worker.
    #[test]
    fn wait_with_call_on_a_goroutine_returns_the_result_or_ctx_err() {
        tidb_goruntime::proc::spawn(1 << 20, results_or_ctx_err).unwrap().join().unwrap();
    }

    fn results_or_ctx_err() {
        let background = tidb_gocontext::Context::background();
        assert_eq!(wait_with_call(async { 7 }, &background), Ok(7));

        let (ctx, cancel) = tidb_gocontext::Context::with_cancel(&background);
        let canceller = std::thread::spawn(move || {
            tidb_goruntime::proc::sleep(Duration::from_millis(20));
            cancel.cancel();
        });
        assert_eq!(
            wait_with_call(std::future::pending::<()>(), &ctx),
            Err(tidb_gocontext::CtxError::Canceled)
        );
        canceller.join().unwrap();

        let started = Instant::now();
        let (ctx, _cancel) = tidb_gocontext::Context::with_timeout(&background, Duration::from_millis(20));
        assert_eq!(
            wait_with_call(std::future::pending::<()>(), &ctx),
            Err(tidb_gocontext::CtxError::DeadlineExceeded)
        );
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}
