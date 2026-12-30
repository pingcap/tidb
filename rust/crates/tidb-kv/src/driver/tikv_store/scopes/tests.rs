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

use std::sync::Arc;

use tidb_goruntime::proc;
use tikv_client::async_util::{
    background_rpc_cancellation, with_background_rpc_context, Cancellation,
};
use tikv_client::interceptor::{
    get_rpc_interceptor_from_ctx, new_rpc_interceptor, with_rpc_interceptor,
};
use tikv_client::retry::{context_with_txn_start_ts, txn_start_ts_from_context};
use tikv_client::trace::{
    current_trace_context, with_trace_context, with_trace_context_blocking, TraceContext,
};
use tikv_client::util::{context_with_exec_details, exec_details_from_context, ExecDetails};
use tokio::sync::oneshot;

const STACK: usize = 1 << 20;

fn check_handoff(nested: bool) {
    let worker = std::thread::current().id();
    let details = Arc::new(ExecDetails::default());
    let ctx = context_with_exec_details(&TraceContext::new(), details.clone());
    let ctx = context_with_txn_start_ts(&ctx, 41);
    let ctx = with_rpc_interceptor(&ctx, new_rpc_interceptor("outer", |_, _, next| next()));
    let cancellation = Cancellation::default();
    cancellation.cancel();

    let (release, wait) = oneshot::channel();
    let (sibling, initial) = proc::block_on(with_background_rpc_context(
        cancellation,
        with_trace_context(ctx, async {
            let (send, recv) = oneshot::channel();
            let sibling = proc::spawn_local(STACK, move || {
                let initial = (
                    std::thread::current().id(),
                    current_trace_context(),
                    background_rpc_cancellation().is_some(),
                );
                let inner = context_with_txn_start_ts(&TraceContext::new(), 73);
                with_trace_context_blocking(inner, || {
                    send.send(initial).ok().unwrap();
                    // Resume the first stack while the second scope is still live.
                    proc::block_on(wait).unwrap();
                    assert_eq!(
                        txn_start_ts_from_context(&current_trace_context()),
                        Some(73)
                    );
                });
                assert!(current_trace_context().is_empty());
            })
            .unwrap();
            let initial = if nested {
                proc::block_on(recv).unwrap()
            } else {
                recv.await.unwrap()
            };
            let restored = current_trace_context();
            assert_eq!(txn_start_ts_from_context(&restored), Some(41));
            assert!(Arc::ptr_eq(
                exec_details_from_context(&restored).unwrap(),
                &details
            ));
            assert!(get_rpc_interceptor_from_ctx(&restored).is_some());
            assert!(background_rpc_cancellation().unwrap().is_cancelled());
            (sibling, initial)
        }),
    ));
    // The outer scope finishes before the inner one. A single worker-local
    // stack of guards cannot handle this order of restoration.
    release.send(()).unwrap();
    sibling.join().unwrap();
    assert_eq!(initial.0, worker);
    assert!(initial.1.is_empty());
    assert!(!initial.2);
    assert!(current_trace_context().is_empty());
    assert!(background_rpc_cancellation().is_none());
}

#[test]
fn parked_client_scopes_stay_with_their_goroutine() {
    super::super::store_runtime().unwrap();
    proc::spawn(STACK, || {
        for _ in 0..16 {
            check_handoff(false);
            check_handoff(true);
        }
    })
    .unwrap()
    .join()
    .unwrap();
}

#[test]
fn plain_thread_keeps_poll_local_behavior() {
    super::super::store_runtime().unwrap();
    assert!(!proc::is_goroutine());
    with_trace_context_blocking(context_with_txn_start_ts(&TraceContext::new(), 19), || {
        assert_eq!(
            txn_start_ts_from_context(&current_trace_context()),
            Some(19)
        );
    });
    assert!(current_trace_context().is_empty());
}

#[test]
fn repeated_handoffs_release_completed_requests() {
    super::super::store_runtime().unwrap();
    proc::spawn(STACK, || {
        let mut completed = Vec::new();
        for _ in 0..32 {
            let details = Arc::new(ExecDetails::default());
            completed.push(Arc::downgrade(&details));
            // Like a new statement, derive from whatever the worker exposes.
            // If the sibling restores this scope after our request has ended,
            // the next iteration retains this request and all of its parents.
            let ctx = context_with_exec_details(&current_trace_context(), details);
            let (release, wait) = oneshot::channel();
            let sibling = with_trace_context_blocking(ctx, || {
                let (ready, parked) = oneshot::channel();
                let sibling = proc::spawn_local(STACK, move || {
                    let inner = context_with_txn_start_ts(&current_trace_context(), 73);
                    with_trace_context_blocking(inner, || {
                        ready.send(()).unwrap();
                        proc::block_on(wait).unwrap();
                    });
                })
                .unwrap();
                proc::block_on(parked).unwrap();
                sibling
            });
            release.send(()).unwrap();
            sibling.join().unwrap();
        }
        let retained = completed.iter().filter(|w| w.upgrade().is_some()).count();
        assert_eq!(retained, 0, "completed requests kept alive after handoff");
        assert!(current_trace_context().is_empty());
    })
    .unwrap()
    .join()
    .unwrap();
}
