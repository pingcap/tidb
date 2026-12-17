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

//! Two keyspaces' stores alternate on one goroutine worker that has no local
//! reactor: the shared poller drives every TiKV socket, and the worker-pool
//! gate of a multi-keyspace process keeps each store on its shared pool.
//! Keyspace A's request parks and is cancelled while B's completes; then A's
//! store closes. B's response, request scopes, RU context and pool must be
//! intact. The poller serves many requests, so the cancellation scope of
//! whoever opened a connection must not reach the connection.
//!
//! Its own process: it sets the process-wide multi-keyspace mode.

#[path = "support/tikv_peer.rs"]
mod tikv_peer;

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_goruntime::proc;
use tikv_client::async_util::{background_rpc_cancellation, with_background_rpc_context, Cancellation};
use tikv_client::retry::{context_with_txn_start_ts, txn_start_ts_from_context};
use tikv_client::tikv::{Client as _, KvConnect as _, TikvConnect};
use tikv_client::trace::{current_trace_context, with_trace_context, TraceContext};
use tikv_client::util::{
    context_with_exec_details, context_with_ru_details, exec_details_from_context, ru_details_from_context,
    ExecDetails, RuDetails,
};
use tikv_peer::{get, start_peer, KS_A, KS_B, STACK};

/// A statement's request scopes: its trace context (start ts, execution
/// details, RU details).
struct Scopes {
    ts: u64,
    details: Arc<ExecDetails>,
    ru: Arc<RuDetails>,
}

impl Scopes {
    fn new(ts: u64) -> Self {
        Self { ts, details: Arc::new(ExecDetails::default()), ru: Arc::new(RuDetails::new()) }
    }

    fn context(&self) -> TraceContext {
        let context = context_with_txn_start_ts(&TraceContext::new(), self.ts);
        let context = context_with_exec_details(&context, Arc::clone(&self.details));
        context_with_ru_details(&context, Arc::clone(&self.ru))
    }

    /// The running goroutine still sees exactly these scopes.
    fn assert_current(&self, who: &str) {
        let current = current_trace_context();
        assert_eq!(txn_start_ts_from_context(&current), Some(self.ts), "{who}: start ts");
        assert!(Arc::ptr_eq(exec_details_from_context(&current).unwrap(), &self.details), "{who}: exec details");
        assert!(Arc::ptr_eq(ru_details_from_context(&current).unwrap(), &self.ru), "{who}: RU details");
    }
}

/// Waits for a future on the calling goroutine, up to the test's deadline.
struct Run(Instant);

impl Run {
    fn on<F: std::future::Future>(&self, future: F) -> F::Output {
        proc::block_on_until(future, self.0).expect("stalled")
    }
}

/// Runs the scenario with the process in `multi_keyspace` mode; answers how
/// many connections the peer accepted.
fn alternate_park_cancel_close(multi_keyspace: bool) -> usize {
    tidb_keyspace::set_multi_keyspace_mode(multi_keyspace);
    let (address, peer, stop) = start_peer();
    let observed = Arc::clone(&peer);
    proc::spawn(STACK, move || {
        let worker = std::thread::current().id();
        let mut config = tikv_client::Config::default();
        config.tikv_client.grpc_connection_count = 1;
        let connector = TikvConnect::from_config(Arc::default(), &config);
        let deadline = Instant::now() + Duration::from_secs(20);
        // Each keyspace's store has its own identity for the same address.
        let connect = |version| {
            let client = proc::block_on_until(connector.connect(&address), deadline).expect("dial").unwrap();
            Arc::new(client.with_connection_info(address.clone(), version))
        };
        let a = connect(1);
        let b = connect(2);
        let run = Run(deadline);

        // Each store's first request starts its batch stream on the poller
        // under an opener's cancellation scope, which then ends. The
        // connections must not inherit it.
        let opener = Cancellation::default();
        assert_eq!(run.on(with_background_rpc_context(opener.clone(), get(&a, KS_A, b"open"))).unwrap(), b"open");
        assert_eq!(run.on(with_background_rpc_context(opener.clone(), get(&b, KS_B, b"open"))).unwrap(), b"open");
        opener.cancel();

        // The keyspaces alternate on this worker.
        for round in 0..4u8 {
            assert_eq!(run.on(get(&a, KS_A, &[b'a', round])).unwrap(), [b'a', round]);
            assert_eq!(run.on(get(&b, KS_B, &[b'b', round])).unwrap(), [b'b', round]);
        }
        let opened = observed.connections.load(Ordering::SeqCst);

        // A parks on the same worker, under its own scopes and tenant.
        let a_scopes = Scopes::new(11);
        let a_cancel = Cancellation::default();
        let (a_done, a_outcome) = tokio::sync::oneshot::channel();
        let parked = {
            let a = Arc::clone(&a);
            let a_cancel = a_cancel.clone();
            let a_context = a_scopes.context();
            proc::spawn_local(STACK, move || {
                let started_on = std::thread::current().id();
                let _tenant = tidb_logutil::enter_tenant("ks_a");
                let result = proc::block_on(with_background_rpc_context(
                    a_cancel,
                    with_trace_context(a_context, get(&a, KS_A, b"park")),
                ));
                let tenant = tidb_logutil::current_tenant();
                let _ = a_done.send((result, tenant, started_on));
            })
            .unwrap()
        };
        while !observed.saw(KS_A, b"park") {
            assert!(Instant::now() < deadline, "A's request never reached TiKV");
            proc::sleep(Duration::from_millis(1));
        }

        // B's request is in flight while A is cancelled; B completes after.
        let b_scopes = Scopes::new(22);
        let b_cancel = Cancellation::default();
        let _tenant = tidb_logutil::enter_tenant("ks_b");
        let (b_reply, a_result) = run.on(with_background_rpc_context(
            b_cancel.clone(),
            with_trace_context(b_scopes.context(), async {
                let cancel_a = async {
                    while !observed.saw(KS_B, b"hold") {
                        assert!(Instant::now() < deadline, "B's request never reached TiKV");
                        proc::sleep_on_worker(Duration::from_millis(1)).await;
                    }
                    a_cancel.cancel();
                    let outcome = a_outcome.await.unwrap();
                    observed.release.notify_one();
                    outcome
                };
                let both = futures::join!(get(&b, KS_B, b"hold"), cancel_a);
                b_scopes.assert_current("B after A's cancellation");
                assert!(!background_rpc_cancellation().unwrap().is_cancelled(), "B's cancellation scope");
                both
            }),
        ));
        parked.join().unwrap();
        let (a_reply, a_tenant, a_worker) = a_result;
        assert!(matches!(a_reply, Err(tikv_client::Error::ContextCanceled)), "A: {a_reply:?}");
        assert_eq!(a_tenant.as_deref(), Some("ks_a"));
        assert_eq!(a_worker, worker, "A ran on another worker");
        assert_eq!(std::thread::current().id(), worker, "B moved off the worker");
        assert_eq!(b_reply.unwrap(), b"hold");
        assert_eq!(tidb_logutil::current_tenant().as_deref(), Some("ks_b"));

        // Close A. B's response, scopes, RU context and pool are intact.
        a.close();
        assert!(run.on(get(&a, KS_A, b"closed")).is_err(), "a closed store still answered");
        let after = run.on(with_background_rpc_context(
            b_cancel.clone(),
            with_trace_context(b_scopes.context(), async {
                let reply = get(&b, KS_B, b"after").await;
                b_scopes.assert_current("B after A closed");
                reply
            }),
        ));
        assert_eq!(after.unwrap(), b"after");
        assert!(!b.is_closed() && !b.is_idle(), "B's pool was closed with A");
        assert_eq!(observed.connections.load(Ordering::SeqCst), opened, "B dialed again after A closed");
        assert!(current_trace_context().is_empty());
        assert!(background_rpc_cancellation().is_none());
        assert_eq!(b_scopes.ru.read_ru(), 0.0, "B was charged");
        assert_eq!(a_scopes.ru.read_ru(), 0.0, "A was charged");
        b.close();
    })
    .unwrap()
    .join()
    .unwrap();
    stop();

    // Each keyspace's requests carried its own resource group and RU
    // penalty, and none of A's reached TiKV after its cancellation.
    let seen = peer.seen.lock().unwrap();
    for request in seen.iter() {
        let expected = match request.keyspace {
            KS_A => ("rg_a", 1.0),
            KS_B => ("rg_b", 2.0),
            other => panic!("unknown keyspace {other}"),
        };
        assert_eq!((request.group.as_str(), request.penalty), expected, "{request:?}");
    }
    assert!(!seen.iter().any(|request| request.key == b"closed"));
    assert_eq!(seen.iter().filter(|request| request.keyspace == KS_B).count(), 1 + 4 + 2);
    peer.connections.load(Ordering::SeqCst)
}

#[test]
fn two_keyspaces_alternate_on_one_worker_without_a_local_reactor() {
    tidb_kv::driver::tikv_store::store_runtime().unwrap();
    // Multi-keyspace: each keyspace's store keeps its shared pool, one
    // connection each, and opens no worker pool.
    assert_eq!(alternate_park_cancel_close(true), 2);
    // Single keyspace (upstream's policy): each store also opens this
    // worker's pool. Worker pools are keyed by store identity, so two
    // keyspaces of one address open two (the reason for the temporary
    // multi-keyspace gate; multi-keyspace step 3 revisits it).
    assert_eq!(alternate_park_cancel_close(false), 4);
}
