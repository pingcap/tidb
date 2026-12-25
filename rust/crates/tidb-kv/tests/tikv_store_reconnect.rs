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

//! A store's batch stream outlives its TiKV going away and coming back.
//! Its supervisor runs on the shared transport, outside any Tokio runtime,
//! and its reconnect backoff sleeps on the transport's clock (a Tokio timer
//! there panicked the supervisor, and the store never reconnected).

#[path = "support/tikv_peer.rs"]
mod tikv_peer;

use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_goruntime::proc;
use tikv_client::tikv::{Client as _, KvConnect as _, TikvConnect};
use tikv_peer::{get, start_peer, start_peer_at, KS_B, STACK};

#[test]
fn an_open_store_reconnects_after_tikv_returns() {
    tidb_kv::driver::tikv_store::store_runtime().unwrap();
    // A multi-keyspace store's shared pool, the one stream per store.
    tidb_keyspace::set_multi_keyspace_mode(true);
    let (address, _first, stop) = start_peer();
    let (opened, wait) = std::sync::mpsc::channel();
    let (back, returned) = std::sync::mpsc::channel::<()>();
    let store = proc::spawn(STACK, {
        let address = address.clone();
        move || {
            let mut config = tikv_client::Config::default();
            config.tikv_client.grpc_connection_count = 1;
            let connector = TikvConnect::from_config(Arc::default(), &config);
            let store = proc::block_on(connector.connect(&address)).unwrap().with_connection_info(address, 1);
            assert_eq!(proc::block_on(get(&store, KS_B, b"before")).unwrap(), b"before");
            opened.send(()).unwrap();
            while returned.try_recv().is_err() {
                proc::sleep(Duration::from_millis(20));
            }
            let deadline = Instant::now() + Duration::from_secs(30);
            let recovered = loop {
                match proc::block_on_until(get(&store, KS_B, b"after"), Instant::now() + Duration::from_secs(3)) {
                    Some(Ok(value)) => break value,
                    other => assert!(Instant::now() < deadline, "never reconnected: {other:?}"),
                }
                proc::sleep(Duration::from_millis(200));
            };
            store.close();
            recovered
        }
    })
    .unwrap();
    wait.recv().unwrap();
    stop();
    // Long enough for the supervisor to fail a re-establish and back off.
    std::thread::sleep(Duration::from_secs(6));
    let (_, _second, stop) = start_peer_at(&address);
    back.send(()).unwrap();
    assert_eq!(store.join().unwrap(), b"after");
    stop();
}
