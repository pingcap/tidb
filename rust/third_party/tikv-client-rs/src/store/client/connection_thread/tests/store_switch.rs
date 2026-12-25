// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::proto::{kvrpcpb, tikvpb};
use crate::store::mockserver::{start_mock_tikv_service, MockServer};
use crate::store::KvConnect;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::runtime::Builder;

async fn store(value: u8) -> (MockServer, KvRpcClient, Arc<AtomicUsize>) {
    let (server, _) = start_mock_tikv_service().await.unwrap();
    let streams = Arc::new(AtomicUsize::new(0));
    let opened = streams.clone();
    server.set_metadata_checker(Some(Arc::new(move |_| {
        opened.fetch_add(1, Ordering::Relaxed);
        Ok(())
    })));
    server.set_batch_commands_handler(Some(Arc::new(move |batch| {
        Ok(tikvpb::BatchCommandsResponse {
            request_ids: batch.request_ids,
            responses: batch
                .requests
                .iter()
                .map(|_| tikvpb::batch_commands_response::Response {
                    cmd: Some(tikvpb::batch_commands_response::response::Cmd::Get(
                        kvrpcpb::GetResponse {
                            value: vec![value],
                            ..Default::default()
                        },
                    )),
                })
                .collect(),
            ..Default::default()
        })
    })));
    let addr = server.addr().unwrap().to_string();
    let mut connector = TikvConnect::new(Arc::default(), Duration::from_secs(4), 1024 * 1024);
    connector.grpc_connection_count = 1;
    let client = connector
        .connect(&addr)
        .await
        .unwrap()
        .with_connection_info(addr, 1);
    (server, client, streams)
}

async fn get(client: &KvRpcClient, expected: u8) {
    let response = client
        .dispatch(&kvrpcpb::GetRequest::default())
        .await
        .unwrap()
        .downcast::<kvrpcpb::GetResponse>()
        .unwrap();
    assert_eq!(response.value, [expected]);
}

#[test]
fn alternating_stores_reuse_their_streams() {
    let shared = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (mut first, a, opens_a) = shared.block_on(store(1));
    let (mut second, b, opens_b) = shared.block_on(store(2));

    with_reactor(|runtime| {
        runtime.block_on(async {
            // A cold request now falls back to the shared pool during a dial.
            // Count streams only after both worker pools are ready.
            homed_here(&a).await;
            homed_here(&b).await;
            for _ in 0..8 {
                on_runtime(shared.handle(), get(&a, 1)).await;
                on_runtime(shared.handle(), get(&b, 2)).await;
            }
            assert_eq!(opens_a.load(Ordering::Relaxed), 1);
            assert_eq!(opens_b.load(Ordering::Relaxed), 1);
            let home = home_of_current_thread();
            let first = a.connection.load_full().unwrap();
            let second = b.connection.load_full().unwrap();
            let pool = homed_client(&first, home).unwrap();
            let other = homed_client(&second, home).unwrap();
            assert!(!Arc::ptr_eq(&pool, &other));

            // Idling one home must not invalidate its owner or another store.
            pool.mark_idle();
            assert!(!a.is_idle());
            assert!(homed_client(&first, home).is_none());
            let request = kvrpcpb::GetRequest::default();
            let pending = DialTurn::take((Arc::as_ptr(&first) as usize, home)).unwrap();
            assert!(homed_pool(&a, &request).is_none());
            on_runtime(shared.handle(), get(&b, 2)).await;
            drop(pending);
            homed_here(&a).await;
            on_runtime(shared.handle(), get(&a, 1)).await;
            let replacement = homed_client(&first, home).unwrap();
            assert!(!Arc::ptr_eq(&pool, &replacement));

            // Invalidating a store reaches all its homes, but not its neighbor.
            a.close();
            assert!(a.dispatch(&request).await.is_err());
            on_runtime(shared.handle(), get(&b, 2)).await;
            assert!(Arc::ptr_eq(&other, &homed_client(&second, home).unwrap()));
            assert_eq!(opens_b.load(Ordering::Relaxed), 1);
        });
    });
    b.close();
    shared.block_on(first.stop()).unwrap();
    shared.block_on(second.stop()).unwrap();
}
