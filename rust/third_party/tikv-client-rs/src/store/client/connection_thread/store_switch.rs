// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::proto::tikvpb;
use crate::store::mockserver::{start_mock_tikv_service, MockServer};
use crate::store::KvConnect;
use std::sync::atomic::{AtomicUsize, Ordering};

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
    serve(|| {
        try_block_on(shared.handle(), async {
            for _ in 0..8 {
                get(&a, 1).await;
                get(&b, 2).await;
            }
            assert_eq!(
                (
                    opens_a.load(Ordering::Relaxed),
                    opens_b.load(Ordering::Relaxed)
                ),
                (1, 1)
            );
            a.close();
            assert!(a.dispatch(&kvrpcpb::GetRequest::default()).await.is_err());
            get(&b, 2).await;
            assert_eq!(opens_b.load(Ordering::Relaxed), 2);
        })
        .ok()
        .unwrap();
    });
    b.close();
    shared.block_on(first.stop()).unwrap();
    shared.block_on(second.stop()).unwrap();
}

#[test]
fn a_pending_dial_uses_the_shared_pool_for_other_requests_until_cancelled() {
    let shared = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (mut server, client, opens) = shared.block_on(store(1));
    serve(|| {
        try_block_on(shared.handle(), async {
            let request = kvrpcpb::GetRequest::default();
            let pending = dispatch_connection_read(&client, &request, None, "").unwrap();
            assert!(dispatch_connection_read(&client, &request, None, "").is_none());
            get(&client, 1).await;
            assert_eq!(opens.load(Ordering::Relaxed), 1);
            drop(pending);
            get(&client, 1).await;
            assert_eq!(opens.load(Ordering::Relaxed), 2);
            with_connection(|state| state.pool.borrow().as_ref().unwrap().1.mark_idle());
            get(&client, 1).await;
            assert_eq!(opens.load(Ordering::Relaxed), 3);
        })
        .ok()
        .unwrap();
    });
    client.close();
    shared.block_on(server.stop()).unwrap();
}

#[test]
fn private_idle_timeout_leaves_the_store_pool_open() {
    let shared = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (mut server, client, opens) = shared.block_on(store(1));
    serve(|| {
        try_block_on(shared.handle(), async {
            get(&client, 1).await;
            let local = with_connection(|state| state.pool.borrow().as_ref().unwrap().1.clone());
            on_runtime(&read_reactor().unwrap(), async {
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(181)).await;
                tokio::time::resume();
                tokio::time::timeout(Duration::from_secs(2), async {
                    while !local.is_idle() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            })
            .await;
            assert!(local.is_idle());
            assert!(local
                .dispatch(&kvrpcpb::GetRequest::default())
                .await
                .is_err());
        })
        .ok()
        .unwrap();
    });
    shared.block_on(get(&client, 1));
    assert_eq!(opens.load(Ordering::Relaxed), 2);
    client.close();
    shared.block_on(server.stop()).unwrap();
}
