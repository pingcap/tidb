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

//! A TiKV peer for the store-level transport tests: it serves
//! BatchCommands Gets over real TCP, answering each on its own, and records
//! what each request carried.

#![allow(dead_code)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures::StreamExt;
use hyper_util::rt::TokioIo;
use tikv_client::proto::kvrpcpb::{context::Keyspace, Context, GetRequest, GetResponse, ResourceControlContext};
use tikv_client::proto::resource_manager::Consumption;
use tikv_client::proto::tikvpb::{
    batch_commands_request::request::Cmd, batch_commands_response as response, BatchCommandsRequest,
    BatchCommandsResponse,
};
use tikv_client::tikv::{Client as _, KvRpcClient};
use tonic::server::Grpc;
use tonic::Status;
use tonic_prost::ProstCodec;

pub const STACK: usize = 4 << 20;
pub const KS_A: u32 = 1;
pub const KS_B: u32 = 2;

/// What the TiKV peer saw of one Get.
#[derive(Clone, Debug, PartialEq)]
pub struct Seen {
    pub keyspace: u32,
    pub group: String,
    pub penalty: f64,
    pub key: Vec<u8>,
}

/// One TiKV address both keyspaces' stores dial, as two keyspaces of one
/// cluster do. A Get of `park` never answers; one of `hold` answers once
/// released.
#[derive(Default)]
pub struct Peer {
    pub connections: AtomicUsize,
    pub seen: Mutex<Vec<Seen>>,
    pub release: tokio::sync::Notify,
}

impl Peer {
    pub fn saw(&self, keyspace: u32, key: &[u8]) -> bool {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .any(|seen| seen.keyspace == keyspace && seen.key == key)
    }
}

#[derive(Clone)]
struct Batches(Arc<Peer>);

impl tonic::server::StreamingService<BatchCommandsRequest> for Batches {
    type Response = BatchCommandsResponse;
    type ResponseStream = futures::stream::BoxStream<'static, Result<BatchCommandsResponse, Status>>;
    type Future = tonic::codegen::BoxFuture<tonic::Response<Self::ResponseStream>, Status>;

    fn call(&mut self, request: tonic::Request<tonic::Streaming<BatchCommandsRequest>>) -> Self::Future {
        let peer = Arc::clone(&self.0);
        Box::pin(async move {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            let mut incoming = request.into_inner();
            tokio::spawn(async move {
                while let Some(Ok(batch)) = incoming.next().await {
                    for (id, request) in batch.request_ids.into_iter().zip(batch.requests) {
                        let Some(Cmd::Get(get)) = request.cmd else { panic!("expected Get") };
                        let peer = Arc::clone(&peer);
                        let tx = tx.clone();
                        // Each request answers on its own: a parked one
                        // holds up no other.
                        tokio::spawn(async move {
                            let context = get.context.clone().unwrap_or_default();
                            let control = context.resource_control_context.unwrap_or_default();
                            peer.seen.lock().unwrap().push(Seen {
                                keyspace: match context.keyspace {
                                    Some(Keyspace::KeyspaceId(id)) => id,
                                    _ => 0,
                                },
                                group: control.resource_group_name,
                                penalty: control.penalty.map_or(0.0, |penalty| penalty.r_r_u),
                                key: get.key.clone(),
                            });
                            match get.key.as_slice() {
                                b"park" => std::future::pending::<()>().await,
                                b"hold" => peer.release.notified().await,
                                _ => {}
                            }
                            let _ = tx.send(Ok(BatchCommandsResponse {
                                request_ids: vec![id],
                                responses: vec![response::Response {
                                    cmd: Some(response::response::Cmd::Get(GetResponse {
                                        value: get.key,
                                        ..Default::default()
                                    })),
                                }],
                                ..Default::default()
                            }));
                        });
                    }
                }
            });
            let responses = futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|item| (item, rx)) });
            Ok(tonic::Response::new(responses.boxed()))
        })
    }
}

/// Starts the peer on its own thread; answers its address, its state and a
/// stop that joins it.
pub fn start_peer() -> (String, Arc<Peer>, impl FnOnce()) {
    start_peer_at("127.0.0.1:0")
}

/// [`start_peer`] at `at` (a TiKV that comes back on its address).
pub fn start_peer_at(at: &str) -> (String, Arc<Peer>, impl FnOnce()) {
    let listener = std::net::TcpListener::bind(at).unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let peer = Arc::new(Peer::default());
    let state = Arc::clone(&peer);
    let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
    let thread = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                loop {
                    tokio::select! {
                        accepted = listener.accept() => {
                            state.connections.fetch_add(1, Ordering::SeqCst);
                            let state = Arc::clone(&state);
                            tokio::spawn(async move {
                                let service = hyper::service::service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                                    let state = Arc::clone(&state);
                                    async move {
                                        let res = match req.uri().path() {
                                            "/tikvpb.Tikv/BatchCommands" => {
                                                Grpc::new(ProstCodec::default()).streaming(Batches(state), req).await
                                            }
                                            _ => Status::unimplemented("test peer").into_http(),
                                        };
                                        Ok::<_, std::convert::Infallible>(res)
                                    }
                                });
                                let _ = hyper::server::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new())
                                    .serve_connection(TokioIo::new(accepted.unwrap().0), service)
                                    .await;
                            });
                        }
                        _ = &mut stopped => break,
                    }
                }
            });
    });
    (address, peer, move || {
        stop.send(()).unwrap();
        thread.join().unwrap();
    })
}

pub fn get_request(keyspace: u32, key: &[u8]) -> GetRequest {
    // The keyspace's resource group and the RU penalty its controller
    // computed, as a plan sends them.
    let (group, penalty) = match keyspace {
        KS_A => ("rg_a", 1.0),
        _ => ("rg_b", 2.0),
    };
    GetRequest {
        context: Some(Context {
            keyspace: Some(Keyspace::KeyspaceId(keyspace)),
            resource_control_context: Some(ResourceControlContext {
                resource_group_name: group.to_owned(),
                penalty: Some(Box::new(Consumption { r_r_u: penalty, ..Default::default() })),
                ..Default::default()
            }),
            ..Default::default()
        }),
        key: key.to_vec(),
        ..Default::default()
    }
}

pub async fn get(client: &KvRpcClient, keyspace: u32, key: &[u8]) -> tikv_client::Result<Vec<u8>> {
    let reply = client.dispatch(&get_request(keyspace, key)).await?;
    Ok(reply.downcast::<GetResponse>().unwrap().value)
}

