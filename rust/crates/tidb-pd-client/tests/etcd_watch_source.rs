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
//! clientv3's watch over a gRPC server on loopback.

use std::time::Duration;

use tidb_gocontext::Context;
use tidb_pd_client::{EtcdClient, WatchOptions};
use tidb_proto::etcdserverpb::watch_server::{Watch, WatchServer};
use tidb_proto::etcdserverpb::{WatchRequest, WatchResponse};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Request, Response, Status, Streaming};

/// An etcd member without a leader: it refuses a watch that requires one, as
/// etcd's stream interceptor does, and keeps any other open.
struct LeaderlessWatch;

#[tonic::async_trait]
impl Watch for LeaderlessWatch {
    async fn watch(
        &self,
        request: Request<Streaming<WatchRequest>>,
    ) -> Result<Response<tonic::codegen::BoxStream<WatchResponse>>, Status> {
        let require_leader = request.metadata().get("hasleader").is_some_and(|value| value == "true");
        let (sender, stream) = tokio::sync::mpsc::channel(2);
        tokio::spawn(async move {
            let _requests = request.into_inner();
            let _ = sender.send(Ok(WatchResponse { created: true, ..Default::default() })).await;
            if require_leader {
                let _ = sender.send(Err(Status::unavailable("etcdserver: no leader"))).await;
            } else {
                sender.closed().await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(stream))))
    }
}

/// `WithRequireLeader`: the watch ends with `ErrNoLeader` and its channel is
/// closed, instead of waiting on a member that hears of no change.
#[test]
fn a_watch_that_requires_a_leader_ends_without_one() {
    let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
    let listener = runtime.block_on(tokio::net::TcpListener::bind("127.0.0.1:0")).unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    runtime.spawn(
        tonic::transport::Server::builder()
            .add_service(WatchServer::new(LeaderlessWatch))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let io = tidb_pd_client::IoRuntime::new(2, "etcd-watch-test").unwrap();
    let client = EtcdClient::connect([endpoint], Duration::from_secs(5), io).unwrap();

    let ctx = Context::background();
    let options = WatchOptions { require_leader: true, ..WatchOptions::default() };
    let watch_ch = client.watch(&ctx, "/k", options);
    let response = watch_ch.recv_timeout(Duration::from_secs(10)).expect("the watch's end");
    assert_eq!(response.err().as_deref(), Some("etcdserver: no leader"));
    assert!(watch_ch.recv().is_err(), "the channel is closed");

    let watch_ch = client.watch(&ctx, "/k", WatchOptions::default());
    assert_eq!(
        watch_ch.recv_timeout(Duration::from_millis(300)),
        Err(tidb_goruntime::chan::RecvTimeoutError::Timeout)
    );
}
