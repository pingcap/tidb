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

//! Go `go.etcd.io/etcd/tests/v3/integration`: an etcd member in the test's
//! own process, which a test dials with the client the server uses.
//!
//! [`ClusterV3`] serves etcd's KV, Watch and Lease services over gRPC on
//! loopback, from one [`store`] that keeps every revision. It has one member:
//! no TiDB test looks at the others.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

mod service;
mod store;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tidb_pd_client::EtcdClient;
use tidb_proto::etcdserverpb::kv_server::KvServer;
use tidb_proto::etcdserverpb::lease_server::LeaseServer;
use tidb_proto::etcdserverpb::watch_server::WatchServer;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::service::Routes;

pub use crate::service::Call;
pub use tonic::Status;

use crate::service::{Member, Service};

/// Go `integration.ClusterV3` of one member.
pub struct ClusterV3 {
    endpoint: String,
    member: Arc<Member>,
    runtime: Mutex<Option<tokio::runtime::Runtime>>,
}

impl ClusterV3 {
    /// Go `integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})`.
    ///
    /// # Panics
    ///
    /// Panics when loopback has no port to listen on.
    #[must_use]
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("etcd-member")
            .enable_all()
            .build()
            .expect("the etcd member's runtime starts");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("loopback has a free port");
        listener.set_nonblocking(true).expect("the listener is a socket");
        let endpoint = listener.local_addr().expect("a bound listener has an address").to_string();
        let member = Arc::new(Member::default());
        let handlers = Arc::clone(&member);
        let services = Routes::new(KvServer::new(Service(Arc::clone(&member))))
            .add_service(WatchServer::new(Service(Arc::clone(&member))))
            .add_service(LeaseServer::new(Service(Arc::clone(&member))))
            .into_axum_router()
            .fallback(move |uri: axum::http::Uri| {
                let page = handlers.page(uri.path());
                async move { page.ok_or(axum::http::StatusCode::NOT_FOUND) }
            });
        let server = tonic::transport::Server::builder().accept_http1(true).add_routes(Routes::from(services));
        runtime.spawn(async move {
            let listener = tokio::net::TcpListener::from_std(listener).expect("the runtime drives sockets");
            let _ = server.serve_with_incoming(TcpListenerStream::new(listener)).await;
        });
        runtime.spawn(Arc::clone(&member).revoke_expired_leases());
        Self {
            endpoint,
            member,
            runtime: Mutex::new(Some(runtime)),
        }
    }

    /// Go `cluster.Members[0].GRPCURL()`, as `host:port`.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Go `cluster.RandClient()`: a client of its own.
    ///
    /// # Panics
    ///
    /// Panics when the client cannot start.
    #[must_use]
    pub fn client(&self) -> Arc<EtcdClient> {
        static IO: std::sync::OnceLock<tidb_pd_client::IoRuntime> = std::sync::OnceLock::new();
        let io = IO.get_or_init(|| tidb_pd_client::IoRuntime::new(2, "etcd-integration-io").unwrap());
        Arc::new(EtcdClient::connect([&self.endpoint], Duration::from_secs(5), io.clone()).expect("the etcd client starts"))
    }

    /// How many watches the member serves, which tells a test that one it
    /// started elsewhere is in place.
    #[must_use]
    pub fn watchers(&self) -> usize {
        self.member.store().watchers()
    }

    /// Shows `interceptor` each request before the member serves it, with the
    /// time its caller gives it. An error is the member's answer. It may block,
    /// and may itself be a client of the member.
    pub fn intercept(&self, interceptor: impl Fn(Call<'_>, Option<Duration>) -> Result<(), Status> + Send + Sync + 'static) {
        self.member.set_interceptor(Some(Arc::new(interceptor)));
    }

    /// Go `embed.Config.UserHandlers`: the member answers HTTP requests of
    /// `path` with `page`, as PD's member serves PD's API.
    pub fn handle(&self, path: &str, page: &str) {
        self.member.set_page(path, page);
    }

    /// Go `cluster.Terminate(t)`: the member stops serving, its connections
    /// are cut.
    pub fn terminate(&self) {
        let runtime = self.runtime.lock().unwrap_or_else(|error| error.into_inner()).take();
        if let Some(runtime) = runtime {
            runtime.shutdown_background();
        }
    }
}

impl Drop for ClusterV3 {
    fn drop(&mut self) {
        self.terminate();
    }
}
