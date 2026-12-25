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

//! etcd v3 calls on the goroutine runtime: Go clientv3's `KV`, `Lease` and
//! `Watch` RPCs, made with the generated `etcdserverpb` stubs over a
//! [`tidb_grpc_transport`] connection, the one every gRPC client of the
//! server dials with. Nothing here needs a tokio runtime: the connection's
//! reader, keepalive and timers are goroutines and goroutine timers.

use std::time::Duration;

use futures::Stream;
use tidb_proto::etcdserverpb::{
    compare::{CompareResult, CompareTarget, TargetUnion},
    kv_client::KvClient,
    lease_client::LeaseClient,
    request_op::Request as Op,
    watch_client::WatchClient,
    Compare, DeleteRangeRequest, PutRequest, RangeRequest, RequestOp,
};
use tikv_client::go::transport::{Channel, Settings, Tls};
use tonic::{Request, Status};

use crate::ClusterSecurity;

/// grpc-go's keepalive as TiDB configures etcd's (`pkg/store/etcd.go`:
/// `GrpcKeepAliveTime` / `GrpcKeepAliveTimeout`, 10 s and 3 s by default).
const KEEPALIVE: Duration = Duration::from_secs(10);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(3);

/// One connection to one etcd endpoint, and the deadline each unary call on
/// it carries (Go's per-call `context.WithTimeout`). A stream's connection
/// has none: a `grpc-timeout` bounds the whole stream.
#[derive(Clone)]
pub(crate) struct Connection {
    channel: Channel,
    timeout: Option<Duration>,
}

impl Connection {
    /// Dials `endpoint` (an `http://` or `https://` URL), waiting at most
    /// `dial_timeout`.
    pub(crate) async fn connect(
        endpoint: &str,
        security: &ClusterSecurity,
        dial_timeout: Duration,
        timeout: Option<Duration>,
    ) -> Result<Self, Status> {
        let tls = transport_tls(security)?;
        let origin = origin(endpoint, tls.is_some())
            .parse()
            .map_err(|error: tonic::codegen::http::uri::InvalidUri| Status::invalid_argument(error.to_string()))?;
        let channel = tidb_grpc_transport::connect(Settings {
            origin,
            tls,
            keepalive: KEEPALIVE,
            keepalive_timeout: KEEPALIVE_TIMEOUT,
            stream_window: None,
            connection_window: None,
            dial_timeout,
        })
        .await
        .map_err(|error| match error {
            tikv_client::Error::GrpcAPI(status) => status,
            other => Status::unavailable(other.to_string()),
        })?;
        Ok(Self { channel, timeout })
    }

    /// Set the deadline on a call's clone only. The cached channel also
    /// carries watches and lease sessions that must outlive this call.
    pub(crate) fn with_call_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// A request carrying this connection's call deadline.
    pub(crate) fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        if let Some(timeout) = self.timeout {
            request.set_timeout(timeout);
        }
        request
    }

    pub(crate) fn kv(&self) -> KvClient<Channel> {
        KvClient::new(self.channel.clone())
    }

    pub(crate) fn lease(&self) -> LeaseClient<Channel> {
        LeaseClient::new(self.channel.clone())
    }

    pub(crate) fn watch(&self) -> WatchClient<Channel> {
        WatchClient::new(self.channel.clone())
    }
}

/// The URL dialed for `endpoint`: its authority, with the scheme the
/// cluster security decides (Go's `ToTLSConfig`), not the one it was
/// advertised with.
pub(crate) fn origin(endpoint: &str, tls: bool) -> String {
    let authority = endpoint
        .strip_prefix("http://")
        .or_else(|| endpoint.strip_prefix("https://"))
        .unwrap_or(endpoint);
    let scheme = if tls { "https" } else { "http" };
    format!("{scheme}://{authority}")
}

/// The PEM material [`ClusterSecurity`] points at, read as Go's
/// `ToTLSConfig` reads it; `None` when the cluster is plaintext.
fn transport_tls(security: &ClusterSecurity) -> Result<Option<Tls>, Status> {
    security
        .transport_tls()
        .map_err(|error| Status::invalid_argument(error.to_string()))
}

/// clientv3 `GetPrefixRangeEnd`: the first key past every key that starts
/// with `prefix`; the whole keyspace (`"\0"`) when no such key exists.
pub(crate) fn prefix_end(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < 0xff {
            end.push(last + 1);
            return end;
        }
    }
    vec![0]
}

/// clientv3 `WithPrefix` on `key`: `(key, range_end)`; an empty prefix is
/// every key (`"\0"`, `"\0"`).
pub(crate) fn prefix_range(key: &[u8]) -> (Vec<u8>, Vec<u8>) {
    if key.is_empty() {
        return (vec![0], vec![0]);
    }
    (key.to_vec(), prefix_end(key))
}

/// `KV.Range` of `[key, range_end)` (one key when `range_end` is empty).
pub(crate) fn range(key: Vec<u8>, range_end: Vec<u8>, limit: i64) -> RangeRequest {
    RangeRequest {
        key,
        range_end,
        limit,
        ..RangeRequest::default()
    }
}

/// `KV.Put`, with `lease` attached when it is not zero.
pub(crate) fn put(key: Vec<u8>, value: Vec<u8>, lease: i64) -> PutRequest {
    PutRequest {
        key,
        value,
        lease,
        ..PutRequest::default()
    }
}

/// `KV.DeleteRange` of `[key, range_end)` (one key when `range_end` is empty).
pub(crate) fn delete(key: Vec<u8>, range_end: Vec<u8>) -> DeleteRangeRequest {
    DeleteRangeRequest {
        key,
        range_end,
        ..DeleteRangeRequest::default()
    }
}

pub(crate) fn put_op(key: Vec<u8>, value: Vec<u8>, lease: i64) -> RequestOp {
    RequestOp {
        request: Some(Op::RequestPut(put(key, value, lease))),
    }
}

pub(crate) fn get_op(key: Vec<u8>) -> RequestOp {
    RequestOp {
        request: Some(Op::RequestRange(range(key, Vec::new(), 0))),
    }
}

pub(crate) fn delete_op(key: Vec<u8>) -> RequestOp {
    RequestOp {
        request: Some(Op::RequestDeleteRange(delete(key, Vec::new()))),
    }
}

/// clientv3 `Compare(CreateRevision(key), "=", revision)`.
pub(crate) fn create_revision_is(key: Vec<u8>, revision: i64) -> Compare {
    compare(key, CompareTarget::Create, TargetUnion::CreateRevision(revision))
}

/// clientv3 `Compare(ModRevision(key), "=", revision)`.
pub(crate) fn mod_revision_is(key: Vec<u8>, revision: i64) -> Compare {
    compare(key, CompareTarget::Mod, TargetUnion::ModRevision(revision))
}

/// clientv3 `Compare(Value(key), "=", value)`.
pub(crate) fn value_is(key: Vec<u8>, value: Vec<u8>) -> Compare {
    compare(key, CompareTarget::Value, TargetUnion::Value(value))
}

fn compare(key: Vec<u8>, target: CompareTarget, value: TargetUnion) -> Compare {
    Compare {
        result: CompareResult::Equal as i32,
        target: target as i32,
        key,
        target_union: Some(value),
        range_end: Vec::new(),
    }
}

/// A request stream that sends `first`, then stays open: closing a watch's
/// send half would end it, as clientv3 keeps its stream's sender for the
/// watch's life.
pub(crate) fn open_stream<T: Send + 'static>(first: T) -> impl Stream<Item = T> + Send + 'static {
    use futures::StreamExt;
    futures::stream::once(std::future::ready(first)).chain(futures::stream::pending())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_end_matches_clientv3() {
        assert_eq!(prefix_end(b"/tidb/"), b"/tidb0".to_vec());
        assert_eq!(prefix_end(b"a\xff"), b"b".to_vec());
        assert_eq!(prefix_end(b"\xff\xff"), vec![0]);
        assert_eq!(prefix_range(b""), (vec![0], vec![0]));
    }
}
