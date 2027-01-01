// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The client's HTTP service boundary. Tonic still owns the gRPC codec,
//! metadata, compression, framing and streaming. A server embedding this
//! client supplies its own HTTP/2 connection driver, which then carries every
//! connection the client opens: TiKV's, PD's, etcd's and the store health
//! probes' (grpc-go's `ClientConn` for all of them in client-go and the PD
//! client).

use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;

use futures::future::BoxFuture;
use tonic::body::Body;
use tonic::codegen::{http, Service, StdError};

use super::Job;

/// All settings for one pool slot.
pub struct Settings {
    pub origin: http::Uri,
    pub tls: Option<rustls::ClientConfig>,
    pub keepalive: Duration,
    pub keepalive_timeout: Duration,
    pub stream_window: Option<u32>,
    pub connection_window: Option<u32>,
    pub dial_timeout: Duration,
}

pub struct Transport {
    /// A connection dialed now, for a pool that takes over from one in use:
    /// a thread's own, which the store's serves until then.
    pub connect: fn(Settings) -> BoxFuture<'static, crate::Result<Channel>>,
    /// A connection dialed by its first call and redialed by the first call
    /// after it ends (grpc-go's non-blocking `DialContext`): a store's
    /// (client-go `connPool.Init`) and the PD client's
    /// (`grpcutil.GetClientConn`).
    pub connect_lazy: fn(Settings) -> Channel,
    pub spawn: fn(Job),
    pub sleep: fn(Duration) -> Job,
}

static TRANSPORT: OnceLock<Transport> = OnceLock::new();

/// Install once, before opening the first store.
pub fn install(transport: Transport) {
    let _ = TRANSPORT.set(transport);
}

pub(crate) fn shared() -> Option<&'static Transport> {
    TRANSPORT.get()
}

pub(crate) fn spawn(future: impl std::future::Future<Output = ()> + Send + 'static) {
    match shared() {
        Some(transport) => (transport.spawn)(Box::pin(future)),
        None => drop(crate::go::spawn(future)),
    }
}

pub type Response = BoxFuture<'static, Result<http::Response<Body>, StdError>>;

/// A clonable HTTP service for the generated TiKV and debug stubs.
#[derive(Clone)]
pub enum Channel {
    Tonic(tonic::transport::Channel),
    Shared(Arc<dyn Fn(http::Request<Body>) -> Response + Send + Sync>),
    /// An embedder's channel that also opens bidirectional streams on its
    /// own HTTP/2 connection for the client to drive itself
    /// ([`super::grpc_stream`]): BatchCommands writes and reads them with no
    /// task between it and the connection.
    Streams {
        call: Arc<dyn Fn(http::Request<Body>) -> Response + Send + Sync>,
        open: Arc<dyn Fn(http::Request<()>) -> super::grpc_stream::RawOpen + Send + Sync>,
    },
}

impl std::fmt::Debug for Channel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Tonic(channel) => channel.fmt(f),
            Self::Shared(_) => f.write_str("Channel::Shared"),
            Self::Streams { .. } => f.write_str("Channel::Streams"),
        }
    }
}

impl Channel {
    /// This channel, with `name: value` in the headers of every call and raw
    /// stream (`metadata.AppendToOutgoingContext` before each of them).
    pub(crate) fn with_header(self, name: http::HeaderName, value: http::HeaderValue) -> Self {
        self.intercepted(move |_, headers| {
            headers.insert(name.clone(), value.clone());
            Ok(())
        })
    }

    /// This channel, with `intercept` asked about every call and raw stream
    /// first, by its method's path (`grpc.WithChainUnaryInterceptor` and
    /// `grpc.WithChainStreamInterceptor`): a status it answers ends the call
    /// before anything is sent.
    pub(crate) fn intercepted(
        self,
        intercept: impl Fn(&str, &mut http::HeaderMap) -> Result<(), tonic::Status> + Clone + Send + Sync + 'static,
    ) -> Self {
        fn apply<B>(
            intercept: &impl Fn(&str, &mut http::HeaderMap) -> Result<(), tonic::Status>,
            req: &mut http::Request<B>,
        ) -> Result<(), tonic::Status> {
            let path = req.uri().path().to_owned();
            intercept(&path, req.headers_mut())
        }
        let shared = move |send: Arc<dyn Fn(http::Request<Body>) -> Response + Send + Sync>,
                           intercept: _| {
            let call = move |mut req: http::Request<Body>| -> Response {
                match apply(&intercept, &mut req) {
                    Ok(()) => send(req),
                    Err(status) => Box::pin(std::future::ready(Err(status.into()))),
                }
            };
            Arc::new(call) as Arc<dyn Fn(http::Request<Body>) -> Response + Send + Sync>
        };
        match self {
            Self::Tonic(channel) => {
                let send = Arc::new(move |req| -> Response {
                    let mut channel = channel.clone();
                    Box::pin(async move {
                        std::future::poll_fn(|cx| channel.poll_ready(cx)).await?;
                        channel.call(req).await.map_err(Into::into)
                    })
                });
                Self::Shared(shared(send, intercept))
            }
            Self::Shared(send) => Self::Shared(shared(send, intercept)),
            Self::Streams { call, open } => Self::Streams {
                call: shared(call, intercept.clone()),
                open: Arc::new(move |mut req| match apply(&intercept, &mut req) {
                    Ok(()) => open(req),
                    Err(status) => Box::pin(std::future::ready(Err(status))),
                }),
            },
        }
    }

    /// The channel's raw stream opener, when it has one.
    pub(crate) fn raw_streams(
        &self,
    ) -> Option<&Arc<dyn Fn(http::Request<()>) -> super::grpc_stream::RawOpen + Send + Sync>> {
        match self {
            Self::Streams { open, .. } => Some(open),
            Self::Tonic(_) | Self::Shared(_) => None,
        }
    }
}

impl From<tonic::transport::Channel> for Channel {
    fn from(channel: tonic::transport::Channel) -> Self {
        Self::Tonic(channel)
    }
}

impl Service<http::Request<Body>> for Channel {
    type Response = http::Response<Body>;
    type Error = StdError;
    type Future = Response;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StdError>> {
        match self {
            Self::Tonic(channel) => channel.poll_ready(cx).map_err(Into::into),
            Self::Shared(_) | Self::Streams { .. } => Poll::Ready(Ok(())),
        }
    }

    fn call(&mut self, req: http::Request<Body>) -> Response {
        match self {
            Self::Tonic(channel) => {
                let response = channel.call(req);
                Box::pin(async move { response.await.map_err(Into::into) })
            }
            Self::Shared(send) | Self::Streams { call: send, .. } => send(req),
        }
    }
}

/// The embedder's timer for the caller: the shared transport's, else the
/// spawner's when the caller runs on one of the embedder's goroutines. A
/// goroutine's waits never need a tokio runtime to be current.
fn embedder_sleep() -> Option<fn(Duration) -> Job> {
    shared().map(|transport| transport.sleep).or_else(|| super::spawner().map(|spawner| spawner.sleep))
}

/// The standalone client continues to use Tokio's clock, including in
/// tests with paused time.
pub(crate) fn sleep_until(at: tokio::time::Instant) -> Job {
    match embedder_sleep() {
        Some(sleep) => sleep(at.saturating_duration_since(tokio::time::Instant::now())),
        None => Box::pin(tokio::time::sleep_until(at)),
    }
}

/// `tokio::time::sleep` on the embedder's timers when there are any.
pub(crate) fn sleep(duration: Duration) -> Job {
    match embedder_sleep() {
        Some(sleep) => sleep(duration),
        None => Box::pin(tokio::time::sleep(duration)),
    }
}

/// `tokio::time::timeout_at` on the embedder's timers when there are any.
pub(crate) async fn timeout_at<F: std::future::Future>(
    deadline: tokio::time::Instant,
    future: F,
) -> Result<F::Output, ()> {
    match embedder_sleep() {
        Some(_) => timeout(deadline.saturating_duration_since(tokio::time::Instant::now()), future).await,
        None => tokio::time::timeout_at(deadline, future).await.map_err(|_| ()),
    }
}

pub(crate) async fn timeout<F: std::future::Future>(
    duration: Duration,
    future: F,
) -> Result<F::Output, ()> {
    match embedder_sleep() {
        Some(sleep) => tokio::select! {
            biased;
            output = future => Ok(output),
            () = sleep(duration) => Err(()),
        },
        None => tokio::time::timeout(duration, future).await.map_err(|_| ()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Interceptors run before the call, outermost first, and a status one
    /// answers is the call's own error.
    #[tokio::test]
    async fn an_interceptor_refuses_a_call_before_it_is_sent() {
        let sent = Arc::new(AtomicUsize::new(0));
        let backend = Channel::Shared(Arc::new({
            let sent = Arc::clone(&sent);
            move |_| {
                sent.fetch_add(1, Ordering::SeqCst);
                Box::pin(std::future::ready(Err(tonic::Status::unavailable("forwarded").into())))
            }
        }));
        let channel = backend.intercepted(|path, _| {
            if path.ends_with("/KvPrewrite") {
                Err(tonic::Status::permission_denied("blocked"))
            } else {
                Ok(())
            }
        });
        let mut client = crate::proto::tikvpb::tikv_client::TikvClient::new(channel);
        let refused = client.kv_prewrite(crate::proto::kvrpcpb::PrewriteRequest::default()).await.unwrap_err();
        assert_eq!((refused.code(), sent.load(Ordering::SeqCst)), (tonic::Code::PermissionDenied, 0));
        let forwarded = client.kv_get(crate::proto::kvrpcpb::GetRequest::default()).await.unwrap_err();
        assert_eq!((forwarded.code(), sent.load(Ordering::SeqCst)), (tonic::Code::Unavailable, 1));
    }
}
