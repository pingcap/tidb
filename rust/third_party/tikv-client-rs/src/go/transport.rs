// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The store's HTTP service boundary. Tonic still owns the gRPC codec,
//! metadata, compression, framing and streaming. A server embedding this
//! client can supply a different HTTP/2 connection driver.

use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;

use futures::future::BoxFuture;
use tonic::body::Body;
use tonic::codegen::{http, Service, StdError};

use super::Job;

/// All settings for one pool slot. TLS material is never logged.
pub struct Settings {
    pub origin: http::Uri,
    pub tls: Option<Tls>,
    pub keepalive: Duration,
    pub keepalive_timeout: Duration,
    pub stream_window: Option<u32>,
    pub connection_window: Option<u32>,
    pub dial_timeout: Duration,
}

/// PEM-encoded CA and optional client certificate and key.
pub struct Tls {
    pub ca: Vec<u8>,
    pub identity: Option<(Vec<u8>, Vec<u8>)>,
}

/// A connected byte stream of the embedder's.
pub trait Io: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static> Io for T {}

/// Opens a TCP connection to an origin's host and port.
pub type DialFn = fn(http::Uri) -> BoxFuture<'static, std::io::Result<Box<dyn Io>>>;

pub struct Transport {
    pub connect: fn(Settings) -> BoxFuture<'static, crate::Result<Channel>>,
    /// The embedder's sockets for the channels tonic still drives itself
    /// (the PD client's): their readiness comes from the embedder's poller,
    /// on the threads that run the client, not from a tokio reactor on
    /// threads of its own. tonic adds TLS over the stream when the endpoint
    /// asks for it.
    pub dial: DialFn,
    pub spawn: fn(Job),
    /// Only for blocking file reads when loading a TLS identity.
    pub background: fn() -> crate::Result<tokio::runtime::Handle>,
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

/// tonic's connector over the embedder's [`Transport::dial`].
#[derive(Clone, Copy)]
pub(crate) struct Dial(DialFn);

/// The connector for a tonic channel, when an embedder supplies sockets.
pub(crate) fn dial() -> Option<Dial> {
    shared().map(|transport| Dial(transport.dial))
}

impl Service<http::Uri> for Dial {
    type Response = hyper_util::rt::TokioIo<Box<dyn Io>>;
    type Error = std::io::Error;
    type Future = BoxFuture<'static, std::io::Result<Self::Response>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, origin: http::Uri) -> Self::Future {
        let dial = self.0;
        Box::pin(async move { dial(origin).await.map(hyper_util::rt::TokioIo::new) })
    }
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

impl Channel {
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
