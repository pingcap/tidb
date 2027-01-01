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

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http_body::{Body as _, Frame};
use hyper::{HeaderMap, Request, Response};
use tokio::sync::{mpsc, oneshot, watch};
use tonic::{body::Body, Code, Status};

use super::super::{Dialer, Settings, Slot};

/// A request body that the test feeds.
struct Frames(mpsc::UnboundedReceiver<Result<Frame<Bytes>, Status>>);

impl http_body::Body for Frames {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        self.0.poll_recv(cx)
    }
}

type Call = Pin<Box<dyn Future<Output = Result<Response<Body>, Status>> + Send>>;
type Asked = (h2::RecvStream, h2::server::SendResponse<Bytes>);

/// A call that has sent its first message and is not polled since.
struct Begun {
    slot: &'static Slot,
    ended: Arc<AtomicBool>,
    call: Call,
    messages: mpsc::UnboundedSender<Result<Frame<Bytes>, Status>>,
    asked: Asked,
    server: tokio::task::JoinHandle<()>,
}

fn request(body: Body) -> Request<Body> {
    Request::post("http://localhost/test").body(body).unwrap()
}

fn message(text: &'static str) -> Result<Frame<Bytes>, Status> {
    Ok(Frame::data(Bytes::from_static(text.as_bytes())))
}

async fn begin() -> Begun {
    let (client, server) = tokio::io::duplex(65536);
    let dialer = Dialer::new(Settings {
        origin: "http://localhost".parse().unwrap(),
        tls: None,
        stream_window: None,
        connection_window: None,
        keepalive: Duration::ZERO,
        keepalive_timeout: Duration::ZERO,
        dial_timeout: Duration::from_secs(5),
    });
    let connection = dialer.start(client);
    let (ask, asked) = oneshot::channel::<Asked>();
    // The first request is the test's; every other one is answered at once.
    let server = tokio::spawn(async move {
        let mut peer = h2::server::handshake(server).await.unwrap();
        let mut ask = Some(ask);
        while let Some(Ok((request, mut respond))) = peer.accept().await {
            match ask.take() {
                Some(ask) => drop(ask.send((request.into_body(), respond))),
                None => drop(respond.send_response(Response::new(()), true).unwrap()),
            }
        }
    });
    let connection = connection.await.unwrap();
    let ended = connection.ended.clone();
    let (_, dialed) = watch::channel(Some(Ok(connection)));
    let slot: &'static Slot =
        Box::leak(Box::new(Slot { dialer: Arc::new(dialer), dial: Mutex::new(Some(dialed)) }));
    let (messages, frames) = mpsc::unbounded_channel();
    messages.send(message("first")).unwrap();
    let mut call: Call = Box::pin(slot.send(request(Body::new(Frames(frames)))));
    let first = async {
        let mut asked = asked.await.unwrap();
        assert_eq!(asked.0.data().await.unwrap().unwrap(), "first");
        asked
    };
    let asked = tokio::select! {
        result = &mut call => panic!("not answered yet: {result:?}"),
        asked = first => asked,
    };
    Begun { slot, ended, call, messages, asked, server }
}

/// Another call on the connection: the client has read all that the server
/// sent before its answer.
async fn catch_up(slot: &Slot) {
    slot.send(request(Body::empty())).await.unwrap();
}

/// Answers the call, then closes the stream without reading the rest of the
/// request, as a server does that needs no more of it.
fn answer_early(asked: Asked) {
    let (request, mut respond) = asked;
    let mut send = respond.send_response(Response::new(()), false).unwrap();
    send.send_data(Bytes::from_static(b"answer"), false).unwrap();
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", "7".parse().unwrap());
    send.send_trailers(trailers).unwrap();
    drop(request);
}

async fn finish(call: Call) -> Result<Response<Body>, Status> {
    tokio::time::timeout(Duration::from_secs(5), call).await.expect("the call ends")
}

#[tokio::test]
async fn an_early_answer_is_the_result_of_the_call() {
    for ends in [false, true] {
        let begun = begin().await;
        answer_early(begun.asked);
        catch_up(begun.slot).await;
        // What the client writes now, a message or the end, is refused.
        if ends {
            drop(begun.messages);
        } else {
            begun.messages.send(message("second")).unwrap();
        }
        let mut body = finish(begun.call).await.unwrap().into_body();
        let mut frames = Vec::new();
        while let Some(frame) =
            std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await
        {
            frames.push(frame.unwrap());
            if frames.len() == 2 {
                break;
            }
        }
        assert_eq!(frames[0].data_ref().unwrap(), "answer", "ends: {ends}");
        assert_eq!(frames[1].trailers_ref().unwrap()["grpc-status"], "7", "ends: {ends}");
    }
}

#[tokio::test]
async fn a_failed_body_fails_the_call_with_its_own_status() {
    // The error may come with a message that is not written yet: the stream
    // would refuse the message, but the body failed.
    for (answered, message_first) in [(false, false), (false, true), (true, false), (true, true)] {
        let begun = begin().await;
        let mut kept = Some(begun.asked);
        if answered {
            answer_early(kept.take().unwrap());
            catch_up(begun.slot).await;
        }
        if message_first {
            begun.messages.send(message("second")).unwrap();
        }
        begun.messages.send(Err(Status::data_loss("the source broke"))).unwrap();
        let status = finish(begun.call).await.unwrap_err();
        let case = format!("answered: {answered}, message first: {message_first}");
        assert_eq!(status.code(), Code::DataLoss, "{case}: {status:?}");
        assert_eq!(status.message(), "the source broke", "{case}");
    }
}

#[tokio::test]
async fn a_reset_gives_the_code_of_the_server() {
    let mut begun = begin().await;
    begun.asked.1.send_reset(h2::Reason::ENHANCE_YOUR_CALM);
    catch_up(begun.slot).await;
    begun.messages.send(message("second")).unwrap();
    let status = finish(begun.call).await.unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
}

#[tokio::test]
async fn a_lost_connection_is_unavailable() {
    let begun = begin().await;
    begun.server.abort();
    let _ = begun.server.await;
    drop(begun.asked);
    while !begun.ended.load(Ordering::Acquire) {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    begun.messages.send(message("second")).unwrap();
    let status = finish(begun.call).await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
}
