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

use super::*;

// Tonic's client encoder returns the end on the poll after the data.
// An open request stream can instead return Pending between messages.
struct Frames(tokio::sync::mpsc::UnboundedReceiver<http_body::Frame<Bytes>>);

impl http_body::Body for Frames {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, Status>>> {
        self.0.poll_recv(cx).map(|frame| frame.map(Ok))
    }
}

async fn stream() -> (h2::SendStream<Bytes>, h2::RecvStream, h2::client::ResponseFuture) {
    let (client, server) = tokio::io::duplex(65536);
    let (mut client, driver) = h2::client::handshake(client).await.unwrap();
    tokio::spawn(driver);
    let mut peer = h2::server::handshake(server).await.unwrap();
    let request = Request::post("http://localhost/test").body(()).unwrap();
    let (response, send) = client.send_request(request, false).unwrap();
    let (request, respond) = peer.accept().await.unwrap().unwrap();
    tokio::spawn(async move {
        let _respond = respond;
        while peer.accept().await.is_some() {}
    });
    (send, request.into_body(), response)
}

#[tokio::test]
async fn unary_data_ends_the_request_without_a_second_frame() {
    let (send, mut recv, _response) = stream().await;
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tx.send(http_body::Frame::data(Bytes::from_static(b"query"))).unwrap();
    drop(tx);
    send_body(Body::new(Frames(rx)), send).await.unwrap();
    assert_eq!(recv.data().await.unwrap().unwrap(), "query");
    assert!(recv.data().await.is_none(), "extra DATA after the unary message");
}

#[tokio::test]
async fn streaming_data_reaches_the_peer_before_the_next_message() {
    let (send, mut recv, _response) = stream().await;
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let writer = tokio::spawn(send_body(Body::new(Frames(rx)), send));
    tx.send(http_body::Frame::data(Bytes::from_static(b"first"))).unwrap();
    let first = tokio::time::timeout(Duration::from_secs(5), recv.data()).await.unwrap();
    assert_eq!(first.unwrap().unwrap(), "first");
    assert!(!recv.is_end_stream());
    tx.send(http_body::Frame::data(Bytes::from_static(b"second"))).unwrap();
    let mut trailers = hyper::HeaderMap::new();
    trailers.insert("x-test", header::HeaderValue::from_static("end"));
    tx.send(http_body::Frame::trailers(trailers.clone())).unwrap();
    writer.await.unwrap().unwrap();
    assert_eq!(recv.data().await.unwrap().unwrap(), "second");
    assert!(recv.data().await.is_none());
    assert_eq!(recv.trailers().await.unwrap().unwrap(), trailers);
}
