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

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response as HyperResponse};
use hyper_util::rt::TokioIo;

use super::*;

/// An HTTP/1.1 server on its own tokio runtime (only the peer uses tokio),
/// counting the connections it accepted.
fn serve(
    handler: fn(Request<Bytes>) -> HyperResponse<Full<Bytes>>,
) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&accepted);
    std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(move |request: Request<hyper::body::Incoming>| async move {
                        let (parts, body) = request.into_parts();
                        let body = body.collect().await.unwrap().to_bytes();
                        Ok::<_, std::convert::Infallible>(handler(Request::from_parts(parts, body)))
                    });
                    let _ = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(socket), service).await;
                });
            }
        });
    });
    (addr, accepted)
}

fn echo(request: Request<Bytes>) -> HyperResponse<Full<Bytes>> {
    match request.uri().path() {
        "/redirect" => HyperResponse::builder().status(302).header("location", "/echo").body(Full::new(Bytes::new())).unwrap(),
        "/slow" => {
            std::thread::sleep(Duration::from_millis(300));
            HyperResponse::new(Full::new(Bytes::from_static(b"late")))
        }
        _ => {
            let text = format!(
                "{} {} {} ua={} body={}",
                request.method(),
                request.uri(),
                request.headers().get("x-test").map_or("", |v| v.to_str().unwrap()),
                request.headers().get("user-agent").map_or("", |v| v.to_str().unwrap()),
                String::from_utf8_lossy(request.body()),
            );
            HyperResponse::new(Full::new(Bytes::from(text)))
        }
    }
}

#[test]
fn requests_reuse_one_kept_alive_connection() {
    let (addr, accepted) = serve(echo);
    let client = ClientBuilder::new().build().unwrap();
    assert!(tokio::runtime::Handle::try_current().is_err());
    let first = client.get(format!("http://{addr}/echo?a=1")).header("x-test", "h").send().unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(first.text().unwrap(), "GET /echo?a=1 h ua=Go-http-client/1.1 body=");
    let second = client.post(format!("http://{addr}/echo")).body("payload").send().unwrap();
    assert_eq!(second.text().unwrap(), "POST /echo  ua=Go-http-client/1.1 body=payload");
    assert_eq!(accepted.load(Ordering::SeqCst), 1, "the second request reused the connection");
}

#[test]
fn a_redirect_turns_a_post_into_a_get_as_go_does() {
    let (addr, _) = serve(echo);
    let client = ClientBuilder::new().build().unwrap();
    let response = client.post(format!("http://{addr}/redirect")).body("dropped").send().unwrap();
    assert_eq!(response.url().path(), "/echo");
    assert_eq!(response.text().unwrap(), "GET /echo  ua=Go-http-client/1.1 body=");
}

#[test]
fn the_timeout_ends_a_slow_call_with_gos_message() {
    let (addr, _) = serve(echo);
    let client = ClientBuilder::new().timeout(Duration::from_millis(50)).build().unwrap();
    let error = client.get(format!("http://{addr}/slow")).send().unwrap_err().to_string();
    assert_eq!(
        error,
        format!("Get \"http://{addr}/slow\": context deadline exceeded (Client.Timeout exceeded while awaiting headers)")
    );
}

#[test]
fn a_refused_dial_reads_like_gos_url_error() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let client = ClientBuilder::new().build().unwrap();
    let error = client.get(format!("http://{addr}/x")).send().unwrap_err().to_string();
    assert_eq!(error, format!("Get \"http://{addr}/x\": dial tcp {addr}: connect: connection refused"));
}

#[test]
fn a_call_from_a_goroutine_suspends_it() {
    let (addr, _) = serve(echo);
    let client = ClientBuilder::new().build().unwrap();
    let text = proc::go(1 << 20, move || client.get(format!("http://{addr}/echo")).send().unwrap().text().unwrap())
        .unwrap()
        .join()
        .unwrap();
    assert_eq!(text, "GET /echo  ua=Go-http-client/1.1 body=");
}

/// A server that closes each connection right after its response (without
/// `Connection: close`): the next request still succeeds, on a fresh
/// connection (Go's transport drops or retries the stale one).
#[test]
fn a_server_closed_kept_alive_connection_does_not_fail_the_next_request() {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for _ in 0..4 {
            let Ok((mut stream, _)) = listener.accept() else { return };
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request);
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok");
            let _ = stream.shutdown(std::net::Shutdown::Both);
        }
    });
    let client = ClientBuilder::new().build().unwrap();
    for _ in 0..3 {
        let response = client.get(format!("http://{addr}/")).send().unwrap();
        assert_eq!(response.text().unwrap(), "ok");
    }
}

/// Go `send` authorizes with the URL's user info, decoded, unless the caller
/// did; `stripPassword` keeps the password out of an error.
#[test]
fn a_urls_user_info_authorizes_and_stays_out_of_errors() {
    fn authorization(request: Request<Bytes>) -> HyperResponse<Full<Bytes>> {
        let value = request.headers().get("authorization").map_or("", |v| v.to_str().unwrap());
        HyperResponse::new(Full::new(Bytes::from(format!("{} {value}", request.uri()))))
    }
    let (addr, _) = serve(authorization);
    let client = ClientBuilder::new().build().unwrap();
    // base64("us er:p@ss")
    let answer = client.get(format!("http://us%20er:p%40ss@{addr}/a")).send().unwrap().text().unwrap();
    assert_eq!(answer, "/a Basic dXMgZXI6cEBzcw==");
    let answer = client.get(format!("http://u:p@{addr}/a")).header("authorization", "own").send().unwrap().text().unwrap();
    assert_eq!(answer, "/a own");

    let error = client.get("http://u:secret@127.0.0.1:1/a").send().unwrap_err().to_string();
    assert!(error.starts_with("Get \"http://u:***@127.0.0.1:1/a\": "), "{error}");
}
