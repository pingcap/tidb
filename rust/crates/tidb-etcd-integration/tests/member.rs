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

//! The member as the server's own etcd client meets it.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use std::io::{Read as _, Write as _};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tidb_etcd_integration::{Call, ClusterV3, Status};
use tidb_gocontext::Context;
use tidb_pd_client::WatchOptions;

#[test]
fn keys_transactions_and_prefixes() {
    let cluster = ClusterV3::new();
    let client = cluster.client();
    assert_eq!(client.get(b"/a").unwrap(), None);
    assert!(client.create(b"/a", b"1").unwrap());
    assert!(!client.create(b"/a", b"2").unwrap());
    assert!(!client.compare_value_and_put(b"/a", b"2", b"3").unwrap());
    assert!(client.compare_value_and_put(b"/a", b"1", b"3").unwrap());
    client.put(b"/a/b", b"4").unwrap();
    client.put(b"/b", b"5").unwrap();
    assert_eq!(
        client.get_prefix(b"/a").unwrap(),
        [(b"/a".to_vec(), b"3".to_vec()), (b"/a/b".to_vec(), b"4".to_vec())]
    );
    assert_eq!(client.delete_count(b"/a").unwrap(), 1);
    assert_eq!(client.delete_count(b"/a").unwrap(), 0);
    // Another client reads the same member.
    assert_eq!(cluster.client().get(b"/a/b").unwrap(), Some(b"4".to_vec()));
}

#[test]
fn a_watch_hears_each_change_of_its_key_in_order() {
    let cluster = ClusterV3::new();
    let client = cluster.client();
    let (ctx, cancel) = Context::with_cancel(&Context::background());
    let changes = client.watch(&ctx, "/a", WatchOptions::default());
    while cluster.watchers() == 0 {
        std::thread::yield_now();
    }
    client.put(b"/b", b"0").unwrap();
    client.put(b"/a", b"1").unwrap();
    client.delete(b"/a").unwrap();
    let put = changes.recv().unwrap();
    assert_eq!(put.events.len(), 1);
    assert_eq!((put.events[0].value.as_slice(), put.events[0].deleted), (b"1".as_slice(), false));
    let deleted = changes.recv().unwrap();
    assert!(deleted.events[0].deleted);
    cancel.cancel();
}

#[test]
fn an_unrenewed_lease_takes_its_keys_with_it() {
    let cluster = ClusterV3::new();
    let client = cluster.client();
    let (ctx, cancel) = Context::with_cancel(&Context::background());
    let changes = client.watch(&ctx, "/leased", WatchOptions::default());
    while cluster.watchers() == 0 {
        std::thread::yield_now();
    }
    let (lease, ttl) = client.lease_grant(1).unwrap();
    assert_eq!(ttl, 1);
    client.put_with_lease(b"/leased", b"1", lease).unwrap();
    assert_eq!(client.lease_keep_alive_once(lease).unwrap(), 1);
    assert!(!changes.recv().unwrap().events[0].deleted);
    assert!(changes.recv().unwrap().events[0].deleted);
    assert_eq!(client.get(b"/leased").unwrap(), None);
    assert!(client.put_with_lease(b"/leased", b"1", lease).is_err());
    cancel.cancel();
}

#[test]
fn a_terminated_member_answers_no_one() {
    let cluster = ClusterV3::new();
    let client = cluster.client();
    client.put(b"/a", b"1").unwrap();
    cluster.terminate();
    assert!(client.get_with_timeout(b"/a", std::time::Duration::from_millis(500)).is_err());
}

#[test]
fn an_interceptor_sees_each_request_and_may_refuse_it() {
    let cluster = ClusterV3::new();
    let (client, own) = (cluster.client(), cluster.client());
    let gets = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&gets);
    cluster.intercept(move |call, timeout| match call {
        Call::Range(request) => {
            seen.lock().unwrap().push((request.key.clone(), timeout));
            Ok(())
        }
        Call::Put(request) if request.key == b"/refused" => Err(Status::unavailable("not now")),
        // It may be a client of the member itself.
        Call::DeleteRange(_) => {
            own.put(b"/deleting", b"1").unwrap();
            Ok(())
        }
        _ => Ok(()),
    });
    assert_eq!(client.get_with_timeout(b"/a", Duration::from_secs(1)).unwrap(), None);
    assert_eq!(*gets.lock().unwrap(), [(b"/a".to_vec(), Some(Duration::from_secs(1)))]);
    let refused = client.put(b"/refused", b"1").unwrap_err().to_string();
    assert!(refused.contains("not now"), "{refused}");
    client.put(b"/a", b"1").unwrap();
    client.delete(b"/a").unwrap();
    assert!(client.get(b"/deleting").unwrap().is_some());
}

#[test]
fn a_member_serves_pages_beside_grpc() {
    let cluster = ClusterV3::new();
    cluster.handle("/pd/api/v1/config", "{}");
    let get = |path: &str| {
        let mut stream = std::net::TcpStream::connect(cluster.endpoint()).unwrap();
        write!(stream, "GET {path} HTTP/1.1\r\nHost: pd\r\nConnection: close\r\n\r\n").unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        answer
    };
    let page = get("/pd/api/v1/config");
    assert!(page.starts_with("HTTP/1.1 200 OK\r\n") && page.ends_with("\r\n\r\n{}"), "{page}");
    assert!(get("/other").starts_with("HTTP/1.1 404 "));
    assert_eq!(cluster.client().get(b"/a").unwrap(), None);
}
