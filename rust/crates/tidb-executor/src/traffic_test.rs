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

//! Go `pkg/executor/traffic_test.go`.

use std::io::{BufRead, BufReader, Read, Write};
use std::sync::mpsc::{channel, Receiver};

use super::*;

/// A logger, and what it logged.
fn logged() -> (Logger, std::sync::Arc<tidb_log::MemorySink>) {
    let sink = std::sync::Arc::new(tidb_log::MemorySink::default());
    let config = tidb_log::Config { level: "info".to_owned(), disable_timestamp: true, ..Default::default() };
    (tidb_log::init_test_logger(sink.clone(), &config).unwrap().0, sink)
}

/// Go `mockHTTPHandler`: one TiProxy answering `status` and `body`, and the
/// requests it saw as (method, path, form).
struct Proxy {
    addr: String,
    requests: Receiver<(String, String, tidb_go_url::Values)>,
}

fn run_server(status: u16, body: String) -> Proxy {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (sender, requests) = channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut reader = BufReader::new(stream.unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let mut words = line.split_whitespace().map(str::to_owned);
            let (method, path) = (words.next().unwrap(), words.next().unwrap());
            let mut length = 0;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                if header.trim().is_empty() {
                    break;
                }
                if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut form = vec![0; length];
            reader.read_exact(&mut form).unwrap();
            write!(
                reader.get_mut(),
                "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
            if sender.send((method, path, tidb_go_url::parse_query(form).0)).is_err() {
                return;
            }
        }
    });
    Proxy { addr, requests }
}

fn form(pairs: &[(&str, &str)]) -> tidb_go_url::Values {
    let mut form = tidb_go_url::Values::default();
    for (key, value) in pairs {
        form.add(*key, *value);
    }
    form
}

fn message(error: &DriverError) -> String {
    error.to_string()
}

/// Go `TestTrafficForm`. An integer speed is no `*types.MyDecimal`, so Go's
/// builder drops it.
#[test]
fn test_traffic_form() {
    let (logger, log) = logged();
    let proxy = run_server(200, String::new());
    let addrs = [proxy.addr.clone()];
    let ctx = Context::background();
    let check = |method: &str, path: &str, expected: &[(&str, &str)], has_start_time: bool| {
        let (seen_method, seen_path, mut seen) = proxy.requests.recv().unwrap();
        assert_eq!((seen_method.as_str(), seen_path.as_str()), (method, path));
        assert_eq!(!seen.get("start-time").is_empty(), has_start_time);
        seen.del("start-time");
        assert_eq!(seen, form(expected));
    };

    let options = [
        TrafficCaptureOption::Duration("1s".into()),
        TrafficCaptureOption::EncryptionMethod("aes".into()),
        TrafficCaptureOption::Compress(false),
    ];
    traffic_capture(&logger, &addrs, capture_args("/tmp", &options)).unwrap();
    let expected = [("output", "/tmp"), ("duration", "1s"), ("encrypt-method", "aes"), ("compress", "false")];
    check("POST", CAPTURE_PATH, &expected, true);

    let options = |speed: &str| {
        [
            TrafficReplayOption::User("root".into()),
            TrafficReplayOption::Password("123456".into()),
            TrafficReplayOption::Speed(speed.into()),
            TrafficReplayOption::ReadOnly(true),
        ]
    };
    assert_eq!(traffic_replay(&ctx, &logger, &addrs, replay_args("/tmp", &options("1.0")), None).unwrap(), None);
    let expected =
        [("input", "/tmp"), ("username", "root"), ("password", "123456"), ("speed", "1.0"), ("readonly", "true")];
    check("POST", REPLAY_PATH, &expected, true);
    assert_eq!(replay_args("/tmp", &options("2")).get("speed"), None);

    traffic_cancel(&logger, &addrs, true, true).unwrap();
    check("POST", CANCEL_PATH, &[], false);
    // Go `TestTrafficPrivilege`.
    traffic_cancel(&logger, &addrs, true, false).unwrap();
    check("POST", CANCEL_PATH, &[("type", "capture")], false);
    traffic_cancel(&logger, &addrs, false, true).unwrap();
    check("POST", CANCEL_PATH, &[("type", "replay")], false);
    let succeeds = |path: &str| format!("[\"traffic request to tiproxy succeeds\"] [addrs=\"[{}]\"] [path={path}]", addrs[0]);
    let lines = log.string();
    for (path, count) in [(CAPTURE_PATH, 1), (REPLAY_PATH, 1), (CANCEL_PATH, 3)] {
        assert_eq!(lines.matches(&succeeds(path)).count(), count, "{lines}");
    }
}

/// Go `TestTrafficError`.
#[test]
fn test_traffic_error() {
    let (logger, log) = logged();
    assert!(message(&get_tiproxy_addrs(&[]).unwrap_err()).contains("no tiproxy server found"));
    let server = |server_type: &str| ClusterServer {
        server_type: server_type.to_owned(),
        status_address: format!("{server_type}:1"),
        ..ClusterServer::default()
    };
    assert_eq!(get_tiproxy_addrs(&[server("tidb"), server("tiproxy")]).unwrap(), ["tiproxy:1"]);

    let args = |dir: &str| capture_args(dir, &[TrafficCaptureOption::Duration("1s".into())]);
    let closed = ["127.0.0.1:0".to_owned()];
    let error = traffic_capture(&logger, &closed, args("test://tmp  ?")).unwrap_err();
    assert!(message(&error).contains("parse output path failed"), "{error}");
    let error = traffic_capture(&logger, &closed, args("/tmp")).unwrap_err();
    assert!(message(&error).contains("request to tiproxy '127.0.0.1:0' failed"), "{error}");

    let proxy = run_server(500, "mock error".to_owned());
    let error = traffic_capture(&logger, &[proxy.addr.clone()], args("/tmp")).unwrap_err();
    assert!(message(&error).contains(&format!("request to tiproxy '{}' failed: mock error", proxy.addr)), "{error}");
    let line = log.last_line().unwrap();
    let wanted = format!(
        "[\"traffic request to tiproxy failed\"] [path={CAPTURE_PATH}] [addr={}] [resp=\"mock error\"] [error=\"mock error\"]",
        proxy.addr
    );
    assert!(line.contains(&wanted), "{line}");
}

const PREFIX: &str = "s3://bucket/tmp";
const SUFFIX: &str =
    "access-key=minioadmin&secret-access-key=minioadmin&endpoint=http://minio:8000&force-path-style=true";

/// The directory a form's shared-storage `key` names under [`PREFIX`].
fn sub_path(form: &tidb_go_url::Values, key: &str) -> String {
    let path = String::from_utf8(form.get(key).to_vec()).unwrap();
    path.strip_prefix(&format!("{PREFIX}/"))
        .and_then(|path| path.strip_suffix(&format!("?{SUFFIX}")))
        .unwrap_or_else(|| panic!("{path}"))
        .to_owned()
}

/// Go `TestCapturePath`.
#[test]
fn test_capture_path() {
    let (logger, _) = logged();
    let proxies: Vec<Proxy> = (0..3).map(|_| run_server(200, String::new())).collect();
    let addrs: Vec<String> = proxies.iter().map(|proxy| proxy.addr.clone()).collect();
    traffic_capture(&logger, &addrs, capture_args(&format!("{PREFIX}?{SUFFIX}"), &[])).unwrap();
    for (i, proxy) in proxies.iter().enumerate() {
        assert_eq!(sub_path(&proxy.requests.recv().unwrap().2, "output"), format!("tiproxy-{i}"));
    }
}

/// Go `TestReplayPath`.
#[test]
fn test_replay_path() {
    let (logger, log) = logged();
    let proxies: Vec<Proxy> = (0..2).map(|_| run_server(200, String::new())).collect();
    let addrs: Vec<String> = proxies.iter().map(|proxy| proxy.addr.clone()).collect();
    let greater = "tiproxy instances number (2) is greater than input paths number (1), some instances won't replay";
    let less = "tiproxy instances number (2) is less than input paths number (3)";
    let cases: [(&[&str], &[&str], Option<&str>, Option<&str>); 5] = [
        (&[], &[], None, Some("no replay files found")),
        (&["tiproxy-0/meta", "tiproxy-0/traffic-1.log"], &["tiproxy-0"], Some(greater), None),
        (&["tiproxy-0/meta", "tiproxy-1/meta", "tiproxy-2"], &["tiproxy-0", "tiproxy-1"], None, None),
        (&["tiproxy-0/meta", "tiproxy-1/traffic-1.log", "other/meta"], &["tiproxy-0", "tiproxy-1"], None, None),
        (&["tiproxy-0/meta", "tiproxy-1/meta", "tiproxy-2/meta"], &[], None, Some(less)),
    ];
    for (paths, forms, warning, error) in cases {
        let directory = tempfile::tempdir().unwrap();
        let ctx = Context::background();
        let store = tidb_objstore::new_from_url(&ctx, &format!("local://{}", directory.path().display())).unwrap();
        for path in paths {
            store.write_file(&ctx, path, b"x").unwrap();
        }
        let replayed = traffic_replay(&ctx, &logger, &addrs, replay_args(&format!("{PREFIX}?{SUFFIX}"), &[]), Some(&*store));
        match error {
            Some(expected) => assert!(message(&replayed.unwrap_err()).contains(expected), "{paths:?}"),
            None => assert_eq!(replayed.unwrap().as_deref(), warning, "{paths:?}"),
        }
        let seen: Vec<String> =
            forms.iter().zip(&proxies).map(|(_, proxy)| sub_path(&proxy.requests.recv().unwrap().2, "input")).collect();
        assert_eq!(seen, forms, "{paths:?}");
        assert!(proxies.iter().all(|proxy| proxy.requests.try_recv().is_err()), "{paths:?}");
        let logs = log.string();
        for (message, number) in [
            ("tiproxy instances number is greater than input paths number, some instances won't replay", warning.map(|_| 1)),
            ("tiproxy instances number is less than input paths number", error.filter(|error| *error == less).map(|_| 3)),
        ] {
            if let Some(number) = number {
                let wanted = format!("[\"{message}\"] [\"tiproxy number\"=2] [\"path number\"={number}]");
                assert!(logs.contains(&wanted), "{logs}");
            }
        }
    }
}

/// Go `TestTrafficShow` and the show half of `TestTrafficPrivilege`. TiProxy
/// answers `readonly` and `encryption-method`; other spellings are ignored.
#[test]
fn test_traffic_show() {
    let (logger, log) = logged();
    let capture = r#"{"type": "capture", "status": "canceled", "start_time": "2020-01-01T00:00:00Z",
        "end_time": "2020-01-01T02:01:01Z", "progress": "50%", "error": "mock error", "output": "/tmp/traffic",
        "duration": "1m", "compress": true, "encryption_method": "x"}"#;
    let replay = r#"{"type": "replay", "status": "running", "start_time": "2020-01-01T01:00:00Z", "progress": "50%",
        "input": "s3://bucket/tmp&access-key=xxx", "username": "root", "speed": 1, "readonly": true}"#;
    let mut proxies: Vec<Proxy> = (0..2).map(|_| run_server(200, format!("[{capture},{replay}]"))).collect();
    proxies.sort_by(|a, b| a.addr.cmp(&b.addr));
    let addrs = [proxies[1].addr.clone(), proxies[0].addr.clone()];
    let show = |capture_priv, replay_priv| -> Vec<String> {
        let mut errors = Vec::new();
        let rows = traffic_show(&logger, &addrs, capture_priv, replay_priv, &mut |error| errors.push(error)).unwrap();
        assert_eq!(errors, Vec::<String>::new());
        rows.iter()
            .map(|row| {
                let cell = |datum: &Datum| match datum {
                    Datum::Null => "NULL".to_owned(),
                    Datum::Time(time) => time.to_string(),
                    Datum::Bytes(text) => String::from_utf8(text.clone()).unwrap(),
                    other => panic!("{other:?}"),
                };
                row.iter().map(cell).collect::<Vec<_>>().join(", ")
            })
            .collect()
    };
    let capture_row = |addr: &str| {
        format!(
            "2020-01-01 00:00:00.000000, 2020-01-01 02:01:01.000000, {addr}, capture, 50%, canceled, mock error, \
             OUTPUT=\"/tmp/traffic\", DURATION=\"1m\", COMPRESS=true, ENCRYPTION_METHOD=\"\""
        )
    };
    let replay_row = |addr: &str| {
        format!(
            "2020-01-01 01:00:00.000000, NULL, {addr}, replay, 50%, running, , \
             INPUT=\"s3://bucket/tmp&access-key=xxx\", USER=\"root\", SPEED=1.000000, READ_ONLY=true"
        )
    };
    let (first, second) = (proxies[0].addr.as_str(), proxies[1].addr.as_str());
    assert_eq!(
        show(true, true),
        [replay_row(first), replay_row(second), capture_row(first), capture_row(second)]
    );
    assert_eq!(show(true, false), [capture_row(first), capture_row(second)]);
    assert_eq!(show(false, true), [replay_row(first), replay_row(second)]);

    let broken = run_server(200, r#"[{"type": "capture", "start_time": "x"}]"#.to_owned());
    let mut errors = Vec::new();
    let rows = traffic_show(&logger, &[broken.addr.clone()], true, true, &mut |error| errors.push(error)).unwrap();
    assert_eq!((rows.len(), errors.len()), (1, 1));
    let line = log.last_line().unwrap();
    assert!(line.contains("[\"parse time failed\"] [time=x] [error="), "{line}");

    let broken = run_server(200, "no json".to_owned());
    traffic_show(&logger, &[broken.addr.clone()], true, true, &mut |_| {}).unwrap_err();
    let line = log.last_line().unwrap();
    let wanted = format!("[\"unmarshal traffic job failed\"] [addr={}] [jobs=\"no json\"] [error=", broken.addr);
    assert!(line.contains(&wanted), "{line}");
}
