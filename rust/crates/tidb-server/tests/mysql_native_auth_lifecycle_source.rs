// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

#![allow(missing_docs)]

use tidb_mysql::consts::{ClientConnectAtts, ComPing, ComQuery, ComQuit};
use tidb_protocol::{DEFAULT_MAX_ALLOWED_PACKET, PacketReader};
use tidb_session::testkit::scramble;
use crate::result_rows::Rows;
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;

use tidb_server::{serve_mysql_connection, AuthSwitchRequest, ConfiguredUserStore, ConnectionCancellation, ConnectionExit, ConnectionTracker, QueryResult, QuerySession};
use tidb_terror::MysqlError;
use crate::support::{RecordingFactory, handshake_response, handshake_salt, write_packet};

const NATIVE_PLUGIN: &str = "mysql_native_password";
const ALICE_STAGE_TWO: &str = "*14E65567ABDB5135D0CFD9A70B3032C179A49EE7";

fn users() -> ConfiguredUserStore {
    ConfiguredUserStore::parse(&format!("alice\t%\t{NATIVE_PLUGIN}\t{ALICE_STAGE_TWO}\n")).unwrap()
}

#[derive(Default)]
struct Session {
    initialized: bool,
}

impl QuerySession for Session {
    fn set_collation(&mut self, collation_id: u8) -> Result<(), MysqlError> {
        // Go TiDBDriver.OpenCtx applies the handshake collation (46,
        // utf8mb4_bin) directly -- no statement -- before commands.
        assert_eq!(collation_id, 46);
        self.initialized = true;
        Ok(())
    }

    /// The fixture's commands are not all SQL; any statement stands for them.
    fn parse_statement(&mut self, _sql: &str) -> Result<tidb_ast::Stmt, MysqlError> {
        Ok(tidb_parser::parse("SELECT 1").expect("a statement"))
    }

    fn execute_stmt<'a>(
        &'a mut self,
        sql: &str,
        _stmt: &tidb_ast::Stmt,
    ) -> Result<Option<QueryResult<'a>>, MysqlError> {
        assert!(self.initialized, "the handshake collation precedes every command");
        assert_eq!(sql, "select id from campaign21.rows");
        Ok(Some(QueryResult::new(Box::new(Rows {
            schema: "campaign21",
            ids: vec![42],
        }))))
    }
}

#[test]
fn native_nonroot_auth_query_ping_quit_publishes_canonical_session_identity() {
    // pkg/server/conn_test.go:595 TestIssue1768
    // pkg/server/conn_test.go:789 TestDispatchClientProtocol41
    // pkg/server/conn_test.go:2479 TestCloseConn
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let factory = Arc::new(RecordingFactory::<Session>::default());
    let worker_tracker = Arc::clone(&tracker);
    let worker_factory = Arc::clone(&factory);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            worker_factory.as_ref(),
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    // Recorded SessionContexts retain a socket clone after a worker panic.
    // Bound client I/O so a fixture assertion cannot hang the entire harness.
    client
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    client
        .set_write_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    reader.set_sequence(0);
    let salt = handshake_salt(&reader.read_packet().unwrap());
    write_packet(
        &mut client,
        1,
        &handshake_response("alice", NATIVE_PLUGIN, &scramble(b"secret", &salt), ClientConnectAtts),
    );
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    write_packet(
        &mut client,
        0,
        &[ComQuery]
            .into_iter()
            .chain(b"select id from campaign21.rows".iter().copied())
            .collect::<Vec<_>>(),
    );
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap(), [1]);
    assert_ne!(reader.read_packet().unwrap()[0], 0xff);
    assert_eq!(reader.read_packet().unwrap(), b"\x0242");
    assert_eq!(reader.read_packet().unwrap()[0], 0xfe);

    write_packet(&mut client, 0, &[ComPing]);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    write_packet(&mut client, 0, &[ComQuit]);

    let report = worker.join().unwrap();
    assert_eq!(report.exit, ConnectionExit::Quit);
    assert_eq!(report.queries, 1);
    assert_eq!(report.commands.text_query_commands, 1);
    let contexts = factory.contexts.lock().unwrap();
    assert_eq!(contexts.len(), 1);
    assert_eq!(contexts[0].connection_id, report.connection_id);
    assert_eq!(contexts[0].identity.username(), "alice");
    assert_eq!(contexts[0].identity.host(), "%");
    assert_eq!(contexts[0].identity.auth_plugin(), NATIVE_PLUGIN);
    assert_eq!(tracker.accepted(), 1);
    assert_eq!(tracker.completed(), 1);
    assert_eq!(tracker.active(), 0);
    assert_eq!(tracker.failed(), 0);
}

#[test]
fn nonnative_client_plugin_runs_real_auth_switch_packet_sequence() {
    // pkg/server/conn_test.go:1532 TestHandleAuthPlugin
    // pkg/server/conn_test.go:1927 TestAuthPlugin2
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let factory = Arc::new(RecordingFactory::<Session>::default());
    let worker_tracker = Arc::clone(&tracker);
    let worker_factory = Arc::clone(&factory);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            worker_factory.as_ref(),
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    // Recorded SessionContexts retain a socket clone after a worker panic.
    // Bound client I/O so a fixture assertion cannot hang the entire harness.
    client
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    client
        .set_write_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    reader.set_sequence(0);
    let salt = handshake_salt(&reader.read_packet().unwrap());
    write_packet(
        &mut client,
        1,
        &handshake_response("alice", "caching_sha2_password", b"ignored", ClientConnectAtts),
    );
    reader.set_sequence(2);
    let switch = AuthSwitchRequest::parse_payload(&reader.read_packet().unwrap()).unwrap();
    assert_eq!(switch.client_plugin, NATIVE_PLUGIN);
    assert_eq!(switch.auth_data, salt);
    write_packet(&mut client, 3, &scramble(b"secret", &salt));
    reader.set_sequence(4);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    write_packet(&mut client, 0, &[ComQuit]);

    assert_eq!(worker.join().unwrap().exit, ConnectionExit::Quit);
    let contexts = factory.contexts.lock().unwrap();
    assert_eq!(contexts.len(), 1);
    assert_eq!(contexts[0].identity.username(), "alice");
    assert_eq!(contexts[0].identity.host(), "%");
    assert_eq!(tracker.completed(), 1);
    assert_eq!(tracker.active(), 0);
}

/// Go `TestAuthPlugin2`'s `FakeUser` and `FakeAuthSwitch`: the account's
/// plugin is the failpoint's (here `caching_sha2_password`, so a native
/// client is switched to it), and under `FakeAuthSwitch` no switch request is
/// sent: the client plugin's name stands in for the response.
#[test]
fn fake_user_and_fake_auth_switch_like_go() {
    let first_reply = |fake_switch: bool| -> Vec<u8> {
        let _user = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/server/FakeUser", r#"return("caching_sha2_password")"#);
        let _switch = fake_switch.then(|| tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch", "return(1)"));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let tracker = Arc::new(ConnectionTracker::default());
        let factory = Arc::new(RecordingFactory::<Session>::default());
        let worker_tracker = Arc::clone(&tracker);
        let worker_factory = Arc::clone(&factory);
        let worker = std::thread::spawn(move || {
            let (stream, peer_addr) = listener.accept().unwrap();
            let _ = serve_mysql_connection(
                stream,
                peer_addr,
                ConnectionCancellation::default(),
                worker_factory.as_ref(),
                &users(),
                &worker_tracker,
                DEFAULT_MAX_ALLOWED_PACKET,
            );
        });
        let mut client = TcpStream::connect(address).unwrap();
        client.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
        let mut reader = PacketReader::new(client.try_clone().unwrap());
        reader.set_sequence(0);
        let salt = handshake_salt(&reader.read_packet().unwrap());
        write_packet(&mut client, 1, &handshake_response("alice", NATIVE_PLUGIN, &scramble(b"secret", &salt), ClientConnectAtts));
        reader.set_sequence(2);
        let reply = reader.read_packet().unwrap();
        client.shutdown(std::net::Shutdown::Both).unwrap();
        worker.join().unwrap();
        reply
    };
    let switch = AuthSwitchRequest::parse_payload(&first_reply(false)).unwrap();
    assert_eq!(switch.client_plugin, "caching_sha2_password");
    // No switch request (0xfe): `caching_sha2_password`'s own exchange
    // follows on the plugin name the failpoint stood in for the response.
    assert_ne!(first_reply(true)[0], 0xfe);
}

fn rejected_packet(user: &str, password: Option<&[u8]>) -> Vec<u8> {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let factory = Arc::new(RecordingFactory::<Session>::default());
    let worker_tracker = Arc::clone(&tracker);
    let worker_factory = Arc::clone(&factory);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            worker_factory.as_ref(),
            &users(),
            &worker_tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });

    let mut client = TcpStream::connect(address).unwrap();
    // Recorded SessionContexts retain a socket clone after a worker panic.
    // Bound client I/O so a fixture assertion cannot hang the entire harness.
    client
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    client
        .set_write_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    reader.set_sequence(0);
    let salt = handshake_salt(&reader.read_packet().unwrap());
    let auth = password
        .map(|password| scramble(password, &salt).to_vec())
        .unwrap_or_default();
    write_packet(
        &mut client,
        1,
        &handshake_response(user, NATIVE_PLUGIN, &auth, ClientConnectAtts),
    );
    reader.set_sequence(2);
    let error = reader.read_packet().unwrap();
    let report = worker.join().unwrap();
    assert_eq!(report.exit, ConnectionExit::AuthenticationRejected);
    assert!(factory.contexts.lock().unwrap().is_empty());
    assert_eq!(tracker.accepted(), 1);
    assert_eq!(tracker.completed(), 1);
    assert_eq!(tracker.active(), 0);
    assert_eq!(tracker.failed(), 0);
    error
}

#[test]
fn wrong_unknown_and_empty_root_credentials_share_identical_1045_and_cleanup() {
    // pkg/server/conn_test.go:1879 TestChangeUserAuth
    // pkg/server/conn_test.go:2315 TestAuthSha
    let wrong = rejected_packet("alice", Some(b"wrong"));
    let unknown = rejected_packet("unknown", Some(b"secret"));
    let empty_root = rejected_packet("root", None);
    // The three attempts share the same 1045/28000 error shape (Go's
    // `errno.ErrAccessDenied`, `pkg/server/conn.go`'s `hasPassword` check),
    // but the message text itself is NOT byte-identical across them: it
    // embeds the attempted username and reports "using password" from
    // whether the CLIENT sent auth bytes, not whether the account has one
    // configured (`pkg/parser/mysql/errname.go`:
    // `"Access denied for user '%-.48s'@'%-.64s' (using password: %s)"`).
    for (packet, user, expect) in [
        (&wrong, "alice", "using password: YES"),
        (&unknown, "unknown", "using password: YES"),
        (&empty_root, "root", "using password: NO"),
    ] {
        assert_eq!(packet[0], 0xff, "{packet:?}");
        assert_eq!(
            u16::from_le_bytes([packet[1], packet[2]]),
            1045,
            "{packet:?}"
        );
        assert_eq!(&packet[3..9], b"#28000", "{packet:?}");
        let message = String::from_utf8(packet[9..].to_vec()).unwrap();
        assert_eq!(
            message,
            format!("Access denied for user '{user}'@'127.0.0.1' ({expect})")
        );
    }
}
