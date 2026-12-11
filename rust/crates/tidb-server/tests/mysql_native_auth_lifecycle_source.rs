// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

#![allow(missing_docs)]

use std::collections::VecDeque;
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use tidb_executor::adapter::{ResultFieldMetadata, ResultFieldTypeMetadata};

use sha1::{Digest, Sha1};
use tidb_datatype::Datum;
use tidb_protocol::PacketReader;
use tidb_protocol::PacketWriter;
use tidb_protocol::DEFAULT_MAX_ALLOWED_PACKET;
use tidb_server::command::COM_PING;
use tidb_server::command::COM_QUERY;
use tidb_server::command::COM_QUIT;
use tidb_server::{
    serve_mysql_connection, AuthSwitchRequest, ConfiguredUserStore, ConnectionCancellation,
    ConnectionExit, ConnectionTracker, QueryResult, QuerySession, QuerySessionFactory,
    ResultSetSource, SessionContext,
};
use tidb_store_driver_error::sql_query_error::SqlQueryError;

const CLIENT_PROTOCOL_41: u32 = 1 << 9;
const CLIENT_SECURE_CONNECTION: u32 = 1 << 15;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;
const CLIENT_CONNECT_ATTRS: u32 = 1 << 20;
const CLIENT_DEPRECATE_EOF: u32 = 1 << 24;
const NATIVE_PLUGIN: &str = "mysql_native_password";
const ALICE_STAGE_TWO: &str = "*14E65567ABDB5135D0CFD9A70B3032C179A49EE7";

fn users() -> ConfiguredUserStore {
    ConfiguredUserStore::parse(&format!("alice\t%\t{NATIVE_PLUGIN}\t{ALICE_STAGE_TWO}\n")).unwrap()
}

fn write_packet(stream: &mut TcpStream, sequence: u8, payload: &[u8]) {
    let mut writer = PacketWriter::with_sequence(stream, sequence);
    writer.write_packet(payload).unwrap();
    writer.flush().unwrap();
}

fn handshake_salt(initial: &[u8]) -> [u8; 20] {
    assert_eq!(initial[0], 10);
    let version_end = initial[1..]
        .iter()
        .position(|byte| *byte == 0)
        .map(|offset| offset + 1)
        .unwrap();
    let first = version_end + 1 + 4;
    let second = first + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10;
    let mut salt = [0; 20];
    salt[..8].copy_from_slice(&initial[first..first + 8]);
    salt[8..].copy_from_slice(&initial[second..second + 12]);
    salt
}

fn native_response(password: &[u8], salt: &[u8]) -> [u8; 20] {
    let stage_one = Sha1::digest(password);
    let stage_two = Sha1::digest(stage_one);
    let mut challenge = Sha1::new();
    challenge.update(salt);
    challenge.update(stage_two);
    let challenge = challenge.finalize();
    let mut response = [0; 20];
    for index in 0..response.len() {
        response[index] = stage_one[index] ^ challenge[index];
    }
    response
}

fn handshake_response(user: &str, plugin: &str, auth: &[u8]) -> Vec<u8> {
    let capabilities = CLIENT_PROTOCOL_41
        | CLIENT_SECURE_CONNECTION
        | CLIENT_PLUGIN_AUTH
        | CLIENT_CONNECT_ATTRS
        | CLIENT_DEPRECATE_EOF;
    let mut response = Vec::new();
    response.extend_from_slice(&capabilities.to_le_bytes());
    response.extend_from_slice(&(DEFAULT_MAX_ALLOWED_PACKET as u32).to_le_bytes());
    response.push(46);
    response.extend_from_slice(&[0; 23]);
    response.extend_from_slice(user.as_bytes());
    response.push(0);
    response.push(u8::try_from(auth.len()).unwrap());
    response.extend_from_slice(auth);
    response.extend_from_slice(plugin.as_bytes());
    response.push(0);
    response.push(0);
    response
}

struct Rows {
    rows: VecDeque<Vec<Datum>>,
}

impl ResultSetSource for Rows {
    fn next_batch(&mut self, max_rows: usize) -> Result<Vec<Vec<Datum>>, tidb_terror::MysqlError> {
        Ok((0..max_rows).map_while(|_| self.rows.pop_front()).collect())
    }

    fn fields(&mut self) -> Result<Vec<ResultFieldMetadata>, tidb_terror::MysqlError> {
        Ok(vec![ResultFieldMetadata {
            schema: "campaign21".to_owned(),
            table: "rows".to_owned(),
            org_table: "rows".to_owned(),
            name: "id".to_owned(),
            org_name: "id".to_owned(),
            empty_org_name: false,
            field_type: ResultFieldTypeMetadata {
                code: tidb_datatype::FieldTypeCode::LongLong,
                flags: 0x0003,
                flen: Some(20),
                decimal: Some(0),
                collation: tidb_charset::Collation::Binary,
            },
        }])
    }

    fn finish(&mut self) -> Result<(), tidb_terror::MysqlError> {
        Ok(())
    }

    fn close(&mut self) -> Result<(), tidb_terror::MysqlError> {
        Ok(())
    }
}

#[derive(Default)]
struct Session {
    initialized: bool,
}

impl QuerySession for Session {
    fn set_collation(&mut self, collation_id: u8) -> Result<(), SqlQueryError> {
        // Go TiDBDriver.OpenCtx applies the handshake collation (46,
        // utf8mb4_bin) directly -- no statement -- before commands.
        assert_eq!(collation_id, 46);
        self.initialized = true;
        Ok(())
    }

    /// The fixture's commands are not all SQL; any statement stands for them.
    fn parse_statement(&mut self, _sql: &str) -> Result<tidb_ast::Stmt, SqlQueryError> {
        Ok(tidb_parser::parse("SELECT 1").expect("a statement"))
    }

    fn execute_stmt<'a>(
        &'a mut self,
        sql: &str,
        _stmt: &tidb_ast::Stmt,
    ) -> Result<Option<QueryResult<'a>>, SqlQueryError> {
        assert!(
            self.initialized,
            "the handshake collation precedes every command"
        );
        assert_eq!(sql, "select id from campaign21.rows");
        Ok(Some(QueryResult::new(Box::new(Rows {
            rows: [vec![Datum::Int(42)]].into(),
        }))))
    }
}

#[derive(Default)]
struct RecordingFactory {
    contexts: Mutex<Vec<SessionContext>>,
}

impl QuerySessionFactory for RecordingFactory {
    type Session = Session;

    fn open_session(&self, context: SessionContext) -> Result<Self::Session, SqlQueryError> {
        self.contexts.lock().unwrap().push(context);
        Ok(Session::default())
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
    let factory = Arc::new(RecordingFactory::default());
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
        &handshake_response("alice", NATIVE_PLUGIN, &native_response(b"secret", &salt)),
    );
    reader.set_sequence(2);
    assert_eq!(reader.read_packet().unwrap()[0], 0);

    write_packet(
        &mut client,
        0,
        &[COM_QUERY]
            .into_iter()
            .chain(b"select id from campaign21.rows".iter().copied())
            .collect::<Vec<_>>(),
    );
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap(), [1]);
    assert_ne!(reader.read_packet().unwrap()[0], 0xff);
    assert_eq!(reader.read_packet().unwrap(), b"\x0242");
    assert_eq!(reader.read_packet().unwrap()[0], 0xfe);

    write_packet(&mut client, 0, &[COM_PING]);
    reader.set_sequence(1);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    write_packet(&mut client, 0, &[COM_QUIT]);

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
    let factory = Arc::new(RecordingFactory::default());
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
        &handshake_response("alice", "caching_sha2_password", b"ignored"),
    );
    reader.set_sequence(2);
    let switch = AuthSwitchRequest::parse_payload(&reader.read_packet().unwrap()).unwrap();
    assert_eq!(switch.client_plugin, NATIVE_PLUGIN);
    assert_eq!(switch.auth_data, salt);
    write_packet(&mut client, 3, &native_response(b"secret", &salt));
    reader.set_sequence(4);
    assert_eq!(reader.read_packet().unwrap()[0], 0);
    write_packet(&mut client, 0, &[COM_QUIT]);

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
        let _user = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/server/FakeUser",
            r#"return("caching_sha2_password")"#,
        );
        let _switch = fake_switch.then(|| {
            tidb_failpoint::enable_for_test(
                "github.com/pingcap/tidb/pkg/server/FakeAuthSwitch",
                "return(1)",
            )
        });
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let tracker = Arc::new(ConnectionTracker::default());
        let factory = Arc::new(RecordingFactory::default());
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
        client
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        let mut reader = PacketReader::new(client.try_clone().unwrap());
        reader.set_sequence(0);
        let salt = handshake_salt(&reader.read_packet().unwrap());
        write_packet(
            &mut client,
            1,
            &handshake_response("alice", NATIVE_PLUGIN, &native_response(b"secret", &salt)),
        );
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
    let factory = Arc::new(RecordingFactory::default());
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
        .map(|password| native_response(password, &salt).to_vec())
        .unwrap_or_default();
    write_packet(
        &mut client,
        1,
        &handshake_response(user, NATIVE_PLUGIN, &auth),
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
