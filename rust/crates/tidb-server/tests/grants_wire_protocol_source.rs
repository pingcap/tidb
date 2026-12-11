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

//! End-to-end over TCP: `CREATE USER` + `GRANT` from a root connection, a
//! SECOND real connection authenticating as the newly granted user, and
//! `SHOW GRANTS` / `SHOW PROCESSLIST` / `information_schema.PROCESSLIST` /
//! `KILL` proved through the real handshake/auth/COM_QUERY wire path rather
//! than one in-process `Session`.
//!
//! This closes a specific gap: privilege-registry unit tests
//! (`tidb_session::lib`) run everything through ONE `Session` object sharing
//! Rust references directly, which can never catch a wire-level seam -- for
//! example two independently authenticated connections not actually sharing
//! the same `PrivilegeRegistry`/`ProcessRegistry`, or a privilege grant not
//! reaching an already-open peer connection because the wire layer cached
//! something at login time.
//!
//! Auth store and privilege registry are ONE table (this used to be a
//! documented ordering constraint, and no longer is): `ConfiguredUserStore`
//! now holds the shared `tidb_privilege::PrivilegeRegistry` rather
//! than an immutable file snapshot, so its strict TSV is only the operator's
//! INITIAL provisioning and `CREATE USER ... IDENTIFIED BY` / `DROP USER`
//! write the very rows a login is verified against -- exactly as Go has one
//! `mysql.user` carrying both `authentication_string` and the privilege
//! columns. A node booted over the store (`node_over(&store)`) is what ties
//! the wire authenticator and the SQL executor to that one table and to the
//! same process-wide GLOBAL-variable authority;
//! nothing seeds accounts at login time any more, because an identity the
//! handshake matched IS a registry row by construction.
//!
//! What that buys, and what the second test below proves over TCP: `bob` is
//! NOT in the provisioning file at all. Root creates it with a password at
//! runtime, and a brand-new connection then authenticates as `bob` through a
//! real handshake.
use sha1::{Digest, Sha1};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use tidb_protocol::PacketReader;
use tidb_protocol::PacketWriter;
use tidb_protocol::DEFAULT_MAX_ALLOWED_PACKET;
use tidb_server::command::COM_QUERY;
use tidb_server::{
    serve_mysql_connection, ConfiguredUserStore, ConnectionCancellation, ConnectionExit,
    ConnectionTracker,
};
use tidb_session::domain::mock_store::MockStoreDomain;

/// Go's server over a mock store whose node authenticates against, and keeps
/// its accounts in, `store`: connections are served from its session factory.
fn node_over(store: &ConfiguredUserStore) -> std::sync::Arc<MockStoreDomain> {
    MockStoreDomain::create_with_users(std::sync::Arc::new(store.clone()))
        .expect("boot the server's store")
}

const CLIENT_PROTOCOL_41: u32 = 1 << 9;
const CLIENT_SECURE_CONNECTION: u32 = 1 << 15;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;
const CLIENT_CONNECT_ATTRS: u32 = 1 << 20;
const CLIENT_DEPRECATE_EOF: u32 = 1 << 24;

/// The operator's initial provisioning: `root`/`rootpw` and nothing else.
/// Every other account in this file is created at runtime through SQL.
fn users() -> ConfiguredUserStore {
    ConfiguredUserStore::parse(
        "root\t%\tmysql_native_password\t*79D0CF9A6A052105DA1E1181406C34FC87AAC89D\n",
    )
    .unwrap()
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

fn authenticate(
    client: &mut TcpStream,
    reader: &mut PacketReader<TcpStream>,
    user: &str,
    password: &[u8],
) {
    let ok = try_authenticate(client, reader, user, password);
    assert_eq!(ok[0], 0, "auth OK for {user}: {ok:?}");
}

/// Runs the real handshake and returns the server's reply packet verbatim,
/// so a REJECTED login can be inspected instead of panicking.
fn try_authenticate(
    client: &mut TcpStream,
    reader: &mut PacketReader<TcpStream>,
    user: &str,
    password: &[u8],
) -> Vec<u8> {
    try_authenticate_with_plugin(client, reader, user, password, "mysql_native_password")
}

fn try_authenticate_with_plugin(
    client: &mut TcpStream,
    reader: &mut PacketReader<TcpStream>,
    user: &str,
    password: &[u8],
    auth_plugin: &str,
) -> Vec<u8> {
    reader.set_sequence(0);
    let initial = reader.read_packet().unwrap();
    let salt = handshake_salt(&initial);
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
    let auth = native_response(password, &salt);
    response.push(u8::try_from(auth.len()).unwrap());
    response.extend_from_slice(&auth);
    response.extend_from_slice(auth_plugin.as_bytes());
    response.push(0);
    response.push(0);
    write_packet(client, 1, &response);
    reader.set_sequence(2);
    reader.read_packet().unwrap()
}

/// Source `clientConn.handshake` rejects plaintext at the process-wide
/// secure-transport gate before it calls `handleAuthPlugin`. Skip-grant-table
/// does not weaken that ordering: a client offering another plugin must see
/// 3159 directly, never an AuthSwitchRequest first.
/// Restores the process-wide `require_secure_transport` policy when the test
/// ends. The policy lives in one process atomic
/// (`tidb_tls::REQUIRE_SECURE_TRANSPORT`) that
/// `ConfiguredUserStore::authenticate` reads for EVERY login in this test
/// binary, so a test that enables it must undo its own enable -- otherwise
/// every later plaintext-login test in the shared process sees errno 3159.
struct RestoreRequireSecureTransport(bool);

impl RestoreRequireSecureTransport {
    fn snapshot() -> Self {
        Self(tidb_tls::REQUIRE_SECURE_TRANSPORT.load(std::sync::atomic::Ordering::SeqCst))
    }
}

impl Drop for RestoreRequireSecureTransport {
    fn drop(&mut self) {
        tidb_tls::REQUIRE_SECURE_TRANSPORT.store(self.0, std::sync::atomic::Ordering::SeqCst);
    }
}

#[test]
fn skip_grant_table_still_rejects_insecure_transport_before_auth_switch() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let store = Arc::new(users().with_skip_grant_table(true));
    let _restore_transport = RestoreRequireSecureTransport::snapshot();
    // Go `session.SetGlobalSysVar` persists the row before notifying the
    // cache. A direct write to the cache's mirror is lost on the next
    // rebuild, which correctly fetches mysql.global_variables itself.
    let node = node_over(&store);
    let mut session = node.new_session().unwrap();
    session.set_tls_state(Some(tidb_variable::vars::TlsConnectionState {
        version: 0x0304,
        cipher_suite: 0x1301,
        peer_certificates: Vec::new(),
    }));
    session
        .run("SET GLOBAL require_secure_transport = ON")
        .unwrap();
    assert_eq!(
        session.run("SELECT variable_value FROM mysql.global_variables WHERE variable_name='require_secure_transport'").unwrap(),
        tidb_session::StmtResult::Rows(vec![vec![tidb_datatype::Datum::new_string_datum("ON")]])
    );
    store.global_vars().rebuild_sys_var_cache().unwrap();
    assert!(tidb_tls::REQUIRE_SECURE_TRANSPORT.load(std::sync::atomic::Ordering::SeqCst));
    let factory = Arc::clone(node.factory());
    let acceptor = {
        let factory = Arc::clone(&factory);
        let store = Arc::clone(&store);
        let tracker = Arc::clone(&tracker);
        std::thread::spawn(move || {
            let (stream, peer_addr) = listener.accept().unwrap();
            serve_mysql_connection(
                stream,
                peer_addr,
                ConnectionCancellation::default(),
                factory.as_ref(),
                store.as_ref(),
                &tracker,
                DEFAULT_MAX_ALLOWED_PACKET,
            )
            .unwrap()
        })
    };

    let mut client = TcpStream::connect(address).unwrap();
    let read = client.try_clone().unwrap();
    let mut reader = PacketReader::new(read);
    let reply = try_authenticate_with_plugin(
        &mut client,
        &mut reader,
        "unknown",
        b"arbitrary",
        "caching_sha2_password",
    );
    assert_eq!(reply[0], 0xff, "must reject before AuthSwitch: {reply:?}");
    assert_eq!(u16::from_le_bytes([reply[1], reply[2]]), 3159);
    assert_eq!(&reply[4..9], b"HY000");
    assert_eq!(
        String::from_utf8_lossy(&reply[9..]),
        "Connections using insecure transport are prohibited while --require_secure_transport=ON."
    );
    assert_eq!(
        acceptor.join().unwrap().exit,
        ConnectionExit::AuthenticationRejected
    );
    assert_eq!(tracker.active(), 0);
}

fn read_length_encoded_string(packet: &mut &[u8]) -> Vec<u8> {
    let first = packet[0];
    let (length, header) = match first {
        0xfb => (0, 1),
        0xfc => (usize::from(u16::from_le_bytes([packet[1], packet[2]])), 3),
        other => (usize::from(other), 1),
    };
    let value = packet[header..header + length].to_vec();
    *packet = &packet[header + length..];
    value
}

fn read_text_value(packet: &mut &[u8]) -> String {
    String::from_utf8_lossy(&read_length_encoded_string(packet)).into_owned()
}

/// Sends one write/DDL COM_QUERY and returns the OK packet's affected-row
/// count, failing loudly (with the ERR payload) if the server answered an
/// error instead.
fn run_write(client: &mut TcpStream, reader: &mut PacketReader<TcpStream>, sql: &str) -> u64 {
    let mut command = vec![COM_QUERY];
    command.extend_from_slice(sql.as_bytes());
    write_packet(client, 0, &command);
    reader.set_sequence(1);
    let packet = reader.read_packet().unwrap();
    assert_eq!(
        packet[0], 0x00,
        "{sql} expected an OK packet, got: {packet:?}"
    );
    u64::from(packet[1])
}

/// Sends one COM_QUERY expected to fail, and returns
/// `(error_code, SQLSTATE, message)` read straight off the ERR packet's wire
/// bytes.
fn run_query_expect_error(
    client: &mut TcpStream,
    reader: &mut PacketReader<TcpStream>,
    sql: &str,
) -> (u16, String, String) {
    let mut command = vec![COM_QUERY];
    command.extend_from_slice(sql.as_bytes());
    write_packet(client, 0, &command);
    reader.set_sequence(1);
    let packet = reader.read_packet().unwrap();
    assert_eq!(packet[0], 0xff, "{sql} expected an ERR packet: {packet:?}");
    let code = u16::from_le_bytes([packet[1], packet[2]]);
    // Byte 3 is the '#' SQLSTATE marker, bytes 4..9 the 5-byte SQLSTATE, the
    // rest is the human-readable message.
    assert_eq!(packet[3], b'#', "{sql} ERR packet has no SQLSTATE marker");
    let sql_state = String::from_utf8_lossy(&packet[4..9]).into_owned();
    let message = String::from_utf8_lossy(&packet[9..]).into_owned();
    (code, sql_state, message)
}

/// Sends one COM_QUERY and reads its (deprecate-EOF) text result set.
fn run_query(
    client: &mut TcpStream,
    reader: &mut PacketReader<TcpStream>,
    sql: &str,
) -> Vec<Vec<String>> {
    let mut command = vec![COM_QUERY];
    command.extend_from_slice(sql.as_bytes());
    write_packet(client, 0, &command);
    reader.set_sequence(1);

    let first = reader.read_packet().unwrap();
    assert_ne!(first[0], 0xff, "{sql} errored: {first:?}");
    let column_count = usize::from(first[0]);
    assert!(column_count > 0, "the pipeline answers with result sets");
    for _ in 0..column_count {
        let _column_definition = reader.read_packet().unwrap();
    }
    let mut rows = Vec::new();
    loop {
        let packet = reader.read_packet().unwrap();
        if packet[0] == 0xfe && packet.len() < 9 + 4 {
            break;
        }
        let mut remaining = packet.as_slice();
        let mut row = Vec::new();
        for _ in 0..column_count {
            row.push(read_text_value(&mut remaining));
        }
        rows.push(row);
    }
    rows
}

/// Source `pkg/session/test/privileges::{TestSessionAuth,TestSkipWithGrant}`
/// through the real handshake and statement wire.
///
/// Normal admission still hides account existence behind 1045. With
/// skip-grant-table enabled, an arbitrary requested identity and root with a
/// wrong password both connect; authorization is bypassed while the account
/// registry remains attached, so role writes still have storage. Go's
/// `SET ROLE` bypass arm deliberately leaves active roles unchanged, and its
/// `SHOW GRANTS` bypass arm reports 1141 when the record set is drained --
/// the Go source test uses `MustExec`, so it proves only statement creation.
#[test]
fn skip_grant_table_authentication_and_role_chain_reach_the_wire() {
    // The TestSessionAuth/normal half: a user with no mysql.user row is
    // refused over the actual handshake.
    {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let tracker = Arc::new(ConnectionTracker::default());
        let store = Arc::new(users());
        let node = node_over(&store);
        let factory = Arc::clone(node.factory());
        let acceptor = {
            let factory = Arc::clone(&factory);
            let store = Arc::clone(&store);
            let tracker = Arc::clone(&tracker);
            std::thread::spawn(move || {
                let (stream, peer_addr) = listener.accept().unwrap();
                serve_mysql_connection(
                    stream,
                    peer_addr,
                    ConnectionCancellation::default(),
                    factory.as_ref(),
                    store.as_ref(),
                    &tracker,
                    DEFAULT_MAX_ALLOWED_PACKET,
                )
                .unwrap()
            })
        };
        let mut client = TcpStream::connect(address).unwrap();
        let read = client.try_clone().unwrap();
        let mut reader = PacketReader::new(read);
        let reply = try_authenticate(&mut client, &mut reader, "xxx", b"irrelevant");
        assert_eq!(reply[0], 0xff, "unknown login must be an ERR: {reply:?}");
        assert_eq!(u16::from_le_bytes([reply[1], reply[2]]), 1045);
        assert_eq!(&reply[4..9], b"28000");
        assert_eq!(
            acceptor.join().unwrap().exit,
            ConnectionExit::AuthenticationRejected
        );
        assert_eq!(tracker.active(), 0);
    }

    // The SkipWithGrant half: one immutable store policy reaches both login
    // and the session factory through the authenticated identity.
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let store = Arc::new(users().with_skip_grant_table(true));
    let node = node_over(&store);
    let factory = Arc::clone(node.factory());
    let acceptor = {
        let factory = Arc::clone(&factory);
        let store = Arc::clone(&store);
        let tracker = Arc::clone(&tracker);
        std::thread::spawn(move || {
            let mut workers = Vec::new();
            for _ in 0..2 {
                let (stream, peer_addr) = listener.accept().unwrap();
                let factory = Arc::clone(&factory);
                let store = Arc::clone(&store);
                let tracker = Arc::clone(&tracker);
                workers.push(std::thread::spawn(move || {
                    serve_mysql_connection(
                        stream,
                        peer_addr,
                        ConnectionCancellation::default(),
                        factory.as_ref(),
                        store.as_ref(),
                        &tracker,
                        DEFAULT_MAX_ALLOWED_PACKET,
                    )
                    .unwrap()
                }));
            }
            workers
        })
    };

    let mut unknown = TcpStream::connect(address).unwrap();
    let unknown_read = unknown.try_clone().unwrap();
    let mut unknown_reader = PacketReader::new(unknown_read);
    authenticate(
        &mut unknown,
        &mut unknown_reader,
        "xxx",
        b"there-is-no-account-row",
    );
    assert_eq!(
        run_query(&mut unknown, &mut unknown_reader, "SELECT CURRENT_USER()"),
        vec![vec!["xxx@127.0.0.1".to_owned()]]
    );
    assert_eq!(run_write(&mut unknown, &mut unknown_reader, "USE test"), 0);
    assert_eq!(
        run_write(
            &mut unknown,
            &mut unknown_reader,
            "SET DEFAULT ROLE NONE TO CURRENT_USER"
        ),
        0,
        "NONE is a storage-only delete and needs no mysql.user row"
    );
    for sql in [
        "SET DEFAULT ROLE no_such_role TO CURRENT_USER",
        "SET DEFAULT ROLE ALL TO CURRENT_USER",
    ] {
        let (code, state, message) = run_query_expect_error(&mut unknown, &mut unknown_reader, sql);
        assert_eq!(code, 1396, "{sql}: {message}");
        assert_eq!(state, "HY000", "{sql}: {message}");
        assert_eq!(message, "Operation SET DEFAULT ROLE failed for @", "{sql}");
    }
    assert_eq!(
        run_write(
            &mut unknown,
            &mut unknown_reader,
            "CREATE TABLE skip_unknown_t (id BIGINT PRIMARY KEY)"
        ),
        0,
        "an identity with no privilege row reaches a normally privileged DDL"
    );

    let mut root = TcpStream::connect(address).unwrap();
    let root_read = root.try_clone().unwrap();
    let mut root_reader = PacketReader::new(root_read);
    authenticate(&mut root, &mut root_reader, "root", b"wrong-password");
    assert_eq!(run_write(&mut root, &mut root_reader, "USE test"), 0);
    assert_eq!(
        run_write(
            &mut root,
            &mut root_reader,
            "CREATE TABLE skip_grant_t (id BIGINT PRIMARY KEY)"
        ),
        0
    );
    assert_eq!(run_write(&mut root, &mut root_reader, "CREATE ROLE r_1"), 0);
    assert_eq!(
        run_write(&mut root, &mut root_reader, "GRANT r_1 TO root"),
        0
    );
    let (code, state, message) = run_query_expect_error(
        &mut unknown,
        &mut unknown_reader,
        "SET DEFAULT ROLE r_1 TO CURRENT_USER",
    );
    assert_eq!(code, 1396, "{message}");
    assert_eq!(state, "HY000", "{message}");
    assert_eq!(message, "Operation SET DEFAULT ROLE failed for @");
    assert_eq!(
        run_write(
            &mut root,
            &mut root_reader,
            "SET DEFAULT ROLE NONE TO 'missing'@'%'"
        ),
        0,
        "NONE is a storage-only delete and does not require a target account row"
    );
    let (code, state, message) = run_query_expect_error(
        &mut root,
        &mut root_reader,
        "SET DEFAULT ROLE no_such_role TO root",
    );
    assert_eq!(code, 1396, "{message}");
    assert_eq!(state, "HY000", "{message}");
    assert_eq!(
        message,
        "Operation SET DEFAULT ROLE failed for `no_such_role`@`%`"
    );
    let (code, state, message) =
        run_query_expect_error(&mut root, &mut root_reader, "SET DEFAULT ROLE r_1 TO root");
    assert_eq!(code, 3530, "{message}");
    assert_eq!(state, "HY000", "{message}");
    assert_eq!(message, "`r_1`@`%` is not granted to root@%");
    assert_eq!(run_write(&mut root, &mut root_reader, "SET ROLE ALL"), 0);
    assert_eq!(
        run_query(&mut root, &mut root_reader, "SELECT CURRENT_ROLE()"),
        vec![vec!["NONE".to_owned()]],
        "skip-grant-table admits SET ROLE without activating registry roles"
    );
    let (code, state, message) =
        run_query_expect_error(&mut root, &mut root_reader, "SHOW GRANTS FOR 'root'@'%'");
    assert_eq!(code, 1141, "{message}");
    assert_eq!(state, "42000", "{message}");
    assert_eq!(
        message,
        "There is no such grant defined for user 'root' on host '%'"
    );
    let (code, state, message) = run_query_expect_error(
        &mut root,
        &mut root_reader,
        "SHOW GRANTS FOR 'root'@'%' USING 'r_1'",
    );
    assert_eq!(code, 3530, "{message}");
    assert_eq!(state, "HY000", "{message}");
    assert_eq!(message, "`r_1`@`%` is not granted to root@%");
    assert_eq!(
        run_query(&mut root, &mut root_reader, "SELECT 1"),
        vec![vec!["1".to_owned()]],
        "the SHOW GRANTS error is statement-local"
    );

    assert_eq!(
        run_write(
            &mut unknown,
            &mut unknown_reader,
            "SET GLOBAL wait_timeout = 321"
        ),
        0,
        "the direct SET GLOBAL privilege gate observes the bypass"
    );
    let (code, state, message) = run_query_expect_error(
        &mut unknown,
        &mut unknown_reader,
        "SET GLOBAL require_secure_transport = ON",
    );
    assert_eq!(code, 1105, "{message}");
    assert_eq!(state, "HY000", "{message}");
    assert_eq!(
        message,
        "require_secure_transport can only be set to ON if the connection issuing the change is secure"
    );
    assert_eq!(
        run_query(
            &mut unknown,
            &mut unknown_reader,
            "SELECT @@global.require_secure_transport"
        ),
        vec![vec!["0".to_owned()]],
        "the refused plaintext write must leave the live global unchanged"
    );
    let processes = run_query(&mut unknown, &mut unknown_reader, "SHOW PROCESSLIST");
    assert_eq!(
        processes.len(),
        2,
        "the direct PROCESS visibility gate observes the bypass: {processes:?}"
    );
    let root_connection_id = processes
        .iter()
        .find(|row| row[1] == "root")
        .expect("root process row")[0]
        .parse::<u64>()
        .expect("connection id");
    assert!(
        !run_query(
            &mut root,
            &mut root_reader,
            "SELECT GRANTEE FROM information_schema.USER_PRIVILEGES"
        )
        .is_empty(),
        "root@% must match the requested loopback host and its SELECT exposes the raw cache"
    );
    assert!(
        run_query(
            &mut unknown,
            &mut unknown_reader,
            "SELECT GRANTEE FROM information_schema.USER_PRIVILEGES"
        )
        .is_empty(),
        "Go's raw USER_PRIVILEGES cache does not expose other accounts merely because admission bypassed grants"
    );
    assert_eq!(
        run_write(
            &mut unknown,
            &mut unknown_reader,
            &format!("KILL {root_connection_id}")
        ),
        0,
        "the direct CONNECTION_ADMIN gate observes the bypass"
    );

    write_packet(&mut unknown, 0, &[0x01]);
    drop(unknown);
    drop(root);
    let exits: Vec<_> = acceptor
        .join()
        .unwrap()
        .into_iter()
        .map(|worker| worker.join().unwrap().exit)
        .collect();
    assert!(exits.contains(&ConnectionExit::Quit), "{exits:?}");
    assert!(exits.contains(&ConnectionExit::Killed), "{exits:?}");
    assert_eq!(tracker.active(), 0);
    assert!(factory.processes().snapshot().is_empty());
}

/// The full grants lifecycle over TWO real, independently authenticated TCP
/// connections sharing one server (one node's session factory, exactly as
/// one TiDB instance shares one `Domain`):
///
/// root `CREATE USER ... IDENTIFIED BY` + a scoped `GRANT SELECT ON test.*`
/// -> bob connects and authenticates for the FIRST time with that password
/// (proving auth store and privilege registry are one table, see the module
/// doc) ->
/// `SHOW GRANTS` reports bob's own lines -> `SHOW PROCESSLIST` /
/// `information_schema.PROCESSLIST` are gated live by `PROCESS`, INCLUDING
/// changes root makes to an already-open peer session (`GRANT`/`REVOKE`
/// after bob's login already changes what bob's NEXT query sees -- there is
/// no session-scoped privilege cache to invalidate) -> `KILL` of root's
/// connection is refused with 1227 until root grants bob `SUPER`, after
/// which the same `KILL` succeeds and really ends root's connection.
#[test]
fn grant_process_and_scoped_select_are_visible_and_live_across_real_connections() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    // One factory serves both connections: that is what gives them one
    // shared `PrivilegeRegistry` and one shared `ProcessRegistry`, as one
    // TiDB instance has one `Domain`.
    let store = Arc::new(users());
    // One table: the accounts this factory's `CREATE USER` writes are the
    // accounts `store` authenticates logins against.
    let node = node_over(&store);
    let factory = Arc::clone(node.factory());

    let acceptor_factory = Arc::clone(&factory);
    let acceptor_store = Arc::clone(&store);
    let acceptor_tracker = Arc::clone(&tracker);
    let acceptor = std::thread::spawn(move || {
        let mut workers = Vec::new();
        for _ in 0..2 {
            let (stream, peer_addr) = listener.accept().unwrap();
            let factory = Arc::clone(&acceptor_factory);
            let store = Arc::clone(&acceptor_store);
            let tracker = Arc::clone(&acceptor_tracker);
            workers.push(std::thread::spawn(move || {
                serve_mysql_connection(
                    stream,
                    peer_addr,
                    ConnectionCancellation::default(),
                    factory.as_ref(),
                    store.as_ref(),
                    &tracker,
                    DEFAULT_MAX_ALLOWED_PACKET,
                )
                .unwrap()
            }));
        }
        workers
    });

    // root connects first and creates bob, password and all; bob exists in
    // no provisioning file.
    let mut root = TcpStream::connect(address).unwrap();
    let root_read = root.try_clone().unwrap();
    let mut root_reader = PacketReader::new(root_read);
    authenticate(&mut root, &mut root_reader, "root", b"rootpw");

    assert_eq!(
        run_write(
            &mut root,
            &mut root_reader,
            "CREATE USER 'bob'@'%' IDENTIFIED BY 'bobpw'"
        ),
        0
    );
    assert_eq!(
        run_write(
            &mut root,
            &mut root_reader,
            "GRANT SELECT ON test.* TO 'bob'@'%'"
        ),
        0
    );

    // bob's FIRST connection: authenticates against the row root's
    // `CREATE USER ... IDENTIFIED BY` just wrote, with the grants root's
    // `GRANT` put on that same row.
    let mut bob = TcpStream::connect(address).unwrap();
    let bob_read = bob.try_clone().unwrap();
    let mut bob_reader = PacketReader::new(bob_read);
    authenticate(&mut bob, &mut bob_reader, "bob", b"bobpw");

    let grants = run_query(&mut bob, &mut bob_reader, "SHOW GRANTS");
    assert_eq!(
        grants,
        vec![
            vec!["GRANT USAGE ON *.* TO `bob`@`%`".to_owned()],
            vec!["GRANT SELECT ON `test`.* TO `bob`@`%`".to_owned()],
        ],
        "bob's own scoped grant, over the real wire: {grants:?}"
    );

    // Without PROCESS, bob's own SHOW PROCESSLIST / information_schema query
    // sees only bob's own connection -- root's row is hidden.
    let before = run_query(&mut bob, &mut bob_reader, "SHOW PROCESSLIST");
    assert_eq!(before.len(), 1, "bob has no PROCESS yet: {before:?}");
    assert_eq!(before[0][1], "bob");
    let before_schema = run_query(
        &mut bob,
        &mut bob_reader,
        "SELECT id, user FROM information_schema.processlist",
    );
    assert_eq!(before_schema.len(), 1, "{before_schema:?}");

    // root grants PROCESS to the ALREADY-OPEN bob connection -- no
    // reconnect, no cache to invalidate: the very next query on bob's
    // existing socket sees the change.
    assert_eq!(
        run_write(
            &mut root,
            &mut root_reader,
            "GRANT PROCESS ON *.* TO 'bob'@'%'"
        ),
        0
    );
    let after = run_query(&mut bob, &mut bob_reader, "SHOW PROCESSLIST");
    assert_eq!(
        after.len(),
        2,
        "PROCESS makes root's connection visible too, live: {after:?}"
    );
    let root_row = after
        .iter()
        .find(|row| row[1] == "root")
        .unwrap_or_else(|| panic!("root's row should now be visible: {after:?}"));
    let root_connection_id: u64 = root_row[0].parse().unwrap();
    let after_schema = run_query(
        &mut bob,
        &mut bob_reader,
        "SELECT id, user FROM information_schema.processlist",
    );
    assert_eq!(after_schema.len(), 2, "{after_schema:?}");

    // root REVOKEs PROCESS: bob's visibility shrinks back on the same
    // already-open connection.
    assert_eq!(
        run_write(
            &mut root,
            &mut root_reader,
            "REVOKE PROCESS ON *.* FROM 'bob'@'%'"
        ),
        0
    );
    let revoked = run_query(&mut bob, &mut bob_reader, "SHOW PROCESSLIST");
    assert_eq!(revoked.len(), 1, "PROCESS revoked, live: {revoked:?}");

    // The SAME gate reached through a ROLE, over the same two live
    // connections. `PROCESS` lives only on the role, so what bob may see
    // follows ACTIVATION, not the grant: holding the role changes nothing
    // until bob runs `SET ROLE`, and `SET ROLE NONE` takes it away again --
    // all without reconnecting, because there is no per-session privilege
    // cache on either side.
    assert_eq!(
        run_write(&mut root, &mut root_reader, "CREATE ROLE watcher"),
        0
    );
    assert_eq!(
        run_write(
            &mut root,
            &mut root_reader,
            "GRANT PROCESS ON *.* TO watcher"
        ),
        0
    );
    assert_eq!(
        run_write(&mut root, &mut root_reader, "GRANT watcher TO 'bob'@'%'"),
        0
    );
    let granted_not_active = run_query(&mut bob, &mut bob_reader, "SHOW PROCESSLIST");
    assert_eq!(
        granted_not_active.len(),
        1,
        "a granted but inactive role confers nothing: {granted_not_active:?}"
    );
    assert_eq!(
        run_query(&mut bob, &mut bob_reader, "SELECT CURRENT_ROLE()"),
        vec![vec!["NONE".to_owned()]]
    );
    assert_eq!(run_write(&mut bob, &mut bob_reader, "SET ROLE watcher"), 0);
    assert_eq!(
        run_query(&mut bob, &mut bob_reader, "SELECT CURRENT_ROLE()"),
        vec![vec!["`watcher`@`%`".to_owned()]]
    );
    let via_role = run_query(&mut bob, &mut bob_reader, "SHOW PROCESSLIST");
    assert_eq!(
        via_role.len(),
        2,
        "the activated role's PROCESS reaches the process list: {via_role:?}"
    );
    // The role line reaches the wire too, and the role's own privileges are
    // merged under bob's name while it is active.
    assert_eq!(
        run_query(&mut bob, &mut bob_reader, "SHOW GRANTS"),
        vec![
            vec!["GRANT PROCESS ON *.* TO `bob`@`%`".to_owned()],
            vec!["GRANT SELECT ON `test`.* TO `bob`@`%`".to_owned()],
            vec!["GRANT `watcher`@`%` TO `bob`@`%`".to_owned()],
        ]
    );
    assert_eq!(run_write(&mut bob, &mut bob_reader, "SET ROLE NONE"), 0);
    let deactivated = run_query(&mut bob, &mut bob_reader, "SHOW PROCESSLIST");
    assert_eq!(deactivated.len(), 1, "deactivated: {deactivated:?}");
    // Restore the state the rest of this test continues from.
    assert_eq!(
        run_write(&mut root, &mut root_reader, "DROP ROLE watcher"),
        0
    );

    // Holding neither SUPER nor CONNECTION_ADMIN, bob cannot KILL root's
    // connection -- Go's `planbuilder.go` `*ast.KillStmt` case reports
    // `ErrSpecificAccessDenied` (1227), not the unused 1095 `ErrKillDenied`.
    let (code, _state, message) = run_query_expect_error(
        &mut bob,
        &mut bob_reader,
        &format!("KILL {root_connection_id}"),
    );
    assert_eq!(code, 1227, "{message}");
    assert!(message.contains("SUPER or CONNECTION_ADMIN"), "{message}");

    // Once root grants the DYNAMIC `CONNECTION_ADMIN` -- no SUPER anywhere --
    // the SAME kill from the SAME connection succeeds and really ends root's
    // connection. That is Go's actual gate; SUPER only passes it as the
    // dynamic-privilege fallback.
    assert_eq!(
        run_write(
            &mut root,
            &mut root_reader,
            "GRANT CONNECTION_ADMIN ON *.* TO `bob`@`%`"
        ),
        0
    );
    // The dynamic grant crosses the wire as a trailing `SHOW GRANTS` line
    // AFTER every static scope, leaving the static global line at bare
    // `USAGE` (the earlier `PROCESS` having been revoked above).
    assert_eq!(
        run_query(&mut bob, &mut bob_reader, "SHOW GRANTS"),
        vec![
            vec!["GRANT USAGE ON *.* TO `bob`@`%`".to_owned()],
            vec!["GRANT SELECT ON `test`.* TO `bob`@`%`".to_owned()],
            vec!["GRANT CONNECTION_ADMIN ON *.* TO `bob`@`%`".to_owned()],
        ]
    );
    assert_eq!(
        run_write(
            &mut bob,
            &mut bob_reader,
            &format!("KILL {root_connection_id}")
        ),
        0
    );

    write_packet(&mut bob, 0, &[0x01]);
    drop(bob);
    let workers = acceptor.join().unwrap();
    let exits: Vec<ConnectionExit> = workers
        .into_iter()
        .map(|worker| worker.join().unwrap().exit)
        .collect();
    assert!(
        exits.contains(&ConnectionExit::Killed),
        "root's connection reports its kill: {exits:?}"
    );
    assert!(exits.contains(&ConnectionExit::Quit), "{exits:?}");
}

/// The account LIFECYCLE over TCP, which only a real handshake can prove:
/// root creates an account with a password at runtime; a brand-new
/// connection authenticates as it; the WRONG password on an otherwise
/// identical handshake is rejected with 1045; `ALTER USER ... IDENTIFIED BY`
/// changes which password the NEXT login accepts; and after `DROP USER` the
/// account can no longer log in at all.
///
/// None of this is reachable in-process: `tidb_session::Session` never
/// verifies a password, so a registry unit test cannot tell a stored
/// `authentication_string` that actually gates logins from one that is
/// merely written down.
#[test]
fn a_runtime_created_account_can_log_in_over_tcp_until_it_is_dropped() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let store = Arc::new(users());
    let node = node_over(&store);
    let factory = Arc::clone(node.factory());

    let acceptor_factory = Arc::clone(&factory);
    let acceptor_store = Arc::clone(&store);
    let acceptor_tracker = Arc::clone(&tracker);
    // root's connection plus the five login attempts below, each of which
    // reaches the server whether or not it authenticates.
    let acceptor = std::thread::spawn(move || {
        let mut workers = Vec::new();
        for _ in 0..6 {
            let (stream, peer_addr) = listener.accept().unwrap();
            let factory = Arc::clone(&acceptor_factory);
            let store = Arc::clone(&acceptor_store);
            let tracker = Arc::clone(&acceptor_tracker);
            workers.push(std::thread::spawn(move || {
                serve_mysql_connection(
                    stream,
                    peer_addr,
                    ConnectionCancellation::default(),
                    factory.as_ref(),
                    store.as_ref(),
                    &tracker,
                    DEFAULT_MAX_ALLOWED_PACKET,
                )
                .unwrap()
            }));
        }
        workers
    });

    let mut root = TcpStream::connect(address).unwrap();
    let root_read = root.try_clone().unwrap();
    let mut root_reader = PacketReader::new(root_read);
    authenticate(&mut root, &mut root_reader, "root", b"rootpw");

    assert_eq!(
        run_write(
            &mut root,
            &mut root_reader,
            "CREATE USER 'carol'@'%' IDENTIFIED BY 'carolpw'"
        ),
        0
    );

    // The right password authenticates: the account created by SQL a moment
    // ago is a real login.
    {
        let mut carol = TcpStream::connect(address).unwrap();
        let carol_read = carol.try_clone().unwrap();
        let mut carol_reader = PacketReader::new(carol_read);
        authenticate(&mut carol, &mut carol_reader, "carol", b"carolpw");
        let grants = run_query(&mut carol, &mut carol_reader, "SHOW GRANTS");
        assert_eq!(
            grants,
            vec![vec!["GRANT USAGE ON *.* TO `carol`@`%`".to_owned()]],
            "carol's own row, over the real wire: {grants:?}"
        );
        write_packet(&mut carol, 0, &[0x01]);
    }

    // The wrong password on the same account is refused with 1045/28000.
    {
        let mut wrong = TcpStream::connect(address).unwrap();
        let wrong_read = wrong.try_clone().unwrap();
        let mut wrong_reader = PacketReader::new(wrong_read);
        let reply = try_authenticate(&mut wrong, &mut wrong_reader, "carol", b"wrongpw");
        assert_eq!(reply[0], 0xff, "wrong password must be an ERR: {reply:?}");
        assert_eq!(u16::from_le_bytes([reply[1], reply[2]]), 1045);
        assert_eq!(&reply[4..9], b"28000");
    }

    // `ALTER USER ... IDENTIFIED BY` moves the account to a new password:
    // the old one now fails and the new one succeeds.
    assert_eq!(
        run_write(
            &mut root,
            &mut root_reader,
            "ALTER USER 'carol'@'%' IDENTIFIED BY 'carolpw2'"
        ),
        0
    );
    {
        let mut stale = TcpStream::connect(address).unwrap();
        let stale_read = stale.try_clone().unwrap();
        let mut stale_reader = PacketReader::new(stale_read);
        let reply = try_authenticate(&mut stale, &mut stale_reader, "carol", b"carolpw");
        assert_eq!(u16::from_le_bytes([reply[1], reply[2]]), 1045, "{reply:?}");
    }
    {
        let mut carol = TcpStream::connect(address).unwrap();
        let carol_read = carol.try_clone().unwrap();
        let mut carol_reader = PacketReader::new(carol_read);
        authenticate(&mut carol, &mut carol_reader, "carol", b"carolpw2");
        write_packet(&mut carol, 0, &[0x01]);
    }

    // `DROP USER` removes the login itself, not just the grants.
    assert_eq!(
        run_write(&mut root, &mut root_reader, "DROP USER 'carol'@'%'"),
        0
    );
    let mut dropped = TcpStream::connect(address).unwrap();
    let dropped_read = dropped.try_clone().unwrap();
    let mut dropped_reader = PacketReader::new(dropped_read);
    let reply = try_authenticate(&mut dropped, &mut dropped_reader, "carol", b"carolpw2");
    assert_eq!(
        u16::from_le_bytes([reply[1], reply[2]]),
        1045,
        "a dropped account cannot log in: {reply:?}"
    );

    write_packet(&mut root, 0, &[0x01]);
    drop(root);
    let workers = acceptor.join().unwrap();
    let exits: Vec<ConnectionExit> = workers
        .into_iter()
        .map(|worker| worker.join().unwrap().exit)
        .collect();
    assert_eq!(
        exits
            .iter()
            .filter(|exit| **exit == ConnectionExit::AuthenticationRejected)
            .count(),
        3,
        "wrong password, stale password, and dropped account: {exits:?}"
    );
}

/// `CREATE USER ... IDENTIFIED WITH caching_sha2_password BY '<password>'`
/// creates an account that can then LOG IN, through the same statement path
/// every other account in this file uses.
///
/// The wire front end no longer forces every client onto
/// `mysql_native_password`: it switches to the ACCOUNT's plugin, and for the
/// two hashing plugins runs Go's full-authentication exchange. A client that
/// nevertheless offers a native scramble is simply switched, exactly as Go
/// switches it. The exchange itself is pinned packet by packet in
/// `hashing_plugin_auth_source.rs`; what this test adds is that the account
/// `CREATE USER` wrote -- not a hand-built registry row -- is the one that
/// opens.
#[test]
fn a_caching_sha2_password_account_creates_and_then_logs_in() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let store = Arc::new(users());
    let node = node_over(&store);
    let factory = Arc::clone(node.factory());

    let acceptor_factory = Arc::clone(&factory);
    let acceptor_store = Arc::clone(&store);
    let acceptor_tracker = Arc::clone(&tracker);
    // root's connection plus the one native login attempt below.
    let acceptor = std::thread::spawn(move || {
        let mut workers = Vec::new();
        for _ in 0..2 {
            let (stream, peer_addr) = listener.accept().unwrap();
            let factory = Arc::clone(&acceptor_factory);
            let store = Arc::clone(&acceptor_store);
            let tracker = Arc::clone(&acceptor_tracker);
            workers.push(std::thread::spawn(move || {
                serve_mysql_connection(
                    stream,
                    peer_addr,
                    ConnectionCancellation::default(),
                    factory.as_ref(),
                    store.as_ref(),
                    &tracker,
                    DEFAULT_MAX_ALLOWED_PACKET,
                )
                .unwrap()
            }));
        }
        workers
    });

    let mut root = TcpStream::connect(address).unwrap();
    let root_read = root.try_clone().unwrap();
    let mut root_reader = PacketReader::new(root_read);
    authenticate(&mut root, &mut root_reader, "root", b"rootpw");

    assert_eq!(
        run_write(
            &mut root,
            &mut root_reader,
            "CREATE USER 'dana'@'%' IDENTIFIED WITH caching_sha2_password BY 'danapw'"
        ),
        0
    );
    // The account exists and prints like any other -- `IDENTIFIED WITH`
    // does not stop it from being a real, grantable account.
    let grants = run_query(&mut root, &mut root_reader, "SHOW GRANTS FOR 'dana'@'%'");
    assert_eq!(
        grants,
        vec![vec!["GRANT USAGE ON *.* TO `dana`@`%`".to_owned()]],
        "a caching_sha2_password account is a real account: {grants:?}"
    );

    // dana connects. The client offers a native scramble; the server
    // switches it to the account's plugin, answers fastAuthFail, and takes
    // the cleartext.
    let mut dana = TcpStream::connect(address).unwrap();
    let dana_read = dana.try_clone().unwrap();
    let mut dana_reader = PacketReader::new(dana_read);
    let switch = try_authenticate(&mut dana, &mut dana_reader, "dana", b"danapw");
    assert_eq!(
        switch[0], 0xfe,
        "the account's plugin drives an auth switch: {switch:?}"
    );
    assert!(switch[1..].starts_with(b"caching_sha2_password\0"));
    write_packet(&mut dana, 3, b"scramble-the-server-discards");
    dana_reader.set_sequence(4);
    assert_eq!(dana_reader.read_packet().unwrap(), vec![1, 4]);
    write_packet(&mut dana, 5, b"danapw\0");
    dana_reader.set_sequence(6);
    let ok = dana_reader.read_packet().unwrap();
    assert_eq!(ok[0], 0, "dana's login succeeds: {ok:?}");

    write_packet(&mut dana, 0, &[0x01]);
    drop(dana);
    write_packet(&mut root, 0, &[0x01]);
    drop(root);
    let workers = acceptor.join().unwrap();
    let exits: Vec<ConnectionExit> = workers
        .into_iter()
        .map(|worker| worker.join().unwrap().exit)
        .collect();
    assert_eq!(
        exits
            .iter()
            .filter(|exit| **exit == ConnectionExit::AuthenticationRejected)
            .count(),
        0,
        "no login is rejected here: {exits:?}"
    );
}

/// `ALTER USER ... ACCOUNT LOCK` on a LIVE, already-logged-in-once account
/// rejects the NEXT login with a distinct errno -- 3118, not the generic
/// 1045 a bad password or unknown user gets -- matching Go's
/// `pkg/privilege/privileges.ConnectionVerification`, which checks
/// `record.AccountLocked` once the password has verified
/// (`mysql.ErrAccountHasBeenLocked`: `"Access denied for user '%s'@'%s'.
/// Account is locked."`). `ACCOUNT UNLOCK` restores the same login
/// immediately, over the same live registry a new connection reads.
///
/// None of this is reachable in-process: only the wire front end's
/// `ConfiguredUserStore::authenticate_native` runs the lock check at all.
#[test]
fn an_account_lock_rejects_the_next_login_with_3118_and_unlock_restores_it() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let store = Arc::new(users());
    let node = node_over(&store);
    let factory = Arc::clone(node.factory());

    let acceptor_factory = Arc::clone(&factory);
    let acceptor_store = Arc::clone(&store);
    let acceptor_tracker = Arc::clone(&tracker);
    // root's connection plus: eve's first (successful) login, the locked
    // login attempt, and the post-unlock login.
    let acceptor = std::thread::spawn(move || {
        let mut workers = Vec::new();
        for _ in 0..4 {
            let (stream, peer_addr) = listener.accept().unwrap();
            let factory = Arc::clone(&acceptor_factory);
            let store = Arc::clone(&acceptor_store);
            let tracker = Arc::clone(&acceptor_tracker);
            workers.push(std::thread::spawn(move || {
                serve_mysql_connection(
                    stream,
                    peer_addr,
                    ConnectionCancellation::default(),
                    factory.as_ref(),
                    store.as_ref(),
                    &tracker,
                    DEFAULT_MAX_ALLOWED_PACKET,
                )
                .unwrap()
            }));
        }
        workers
    });

    let mut root = TcpStream::connect(address).unwrap();
    let root_read = root.try_clone().unwrap();
    let mut root_reader = PacketReader::new(root_read);
    authenticate(&mut root, &mut root_reader, "root", b"rootpw");

    assert_eq!(
        run_write(
            &mut root,
            &mut root_reader,
            "CREATE USER 'eve'@'%' IDENTIFIED BY 'evepw'"
        ),
        0
    );

    // Before the lock, eve logs in normally.
    {
        let mut eve = TcpStream::connect(address).unwrap();
        let eve_read = eve.try_clone().unwrap();
        let mut eve_reader = PacketReader::new(eve_read);
        authenticate(&mut eve, &mut eve_reader, "eve", b"evepw");
        write_packet(&mut eve, 0, &[0x01]);
    }

    assert_eq!(
        run_write(
            &mut root,
            &mut root_reader,
            "ALTER USER 'eve'@'%' ACCOUNT LOCK"
        ),
        0
    );

    // Locked: the SAME correct password is refused, with 3118/HY000, not
    // the generic 1045/28000 access-denied.
    {
        let mut eve = TcpStream::connect(address).unwrap();
        let eve_read = eve.try_clone().unwrap();
        let mut eve_reader = PacketReader::new(eve_read);
        let reply = try_authenticate(&mut eve, &mut eve_reader, "eve", b"evepw");
        assert_eq!(reply[0], 0xff, "a locked account must be an ERR: {reply:?}");
        assert_eq!(u16::from_le_bytes([reply[1], reply[2]]), 3118, "{reply:?}");
        assert_eq!(&reply[4..9], b"HY000");
        let message = String::from_utf8_lossy(&reply[9..]);
        assert_eq!(
            message, "Access denied for user 'eve'@'127.0.0.1'. Account is locked.",
            "{reply:?}"
        );
    }

    assert_eq!(
        run_write(
            &mut root,
            &mut root_reader,
            "ALTER USER 'eve'@'%' ACCOUNT UNLOCK"
        ),
        0
    );

    // Unlocked: the same correct password authenticates again.
    {
        let mut eve = TcpStream::connect(address).unwrap();
        let eve_read = eve.try_clone().unwrap();
        let mut eve_reader = PacketReader::new(eve_read);
        authenticate(&mut eve, &mut eve_reader, "eve", b"evepw");
        write_packet(&mut eve, 0, &[0x01]);
    }

    write_packet(&mut root, 0, &[0x01]);
    drop(root);
    let workers = acceptor.join().unwrap();
    let exits: Vec<ConnectionExit> = workers
        .into_iter()
        .map(|worker| worker.join().unwrap().exit)
        .collect();
    assert_eq!(
        exits
            .iter()
            .filter(|exit| **exit == ConnectionExit::AuthenticationRejected)
            .count(),
        1,
        "only the locked-account login attempt is rejected: {exits:?}"
    );
}

/// `FAILED_LOGIN_ATTEMPTS` / `PASSWORD_LOCK_TIME` auto-lock, proven over real
/// TCP connections because that is the only place it exists: the counter is
/// bumped by the wire front end's authenticator, not by any statement.
///
/// Two wrong passwords against a `FAILED_LOGIN_ATTEMPTS 2 PASSWORD_LOCK_TIME
/// 3` account lock it -- the FIRST reporting the ordinary 1045 and the SECOND
/// 3955 -- after which even the RIGHT password gets 3955 with Go's captured
/// sentence, and `ALTER USER ... ACCOUNT UNLOCK` from another connection
/// restores the login over the same live registry.
#[test]
fn failed_login_attempts_auto_lock_reports_3955_over_the_wire_until_unlocked() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let store = Arc::new(users());
    let node = node_over(&store);
    let factory = Arc::clone(node.factory());

    let acceptor_factory = Arc::clone(&factory);
    let acceptor_store = Arc::clone(&store);
    let acceptor_tracker = Arc::clone(&tracker);
    // root's connection plus mallory's four attempts: two wrong passwords,
    // the right password while locked, and the right password after unlock.
    let acceptor = std::thread::spawn(move || {
        let mut workers = Vec::new();
        for _ in 0..5 {
            let (stream, peer_addr) = listener.accept().unwrap();
            let factory = Arc::clone(&acceptor_factory);
            let store = Arc::clone(&acceptor_store);
            let tracker = Arc::clone(&acceptor_tracker);
            workers.push(std::thread::spawn(move || {
                serve_mysql_connection(
                    stream,
                    peer_addr,
                    ConnectionCancellation::default(),
                    factory.as_ref(),
                    store.as_ref(),
                    &tracker,
                    DEFAULT_MAX_ALLOWED_PACKET,
                )
                .unwrap()
            }));
        }
        workers
    });

    let mut root = TcpStream::connect(address).unwrap();
    let root_read = root.try_clone().unwrap();
    let mut root_reader = PacketReader::new(root_read);
    authenticate(&mut root, &mut root_reader, "root", b"rootpw");
    assert_eq!(
        run_write(
            &mut root,
            &mut root_reader,
            "CREATE USER 'mallory'@'%' IDENTIFIED BY 'mallorypw' \
             FAILED_LOGIN_ATTEMPTS 2 PASSWORD_LOCK_TIME 3"
        ),
        0
    );
    // The policy is visible where a DBA would look for it.
    assert_eq!(
        run_query(
            &mut root,
            &mut root_reader,
            "SHOW CREATE USER 'mallory'@'%'"
        )[0][0],
        "CREATE USER `mallory`@`%` IDENTIFIED WITH 'mysql_native_password' \
         AS '*9C07CAE3178C7DCA67D1A409B633937A6ABE6125' REQUIRE NONE \
         PASSWORD EXPIRE DEFAULT ACCOUNT UNLOCK PASSWORD HISTORY DEFAULT \
         PASSWORD REUSE INTERVAL DEFAULT FAILED_LOGIN_ATTEMPTS 2 PASSWORD_LOCK_TIME 3"
    );

    let attempt = |password: &[u8]| {
        let mut client = TcpStream::connect(address).unwrap();
        let client_read = client.try_clone().unwrap();
        let mut reader = PacketReader::new(client_read);
        try_authenticate(&mut client, &mut reader, "mallory", password)
    };

    // Attempt 1 -- below the limit, so the ordinary access-denied.
    let reply = attempt(b"wrong");
    assert_eq!(reply[0], 0xff, "{reply:?}");
    assert_eq!(u16::from_le_bytes([reply[1], reply[2]]), 1045, "{reply:?}");

    // Attempt 2 -- reaches FAILED_LOGIN_ATTEMPTS, so it both locks the
    // account and reports 3955 with the full lock time remaining.
    let locked_message = "Access denied for user 'mallory'@'%'. Account is blocked for 3 day(s) \
                          (3 day(s) remaining) due to 2 consecutive failed logins.";
    let reply = attempt(b"wrong");
    assert_eq!(reply[0], 0xff, "{reply:?}");
    assert_eq!(u16::from_le_bytes([reply[1], reply[2]]), 3955, "{reply:?}");
    assert_eq!(&reply[4..9], b"HY000");
    assert_eq!(String::from_utf8_lossy(&reply[9..]), locked_message);

    // Attempt 3 -- the CORRECT password, refused all the same. This is the
    // whole point of the feature and the one thing a password check alone
    // could never do.
    let reply = attempt(b"mallorypw");
    assert_eq!(u16::from_le_bytes([reply[1], reply[2]]), 3955, "{reply:?}");
    assert_eq!(String::from_utf8_lossy(&reply[9..]), locked_message);

    assert_eq!(
        run_write(
            &mut root,
            &mut root_reader,
            "ALTER USER 'mallory'@'%' ACCOUNT UNLOCK"
        ),
        0
    );

    // Attempt 4 -- unlocked, so the same correct password gets in.
    {
        let mut client = TcpStream::connect(address).unwrap();
        let client_read = client.try_clone().unwrap();
        let mut reader = PacketReader::new(client_read);
        authenticate(&mut client, &mut reader, "mallory", b"mallorypw");
        write_packet(&mut client, 0, &[0x01]);
    }

    write_packet(&mut root, 0, &[0x01]);
    drop(root);
    let workers = acceptor.join().unwrap();
    let exits: Vec<ConnectionExit> = workers
        .into_iter()
        .map(|worker| worker.join().unwrap().exit)
        .collect();
    assert_eq!(
        exits
            .iter()
            .filter(|exit| **exit == ConnectionExit::AuthenticationRejected)
            .count(),
        3,
        "the three refused attempts, and only those: {exits:?}"
    );
}

/// `SET GLOBAL` over the real wire: one connection's `SET GLOBAL
/// autocommit = OFF` is invisible to an ALREADY-OPEN peer's plain `@@x` (its
/// session copy, made at connect) but visible immediately through that same
/// peer's `@@global.x` -- and a BRAND NEW connection opened afterward
/// inherits the new value as its own session default. This is the wire-level
/// proof of the rule `tidb_variable::vars` documents and the in-process
/// `tidb_session::tests_global_vars` module unit-tests: two independently
/// authenticated connections must actually share ONE `GlobalSysvars` table
/// (the node's, booted over the store), not two private copies that happen
/// to start equal.
#[test]
fn set_global_is_visible_to_a_peer_only_through_the_global_form_over_tcp() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let store = Arc::new(users());
    // Same pairing `run_configured_node` uses in production: one node
    // sharing the SAME `GlobalSysvars` this store's own login path reads
    // `default_password_lifetime` from.
    let node = node_over(&store);
    let factory = Arc::clone(node.factory());

    let acceptor_factory = Arc::clone(&factory);
    let acceptor_store = Arc::clone(&store);
    let acceptor_tracker = Arc::clone(&tracker);
    let acceptor = std::thread::spawn(move || {
        let mut workers = Vec::new();
        for _ in 0..3 {
            let (stream, peer_addr) = listener.accept().unwrap();
            let factory = Arc::clone(&acceptor_factory);
            let store = Arc::clone(&acceptor_store);
            let tracker = Arc::clone(&acceptor_tracker);
            workers.push(std::thread::spawn(move || {
                serve_mysql_connection(
                    stream,
                    peer_addr,
                    ConnectionCancellation::default(),
                    factory.as_ref(),
                    store.as_ref(),
                    &tracker,
                    DEFAULT_MAX_ALLOWED_PACKET,
                )
                .unwrap()
            }));
        }
        workers
    });

    let mut root = TcpStream::connect(address).unwrap();
    let root_read = root.try_clone().unwrap();
    let mut root_reader = PacketReader::new(root_read);
    authenticate(&mut root, &mut root_reader, "root", b"rootpw");

    // A peer connects BEFORE the SET GLOBAL.
    let mut peer = TcpStream::connect(address).unwrap();
    let peer_read = peer.try_clone().unwrap();
    let mut peer_reader = PacketReader::new(peer_read);
    authenticate(&mut peer, &mut peer_reader, "root", b"rootpw");
    assert_eq!(
        run_query(&mut peer, &mut peer_reader, "SELECT @@autocommit"),
        vec![vec!["1".to_owned()]]
    );

    // root has SUPER by default, so `SET GLOBAL` is not itself refused here
    // -- that gate has its own coverage in `tests_global_vars`.
    assert_eq!(
        run_write(&mut root, &mut root_reader, "SET GLOBAL autocommit = OFF"),
        0
    );

    // The already-open peer's own session copy did not move...
    assert_eq!(
        run_query(&mut peer, &mut peer_reader, "SELECT @@autocommit"),
        vec![vec!["1".to_owned()]]
    );
    // ...but its `@@global` read sees the new value immediately, over the
    // real socket, with no reconnect.
    assert_eq!(
        run_query(&mut peer, &mut peer_reader, "SELECT @@global.autocommit"),
        vec![vec!["0".to_owned()]]
    );

    // A THIRD, brand new connection opened AFTER the SET GLOBAL inherits it
    // as its own session default.
    let mut fresh = TcpStream::connect(address).unwrap();
    let fresh_read = fresh.try_clone().unwrap();
    let mut fresh_reader = PacketReader::new(fresh_read);
    authenticate(&mut fresh, &mut fresh_reader, "root", b"rootpw");
    assert_eq!(
        run_query(&mut fresh, &mut fresh_reader, "SELECT @@autocommit"),
        vec![vec!["0".to_owned()]]
    );

    write_packet(&mut root, 0, &[0x01]);
    write_packet(&mut peer, 0, &[0x01]);
    write_packet(&mut fresh, 0, &[0x01]);
    drop(root);
    drop(peer);
    drop(fresh);
    acceptor.join().unwrap();
}

/// The column definition's advertised collation id and the row bytes of one
/// query, read straight off the wire.
fn query_metadata_and_rows(
    client: &mut TcpStream,
    reader: &mut PacketReader<TcpStream>,
    sql: &str,
) -> (Vec<u16>, Vec<Vec<Vec<u8>>>) {
    let mut command = vec![COM_QUERY];
    command.extend_from_slice(sql.as_bytes());
    write_packet(client, 0, &command);
    reader.set_sequence(1);

    let first = reader.read_packet().unwrap();
    assert_ne!(first[0], 0xff, "{sql} errored: {first:?}");
    let column_count = usize::from(first[0]);
    let mut charsets = Vec::new();
    for _ in 0..column_count {
        let definition = reader.read_packet().unwrap();
        let mut rest = definition.as_slice();
        // catalog, schema, table, org_table, name, org_name
        for _ in 0..6 {
            read_length_encoded_string(&mut rest);
        }
        // The fixed-length tail opens with 0x0c and then the collation id.
        assert_eq!(rest[0], 0x0c);
        charsets.push(u16::from_le_bytes([rest[1], rest[2]]));
    }
    let mut rows = Vec::new();
    loop {
        let packet = reader.read_packet().unwrap();
        if packet[0] == 0xfe && packet.len() < 9 + 4 {
            break;
        }
        let mut remaining = packet.as_slice();
        let mut row = Vec::new();
        for _ in 0..column_count {
            row.push(read_length_encoded_string(&mut remaining));
        }
        rows.push(row);
    }
    (charsets, rows)
}

/// `@@character_set_results` must reach the WIRE: it decides the collation id
/// a column definition advertises and the bytes a string cell is written in.
///
/// Go threads `clientConn.rsEncoder` -- built by `initResultEncoder` from
/// this variable at the top of every command -- through `Info.Dump` and
/// `FormatValueText` (`pkg/server/conn.go`, `pkg/format/textrow`). This tier
/// had the faithful encoder and never called it from the live path, so
/// setting the variable changed nothing a client could see.
///
/// `ascii` is the sharp case: Go's `OpEncodeReplace` writes `?` for a group
/// the target charset cannot hold, and the definition advertises ascii's
/// default collation (65) rather than the column's utf8mb4 (46).
#[test]
fn character_set_results_changes_the_metadata_charset_and_the_row_bytes_over_tcp() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let store = Arc::new(users());
    let node = node_over(&store);
    let factory = Arc::clone(node.factory());

    let acceptor_factory = Arc::clone(&factory);
    let acceptor_store = Arc::clone(&store);
    let acceptor_tracker = Arc::clone(&tracker);
    let acceptor = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        std::thread::spawn(move || {
            serve_mysql_connection(
                stream,
                peer_addr,
                ConnectionCancellation::default(),
                acceptor_factory.as_ref(),
                acceptor_store.as_ref(),
                &acceptor_tracker,
                DEFAULT_MAX_ALLOWED_PACKET,
            )
            .unwrap()
        })
    });

    let mut client = TcpStream::connect(address).unwrap();
    let client_read = client.try_clone().unwrap();
    let mut reader = PacketReader::new(client_read);
    authenticate(&mut client, &mut reader, "root", b"rootpw");

    // The default: utf8mb4 out, so the multi-byte text survives and the
    // definition advertises utf8mb4's default collation.
    let (charsets, rows) =
        query_metadata_and_rows(&mut client, &mut reader, "SELECT 'caf\u{e9}' AS c");
    assert_eq!(charsets, vec![46], "utf8mb4 default collation id");
    assert_eq!(rows, vec![vec!["caf\u{e9}".as_bytes().to_vec()]]);

    // ascii out: the definition advertises ascii's default collation and the
    // byte the target charset cannot hold becomes Go's `?` replacement.
    run_write(
        &mut client,
        &mut reader,
        "SET character_set_results = 'ascii'",
    );
    let (charsets, rows) =
        query_metadata_and_rows(&mut client, &mut reader, "SELECT 'caf\u{e9}' AS c");
    assert_eq!(charsets, vec![65], "ascii default collation id");
    assert_eq!(rows, vec![vec![b"caf?".to_vec()]]);

    // Back to the unset state, which leaves everything in the column charset.
    run_write(
        &mut client,
        &mut reader,
        "SET character_set_results = 'utf8mb4'",
    );
    let (charsets, rows) =
        query_metadata_and_rows(&mut client, &mut reader, "SELECT 'caf\u{e9}' AS c");
    assert_eq!(charsets, vec![46]);
    assert_eq!(rows, vec![vec!["caf\u{e9}".as_bytes().to_vec()]]);

    drop(client);
    let _ = acceptor.join();
}

/// Go `TestClientErrors` (`pkg/server/tests/commontest/tidb_test.go`,
/// `RunTestInfoschemaClientErrors`): an ERR packet counts one error and the
/// statement's warnings count at the flush, under the connection's user and
/// host, in the three `client_errors_summary_*` tables.
#[test]
fn test_client_errors() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let store = Arc::new(users());
    let node = node_over(&store);
    let factory = Arc::clone(node.factory());
    let acceptor = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            factory.as_ref(),
            store.as_ref(),
            &tracker,
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .unwrap()
    });
    let mut client = TcpStream::connect(address).unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    authenticate(&mut client, &mut reader, "root", b"rootpw");
    run_write(&mut client, &mut reader, "CREATE DATABASE clientErrors");
    run_write(&mut client, &mut reader, "USE clientErrors");
    run_write(
        &mut client,
        &mut reader,
        "set @@tidb_enable_cache_prepare_stmt = off",
    );

    // (stmt, incrementWarnings, incrementErrors, errCode)
    let client_errors = [
        ("SELECT 0/0", true, false, 1365), // div by zero
        (
            "CREATE TABLE test_client_errors2 (a int primary key, b int primary key)",
            true,
            true,
            1068,
        ), // multiple pkeys
        ("gibberish", true, true, 1064),   // parse error
    ];
    let sources = [
        "client_errors_summary_global",
        "client_errors_summary_by_user",
        "client_errors_summary_by_host",
    ];
    let counts =
        |client: &mut TcpStream, reader: &mut PacketReader<TcpStream>, table: &str, code: u16| {
            let rows = run_query(
                client,
                reader,
                &format!(
                    "SELECT SUM(error_count), SUM(warning_count) FROM information_schema.{table} \
                 WHERE error_number = {code} GROUP BY error_number"
                ),
            );
            rows.first().map_or((0, 0), |row| {
                (
                    row[0].parse::<i64>().unwrap(),
                    row[1].parse::<i64>().unwrap(),
                )
            })
        };
    for (stmt, increment_warnings, increment_errors, code) in client_errors {
        for table in sources {
            let (mut errors, mut warnings) = counts(&mut client, &mut reader, table, code);
            if increment_errors {
                errors += 1;
            }
            if increment_warnings {
                warnings += 1;
            }
            if increment_errors {
                run_query_expect_error(&mut client, &mut reader, stmt);
            } else {
                run_query(&mut client, &mut reader, stmt);
            }
            assert_eq!(
                counts(&mut client, &mut reader, table, code),
                (errors, warnings),
                "source=information_schema.{table} code={code} statement={stmt}"
            );
        }
    }
    client.shutdown(std::net::Shutdown::Both).unwrap();
    drop(reader);
    let _ = acceptor.join();
}

/// Go `Server.checkConnectionCount`, which `openSession` runs while it reads
/// the client's handshake response: a connection over `Instance.MaxConnections`
/// (the registered clients, read live, so `SET GLOBAL max_connections`
/// applies) is answered `1040 Too many connections` with the negotiated
/// SQLSTATE after the initial handshake, and the error counts under the
/// connecting user.
#[test]
fn max_connections_is_checked_when_the_session_opens() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let tracker = Arc::new(ConnectionTracker::default());
    let store = Arc::new(users());
    let node = node_over(&store);
    let factory = Arc::clone(node.factory());
    let acceptor = std::thread::spawn(move || {
        let mut served = Vec::new();
        for _ in 0..3 {
            let (stream, peer_addr) = listener.accept().unwrap();
            let factory = Arc::clone(&factory);
            let store = Arc::clone(&store);
            let tracker = Arc::clone(&tracker);
            served.push(std::thread::spawn(move || {
                serve_mysql_connection(
                    stream,
                    peer_addr,
                    ConnectionCancellation::default(),
                    factory.as_ref(),
                    store.as_ref(),
                    &tracker,
                    DEFAULT_MAX_ALLOWED_PACKET,
                )
            }));
        }
        for connection in served {
            let _ = connection.join();
        }
    });
    tidb_config::config_tree::config::update_global(|c| c.instance.max_connections = 1);

    let mut first = TcpStream::connect(address).unwrap();
    let mut first_reader = PacketReader::new(first.try_clone().unwrap());
    authenticate(&mut first, &mut first_reader, "root", b"rootpw");

    let mut second = TcpStream::connect(address).unwrap();
    let mut second_reader = PacketReader::new(second.try_clone().unwrap());
    let reply = try_authenticate(&mut second, &mut second_reader, "root", b"rootpw");
    assert_eq!(reply[0], 0xff, "over the limit must be an ERR: {reply:?}");
    assert_eq!(u16::from_le_bytes([reply[1], reply[2]]), 1040);
    assert_eq!(&reply[3..9], b"#08004");
    assert_eq!(String::from_utf8_lossy(&reply[9..]), "Too many connections");
    let rows = run_query(
        &mut first,
        &mut first_reader,
        "SELECT error_count FROM information_schema.client_errors_summary_by_user \
         WHERE error_number = 1040 AND user = 'root'",
    );
    assert_eq!(rows, vec![vec!["1".to_owned()]]);

    // The limit is read when the session opens.
    run_write(
        &mut first,
        &mut first_reader,
        "SET GLOBAL max_connections = 0",
    );
    let mut third = TcpStream::connect(address).unwrap();
    let mut third_reader = PacketReader::new(third.try_clone().unwrap());
    authenticate(&mut third, &mut third_reader, "root", b"rootpw");

    for (client, reader) in [
        (first, first_reader),
        (second, second_reader),
        (third, third_reader),
    ] {
        let _ = client.shutdown(std::net::Shutdown::Both);
        drop(reader);
    }
    let _ = acceptor.join();
}
