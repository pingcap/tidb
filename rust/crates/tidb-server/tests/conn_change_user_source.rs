// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

//! Go `pkg/server/conn_test.go`'s `COM_CHANGE_USER` tests
//! (`TestChangeUserAuth`, `TestChangeUserAuthSwitch`), over a real socket:
//! Go `handleChangeUser` authenticates the new account on the open
//! connection, and either replaces the session or keeps the old one.

#![allow(missing_docs)]

use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use sha1::{Digest, Sha1};
use tidb_mysql::consts::{
    ClientConnectAtts, ClientConnectWithDB, ClientDeprecateEOF, ClientPluginAuth, ClientProtocol41,
    ClientSecureConnection, ComChangeUser,
};
use tidb_privilege::load::registry_from_user_rows;
use tidb_privilege::loaded::LoadedUser;
use tidb_privilege::{encode_password_for_plugin, PluginCredential};
use tidb_protocol::{PacketReader, PacketWriter, DEFAULT_MAX_ALLOWED_PACKET};
use tidb_mysql::consts::ComQuit;
use tidb_server::{
    serve_mysql_connection, AuthSwitchRequest, ConfiguredUserStore, ConnectionCancellation,
    ConnectionTracker, QueryResult, QuerySession, QuerySessionFactory, SessionContext,
};
use tidb_terror::MysqlError;

const NATIVE: &str = "mysql_native_password";
const CACHING_SHA2: &str = "caching_sha2_password";
const TIDB_SM3: &str = "tidb_sm3_password";

/// What a connection's sessions share with the test: the databases that a
/// client can use, and each session's connection attributes and database.
#[derive(Default)]
struct Sessions {
    dropped: Mutex<Vec<String>>,
    log: Mutex<Vec<String>>,
}

struct Session {
    id: usize,
    db: String,
    shared: Arc<Sessions>,
}

impl QuerySession for Session {
    fn parse_statement(&mut self, sql: &str) -> Result<tidb_ast::Stmt, MysqlError> {
        Ok(tidb_parser::parse(sql).unwrap_or_else(|_| tidb_parser::parse("SELECT 1").expect("a statement")))
    }

    fn execute_stmt<'a>(
        &'a mut self,
        sql: &str,
        _stmt: &tidb_ast::Stmt,
    ) -> Result<Option<QueryResult<'a>>, MysqlError> {
        match sql {
            "undetermined" => return Err(MysqlError::from_terror(&tidb_terror::ERR_RESULT_UNDETERMINED)),
            "duplicate" => {
                return Err(MysqlError::new(1062, *b"23000", "Duplicate entry '1' for key 't.PRIMARY'")
                    .with_identity(Some(tidb_kv::kv_errors::ERR_KEY_EXISTS.identity())))
            }
            "nowait" => {
                return Err(MysqlError::new(3572, *b"HY000", "NOWAIT")
                    .with_identity(Some(tidb_kv::tikv_errors::ERR_LOCK_ACQUIRE_FAIL_AND_NO_WAIT_SET.identity())))
            }
            _ => {}
        }
        let name = sql.strip_prefix("use ").expect("only USE is issued by these tests").trim_matches('`');
        if self.shared.dropped.lock().unwrap().iter().any(|db| db == name) {
            return Err(MysqlError::unknown(format!("Unknown database '{name}'")));
        }
        self.db = name.to_owned();
        self.shared.log.lock().unwrap().push(format!("session {} on {name}", self.id));
        Ok(None)
    }

    fn current_database(&self) -> &str {
        &self.db
    }

    fn set_connection_attributes(&mut self, attributes: std::collections::BTreeMap<String, String>) {
        self.shared.log.lock().unwrap().push(format!("session {} has {attributes:?}", self.id));
    }

    fn affected_rows(&self) -> u64 {
        3
    }

    fn last_insert_id(&self) -> u64 {
        4
    }

    fn statement_info(&self) -> Vec<u8> {
        self.db.as_bytes().to_vec()
    }
}

#[derive(Default)]
struct RecordingFactory {
    contexts: Mutex<Vec<SessionContext>>,
    keyspace: Option<Arc<tidb_keyspace::KeyspaceContext>>,
    shared: Arc<Sessions>,
}

impl QuerySessionFactory for RecordingFactory {
    type Session = Session;

    fn open_session(&self, context: SessionContext) -> Result<Self::Session, MysqlError> {
        let mut contexts = self.contexts.lock().unwrap();
        contexts.push(context);
        Ok(Session { id: contexts.len(), db: String::new(), shared: Arc::clone(&self.shared) })
    }

    fn keyspace_context(&self) -> Option<Arc<tidb_keyspace::KeyspaceContext>> {
        self.keyspace.clone()
    }
}

fn write_packet(stream: &mut TcpStream, sequence: u8, payload: &[u8]) {
    let mut writer = PacketWriter::with_sequence(stream, sequence);
    writer.write_packet(payload).unwrap();
    writer.flush().unwrap();
}

fn handshake_salt(initial: &[u8]) -> Vec<u8> {
    assert_eq!(initial[0], 10);
    let version_end = initial[1..].iter().position(|byte| *byte == 0).map(|offset| offset + 1).unwrap();
    let first = version_end + 1 + 4;
    let second = first + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10;
    let mut salt = initial[first..first + 8].to_vec();
    salt.extend_from_slice(&initial[second..second + 12]);
    salt
}

/// Go test `scramble`: the native response to `salt`, or the SHA-2/SM3
/// one (which Go never verifies: their full authentication sends the
/// cleartext).
fn scramble(plugin: &str, password: &str, salt: &[u8]) -> Vec<u8> {
    if password.is_empty() {
        return Vec::new();
    }
    if plugin == NATIVE {
        let stage_one = Sha1::digest(password.as_bytes());
        let stage_two = Sha1::digest(stage_one);
        let mut challenge = Sha1::new();
        challenge.update(salt);
        challenge.update(stage_two);
        let challenge = challenge.finalize();
        return stage_one.iter().zip(challenge.iter()).map(|(a, b)| a ^ b).collect();
    }
    // Any non-empty response drives the same next step for the hashing
    // plugins.
    b"hashing-plugin-scramble".to_vec()
}

/// The account `CREATE USER '<user>' IDENTIFIED WITH <plugin> BY
/// '<password>'` writes (Go stores a hash for SHA-2/SM3 even of '').
fn account(user: &str, plugin: &str, password: &str) -> LoadedUser {
    let stored = encode_password_for_plugin(plugin, &PluginCredential::By(password)).expect("a valid credential");
    LoadedUser::new(user, "%", plugin, &stored)
}

struct Wire {
    client: TcpStream,
    reader: PacketReader<TcpStream>,
    salt: Vec<u8>,
}

impl Wire {
    fn read(&mut self, sequence: u8) -> Vec<u8> {
        self.reader.set_sequence(sequence);
        self.reader.read_packet().unwrap()
    }
}

/// Serves one connection and logs in as `low_priv` (native, no password).
fn serve_low_priv(
    accounts: Vec<LoadedUser>,
) -> (Wire, Arc<RecordingFactory>, std::thread::JoinHandle<Result<tidb_server::ConnectionReport, String>>) {
    serve_low_priv_in(None, accounts)
}

/// [`serve_low_priv`] over a factory of `keyspace`.
fn serve_low_priv_in(
    keyspace: Option<tidb_keyspace::KeyspaceContext>,
    accounts: Vec<LoadedUser>,
) -> (Wire, Arc<RecordingFactory>, std::thread::JoinHandle<Result<tidb_server::ConnectionReport, String>>) {
    serve_low_priv_on(keyspace, registry_from_user_rows(accounts))
}

/// [`serve_low_priv`] over an account table the test goes on changing.
fn serve_low_priv_on(
    keyspace: Option<tidb_keyspace::KeyspaceContext>,
    registry: tidb_privilege::PrivilegeRegistry,
) -> (Wire, Arc<RecordingFactory>, std::thread::JoinHandle<Result<tidb_server::ConnectionReport, String>>) {
    let plugin = [NATIVE.as_bytes(), &[0]].concat();
    serve_login(keyspace, registry, ClientPluginAuth, &plugin)
}

/// Logs in as `low_priv` with these further capabilities and the fields of
/// the handshake response that they add.
fn serve_login(
    keyspace: Option<tidb_keyspace::KeyspaceContext>,
    registry: tidb_privilege::PrivilegeRegistry,
    capabilities: u32,
    fields: &[u8],
) -> (Wire, Arc<RecordingFactory>, std::thread::JoinHandle<Result<tidb_server::ConnectionReport, String>>) {
    let (mut wire, factory, worker) = start_login(keyspace, registry, capabilities, fields);
    assert_eq!(wire.read(2)[0], 0, "low_priv logs in");
    (wire, factory, worker)
}

/// [`serve_login`] up to the server's answer.
fn start_login(
    keyspace: Option<tidb_keyspace::KeyspaceContext>,
    registry: tidb_privilege::PrivilegeRegistry,
    capabilities: u32,
    fields: &[u8],
) -> (Wire, Arc<RecordingFactory>, std::thread::JoinHandle<Result<tidb_server::ConnectionReport, String>>) {
    let users = ConfiguredUserStore::from_accounts(registry);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let factory = Arc::new(RecordingFactory { keyspace: keyspace.map(Arc::new), ..Default::default() });
    let worker_factory = Arc::clone(&factory);
    let worker = std::thread::spawn(move || {
        let (stream, peer_addr) = listener.accept().unwrap();
        serve_mysql_connection(
            stream,
            peer_addr,
            ConnectionCancellation::default(),
            worker_factory.as_ref(),
            &users,
            &Arc::new(ConnectionTracker::default()),
            DEFAULT_MAX_ALLOWED_PACKET,
        )
        .map_err(|error| format!("{error:?}"))
    });
    let mut client = TcpStream::connect(address).unwrap();
    let mut reader = PacketReader::new(client.try_clone().unwrap());
    reader.set_sequence(0);
    let greeting = reader.read_packet().unwrap();
    let salt = handshake_salt(&greeting);
    let capabilities = ClientProtocol41 | ClientSecureConnection | ClientDeprecateEOF | capabilities;
    let mut response = Vec::new();
    response.extend_from_slice(&capabilities.to_le_bytes());
    response.extend_from_slice(&(DEFAULT_MAX_ALLOWED_PACKET as u32).to_le_bytes());
    response.push(46);
    response.extend_from_slice(&[0; 23]);
    response.extend_from_slice(b"low_priv\0");
    response.push(0);
    response.extend_from_slice(fields);
    write_packet(&mut client, 1, &response);
    (Wire { client, reader, salt }, factory, worker)
}

/// A `COM_CHANGE_USER` payload: user, auth, an empty database, the
/// two-byte character set, then the plugin (`None`: no plugin field).
fn change_user_packet(user: &str, auth: &[u8], plugin: Option<&str>) -> Vec<u8> {
    let mut data = vec![ComChangeUser];
    data.extend_from_slice(user.as_bytes());
    data.push(0);
    data.push(u8::try_from(auth.len()).unwrap());
    data.extend_from_slice(auth);
    data.extend_from_slice(&[0, 0, 0]); // empty database and two-byte character set
    if let Some(plugin) = plugin {
        data.extend_from_slice(plugin.as_bytes());
        data.push(0);
    }
    data
}

fn quit(mut wire: Wire, worker: std::thread::JoinHandle<Result<tidb_server::ConnectionReport, String>>) {
    write_packet(&mut wire.client, 0, &[ComQuit]);
    worker.join().unwrap().unwrap();
}

/// Go `TestChangeUserAuth`: a change that fails (`ChangeUserAuthSwitch`)
/// answers its error and keeps the connection's session and user.
#[test]
fn test_change_user_auth() {
    // The failpoint is process-wide and fails every change of user, so the
    // test runs in its own process.
    if tidb_test_isolation::isolate_process_globals() {
        return;
    }
    let (mut wire, factory, worker) = serve_low_priv(vec![account("low_priv", NATIVE, ""), account("user1", NATIVE, "")]);
    {
        let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/server/ChangeUserAuthSwitch", r#"return("TestChangeUserAuth")"#);
        write_packet(&mut wire.client, 0, &change_user_packet("user1", &[], Some("unknown")));
        let error = wire.read(1);
        assert_eq!(error[0], 0xff, "an error packet");
        assert!(String::from_utf8_lossy(&error).ends_with("TestChangeUserAuth"), "{error:?}");
    }
    assert_eq!(factory.contexts.lock().unwrap().len(), 1, "the old session stays");
    // The connection still answers commands.
    write_packet(&mut wire.client, 0, &[0x0e]); // COM_PING
    assert_eq!(wire.read(1)[0], 0);
    quit(wire, worker);
}

/// Go `userForErrorStats`: an error counts for the connection's user after
/// its login, and for the empty user before: the name need not exist.
#[test]
fn errors_count_for_the_user_after_the_login() {
    let count = |user: &str, code: u16| {
        tidb_errno::infoschema::user_stats("")
            .get(user)
            .and_then(|codes| codes.get(&code))
            .map_or(0, |summary| summary.error_count)
    };
    let accounts = || vec![account("low_priv", NATIVE, ""), account("counted_user", NATIVE, "")];
    let access_denied = 1045;
    let before = count("", access_denied);
    let registry = registry_from_user_rows(vec![account("counted_user", NATIVE, "")]);
    let plugin = [NATIVE.as_bytes(), &[0]].concat();
    let (mut wire, _factory, worker) = start_login(None, registry, ClientPluginAuth, &plugin);
    assert_eq!(wire.read(2)[0], 0xff, "low_priv does not exist");
    worker.join().unwrap().unwrap();
    assert_eq!((count("", access_denied), count("low_priv", access_denied)), (before + 1, 0));

    // A refused change counts for the user that stays, and what comes after
    // a change counts for the new one.
    let (mut wire, _factory, worker) = serve_low_priv(accounts());
    let malformed = |wire: &mut Wire| {
        write_packet(&mut wire.client, 0, &[ComChangeUser, b'x', 0]);
        assert_eq!(wire.read(1)[0], 0xff, "a malformed packet");
    };
    let code = 1105;
    let old_user = count("low_priv", code);
    malformed(&mut wire);
    assert!(count("low_priv", code) > old_user);
    write_packet(&mut wire.client, 0, &change_user_packet("counted_user", &[], Some(NATIVE)));
    assert_eq!(wire.read(1)[0], 0, "OK");
    malformed(&mut wire);
    quit(wire, worker);
    assert_eq!(count("counted_user", code), 1);
}

/// Go `handleResetConnection` reopens the session for `SessionVars.User`, the
/// account that the last change of user left, not the one that logged in.
#[test]
fn a_reset_keeps_the_changed_user() {
    let (mut wire, factory, worker) = serve_low_priv(vec![account("low_priv", NATIVE, ""), account("user1", NATIVE, "")]);
    write_packet(&mut wire.client, 0, &change_user_packet("user1", &[], Some(NATIVE)));
    assert_eq!(wire.read(1)[0], 0, "OK");
    write_packet(&mut wire.client, 0, &[0x1f]); // COM_RESET_CONNECTION
    assert_eq!(wire.read(1)[0], 0, "OK");
    let users: Vec<_> =
        factory.contexts.lock().unwrap().iter().map(|context| context.identity.username().to_owned()).collect();
    assert_eq!(users, ["low_priv", "user1", "user1"]);
    quit(wire, worker);
}

/// On a multi-keyspace node a change of user stays in the connection's
/// keyspace, as its login did (multi-keyspace design §6.1): a plain name is
/// that keyspace's prefixed account, and another keyspace's prefix is
/// refused with the old session kept.
#[test]
fn a_change_of_user_stays_in_the_connections_keyspace() {
    // The mode is process-wide and every login reads it, so the test runs in
    // its own process.
    if tidb_test_isolation::isolate_process_globals() {
        return;
    }
    tidb_keyspace::set_multi_keyspace_mode(true);
    let (mut wire, factory, worker) = serve_low_priv_in(
        Some(tidb_keyspace::KeyspaceContext::new("ks_a", Some(1))),
        ["ks_a.low_priv", "ks_a.user1", "ks_b.user1", "ks_a.ks_b.user1"]
            .map(|user| account(user, NATIVE, ""))
            .to_vec(),
    );
    // A session token names no keyspace, so it opens no session here.
    for (user, plugin, code) in [
        ("ks_b.user1", NATIVE, tidb_errno::errcode::ErrUserPrefixMismatch),
        ("user1", "tidb_session_token", tidb_errno::errcode::ErrAccessDenied),
    ] {
        write_packet(&mut wire.client, 0, &change_user_packet(user, b"token", Some(plugin)));
        let error = wire.read(1);
        assert_eq!(error[0], 0xff, "an error packet");
        assert_eq!(u16::from_le_bytes([error[1], error[2]]), code, "{user}");
    }
    assert_eq!(factory.contexts.lock().unwrap().len(), 1, "the old session stays");

    write_packet(&mut wire.client, 0, &change_user_packet("user1", &[], Some(NATIVE)));
    assert_eq!(wire.read(1)[0], 0, "OK");
    assert_eq!(factory.contexts.lock().unwrap()[1].identity.username(), "ks_a.user1");
    quit(wire, worker);
}

/// On a multi-keyspace node a reset reopens the session in the connection's
/// keyspace for the account the last change of user left: a refused change
/// to another keyspace leaves the login's account, and an accepted change
/// within the keyspace leaves its prefixed account.
#[test]
fn a_reset_after_a_change_of_user_keeps_the_user_and_its_keyspace() {
    // The mode is process-wide and every login reads it, so the test runs in
    // its own process.
    if tidb_test_isolation::isolate_process_globals() {
        return;
    }
    tidb_keyspace::set_multi_keyspace_mode(true);
    let (mut wire, factory, worker) = serve_low_priv_in(
        Some(tidb_keyspace::KeyspaceContext::new("ks_a", Some(1))),
        ["ks_a.low_priv", "ks_a.user1", "ks_b.user1"].map(|user| account(user, NATIVE, "")).to_vec(),
    );
    // A change to another keyspace's account is refused, so the reset
    // reopens the login's account.
    write_packet(&mut wire.client, 0, &change_user_packet("ks_b.user1", &[], Some(NATIVE)));
    let error = wire.read(1);
    assert_eq!(error[0], 0xff, "an error packet");
    assert_eq!(u16::from_le_bytes([error[1], error[2]]), tidb_errno::errcode::ErrUserPrefixMismatch);
    write_packet(&mut wire.client, 0, &[0x1f]); // COM_RESET_CONNECTION
    assert_eq!(wire.read(1)[0], 0, "OK");
    // A change within the keyspace, then a reset, keeps the new account.
    write_packet(&mut wire.client, 0, &change_user_packet("user1", &[], Some(NATIVE)));
    assert_eq!(wire.read(1)[0], 0, "OK");
    write_packet(&mut wire.client, 0, &[0x1f]); // COM_RESET_CONNECTION
    assert_eq!(wire.read(1)[0], 0, "OK");
    let users: Vec<_> =
        factory.contexts.lock().unwrap().iter().map(|context| context.identity.username().to_owned()).collect();
    // Every session, the resets' included, opened through ks_a's factory.
    assert_eq!(users, ["ks_a.low_priv", "ks_a.low_priv", "ks_a.user1", "ks_a.user1"]);
    quit(wire, worker);
}

/// Go `AuthWithoutVerification` matches the account again on a reset: a
/// dropped one gets no new session, and an account the login now matches
/// first is the one the session runs as.
#[test]
fn a_reset_matches_the_account_again() {
    let registry = registry_from_user_rows(vec![account("low_priv", NATIVE, "")]);
    let (mut wire, factory, worker) = serve_low_priv_on(None, registry.clone());
    let reset = |wire: &mut Wire| {
        write_packet(&mut wire.client, 0, &[0x1f]); // COM_RESET_CONNECTION
        wire.read(1)
    };
    let mut local = account("low_priv", NATIVE, "");
    local.host = "127.0.0.1".to_owned();
    registry.replace_from(&registry_from_user_rows(vec![account("low_priv", NATIVE, ""), local]));
    assert_eq!(reset(&mut wire)[0], 0, "OK");
    let hosts: Vec<_> =
        factory.contexts.lock().unwrap().iter().map(|context| context.identity.host().to_owned()).collect();
    assert_eq!(hosts, ["%", "127.0.0.1"]);

    registry.replace_from(&registry_from_user_rows(vec![account("someone_else", NATIVE, "")]));
    let refused = reset(&mut wire);
    assert_eq!(refused[0], 0xff, "the account is gone");
    assert!(String::from_utf8_lossy(&refused).ends_with("Could not reset connection"), "{refused:?}");
    assert_eq!(factory.contexts.lock().unwrap().len(), 2, "no session for a dropped account");
    quit(wire, worker);
}

struct Case {
    name: &'static str,
    plugin: &'static str,
    password: &'static str,
    empty_switch: bool,
    no_switch: bool,
    wrong_password: bool,
    omit_continuation: bool,
}

const fn case(name: &'static str, plugin: &'static str, password: &'static str) -> Case {
    Case { name, plugin, password, empty_switch: false, no_switch: false, wrong_password: false, omit_continuation: false }
}

/// Go `TestChangeUserAuthSwitch`: the change switches to the new account's
/// plugin, runs SHA-2/SM3 full authentication, refuses a wrong or missing
/// answer with the old session kept, and a later change on the negotiated
/// plugin needs no switch.
#[test]
fn test_change_user_auth_switch() {
    let cases = [
        case("native_empty", NATIVE, ""),
        Case { empty_switch: true, ..case("native_empty_response", NATIVE, "password") },
        Case { no_switch: true, ..case("native_no_switch", NATIVE, "password") },
        case("sha2", CACHING_SHA2, "password"),
        case("sha2_empty", CACHING_SHA2, ""),
        Case { wrong_password: true, ..case("sha2_wrong_password", CACHING_SHA2, "password") },
        Case { omit_continuation: true, ..case("sha2_read_error", CACHING_SHA2, "password") },
        case("sm3", TIDB_SM3, "password"),
        case("sm3_empty", TIDB_SM3, ""),
        Case { omit_continuation: true, ..case("sm3_read_error", TIDB_SM3, "password") },
    ];
    for case in &cases {
        for empty_plugin in [false, true] {
            let label = format!("{}/empty_plugin={empty_plugin}", case.name);
            let next_user = format!("{}_next", case.name);
            let (mut wire, factory, worker) = serve_low_priv(vec![
                account("low_priv", NATIVE, ""),
                account(case.name, case.plugin, case.password),
                account(&next_user, case.plugin, case.password),
            ]);
            let need_full_auth = case.plugin != NATIVE && !case.password.is_empty();
            let initial_auth = scramble(NATIVE, "password", &wire.salt);
            let plugin = if case.no_switch {
                Some(NATIVE)
            } else if empty_plugin {
                Some("")
            } else {
                None
            };
            write_packet(&mut wire.client, 0, &change_user_packet(case.name, &initial_auth, plugin));
            let mut sequence = 1;
            if !case.no_switch {
                let switch = AuthSwitchRequest::parse_payload(&wire.read(sequence)).unwrap();
                assert_eq!(switch.client_plugin, case.plugin, "{label}");
                assert_eq!(switch.auth_data, wire.salt, "{label}");
                let response = if case.empty_switch { Vec::new() } else { scramble(case.plugin, case.password, &wire.salt) };
                write_packet(&mut wire.client, sequence + 1, &response);
                sequence += 2;
                if need_full_auth {
                    assert_eq!(wire.read(sequence), vec![1, 4], "{label}: fastAuthFail");
                    if case.omit_continuation {
                        // Go: the read fails with io.EOF and the connection ends.
                        wire.client.shutdown(std::net::Shutdown::Write).unwrap();
                        let _ended = worker.join().unwrap();
                        assert_eq!(factory.contexts.lock().unwrap().len(), 1, "{label}");
                        continue;
                    }
                    let password = if case.wrong_password { "wrong_password" } else { case.password };
                    write_packet(&mut wire.client, sequence + 1, &[password.as_bytes(), &[0]].concat());
                    sequence += 2;
                }
            }
            let answer = wire.read(sequence);
            let denied = case.empty_switch || case.wrong_password;
            if denied {
                assert_eq!(answer[0], 0xff, "{label}");
                assert!(String::from_utf8_lossy(&answer).contains("Access denied"), "{label}: {answer:?}");
                assert_eq!(factory.contexts.lock().unwrap().len(), 1, "{label}: the old session stays");
                quit(wire, worker);
                continue;
            }
            assert_eq!(answer[0], 0, "{label}: OK");
            {
                let contexts = factory.contexts.lock().unwrap();
                assert_eq!(contexts.len(), 2, "{label}");
                assert_eq!(contexts[1].identity.username(), case.name, "{label}");
            }
            if case.plugin == NATIVE {
                quit(wire, worker);
                continue;
            }
            // The next change uses the negotiated plugin and must
            // authenticate without another plugin switch.
            let initial_auth = scramble(case.plugin, case.password, &wire.salt);
            write_packet(&mut wire.client, 0, &change_user_packet(&next_user, &initial_auth, Some(case.plugin)));
            let mut sequence = 1;
            if need_full_auth {
                assert_eq!(wire.read(sequence), vec![1, 4], "{label}: next fastAuthFail");
                write_packet(&mut wire.client, sequence + 1, &[case.password.as_bytes(), &[0]].concat());
                sequence += 2;
            }
            assert_eq!(wire.read(sequence)[0], 0, "{label}: next OK");
            assert_eq!(factory.contexts.lock().unwrap()[2].identity.username(), next_user, "{label}");
            quit(wire, worker);
        }
    }
}

/// Go `handleChangeUser` has no "Unknown auth plugin": a client without
/// ClientPluginAuth names none and changes to a native account.
#[test]
fn a_client_without_plugins_changes_its_user() {
    let accounts = vec![account("low_priv", NATIVE, ""), account("user1", NATIVE, "secret")];
    let (mut wire, factory, worker) = serve_login(None, registry_from_user_rows(accounts), 0, &[]);
    let auth = scramble(NATIVE, "secret", &wire.salt);
    write_packet(&mut wire.client, 0, &change_user_packet("user1", &auth, None));
    let answer = wire.read(1);
    assert_eq!(answer[0], 0, "{}", String::from_utf8_lossy(&answer));
    assert_eq!(factory.contexts.lock().unwrap()[1].identity.username(), "user1");
    let wrong = scramble(NATIVE, "wrong", &wire.salt);
    write_packet(&mut wire.client, 0, &change_user_packet("low_priv", &wrong, None));
    assert!(String::from_utf8_lossy(&wire.read(1)).contains("Access denied"));
    quit(wire, worker);
}

/// Go `handleResetConnection`: the new session has the connection's
/// attributes and `cc.dbname`, which a `USE` statement does not set; it is the
/// connection's session even when that database is gone.
#[test]
fn a_reset_restores_the_connection() {
    // The database, the plugin and one attribute.
    let fields = [b"first\0".as_slice(), NATIVE.as_bytes(), b"\0\x09\x04prog\x03abc"].concat();
    let (mut wire, factory, worker) = serve_login(
        None,
        registry_from_user_rows(vec![account("low_priv", NATIVE, "")]),
        ClientConnectWithDB | ClientPluginAuth | ClientConnectAtts,
        &fields,
    );
    let mut run = |command: &[u8]| {
        write_packet(&mut wire.client, 0, command);
        let answer = wire.read(1);
        String::from_utf8_lossy(&answer).into_owned()
    };
    let ok = |info: &str| format!("\0\x03\x04\x02\0\0\0{info}");
    let log = || std::mem::take(&mut *factory.shared.log.lock().unwrap());
    let attributes = r#"{"prog": "abc"}"#;
    let begun = |id: usize, db: &str| vec![format!("session {id} has {attributes}"), format!("session {id} on {db}")];
    assert_eq!(log(), begun(1, "first"));

    run(b"\x03use second");
    assert_eq!(log(), ["session 1 on second"]);
    assert!(run(b"\x0e").ends_with("second"));
    assert!(run(b"\x1f").ends_with("first"), "a USE statement does not name the database to restore");
    assert_eq!(log(), begun(2, "first"));

    run(b"\x02third"); // COM_INIT_DB
    assert_eq!(log(), ["session 2 on third"]);
    assert!(run(b"\x1f").ends_with("third"));
    assert_eq!(log(), begun(3, "third"));

    factory.shared.dropped.lock().unwrap().push("third".to_owned());
    assert!(run(b"\x1f").ends_with("Unknown database 'third'"));
    assert_eq!(run(b"\x0e"), ok(""), "the new session, on no database");
    quit(wire, worker);
}

/// Go answers a statement packet that is too short with `ErrMalformPacket`.
#[test]
fn a_short_statement_packet_is_malformed() {
    let (mut wire, _factory, worker) = serve_low_priv(vec![account("low_priv", NATIVE, "")]);
    for (command, needed) in [(0x17, 9), (0x18, 6), (0x1a, 4)] {
        for length in 0..=needed {
            write_packet(&mut wire.client, 0, &[&[command][..], &vec![0; length]].concat());
            let answer = String::from_utf8_lossy(&wire.read(1)[9..]).into_owned();
            if length < needed {
                assert_eq!(answer, "malform packet error", "command {command:#x} of {length} bytes");
            } else {
                assert!(answer.starts_with("ERROR 1243 (HY000): Unknown prepared statement handler 0 given to "), "{answer}");
            }
        }
    }
    quit(wire, worker);
}

/// Go `handshake` writes the login's OK by hand: the constant status, whatever
/// the session's own is by then.
#[test]
fn the_logins_ok_is_constant() {
    let plugin = [NATIVE.as_bytes(), &[0]].concat();
    let registry = registry_from_user_rows(vec![account("low_priv", NATIVE, "")]);
    let (mut wire, _factory, worker) = start_login(None, registry, ClientPluginAuth, &plugin);
    assert_eq!(wire.read(2), [0, 0, 0, 2, 0, 0, 0]);
    quit(wire, worker);
}

/// Go `ReadCommand`'s `ErrMalformPacket`: a packet without a command closes the
/// connection, and the client is not told why.
#[test]
fn an_empty_command_closes_the_connection() {
    let (mut wire, _factory, worker) = serve_low_priv(vec![account("low_priv", NATIVE, "")]);
    write_packet(&mut wire.client, 0, &[]);
    wire.reader.set_sequence(1);
    assert!(matches!(wire.reader.read_packet(), Err(tidb_protocol::PacketError::EndOfStream)));
    assert!(worker.join().unwrap().is_err());
}

/// Go `handleDispatchError` answers whatever `handleChangeUser` returns, a
/// packet that broke its exchange too, and the old session goes on.
#[test]
fn a_broken_change_of_user_keeps_the_connection() {
    let (mut wire, factory, worker) =
        serve_low_priv(vec![account("low_priv", NATIVE, ""), account("sha2", "caching_sha2_password", "p")]);
    write_packet(&mut wire.client, 0, &change_user_packet("sha2", b"x", Some("caching_sha2_password")));
    assert_eq!(wire.read(1)[0], 0xfe, "the switch to the account's plugin");
    // Go reads no further than the header of a packet out of order, so one
    // without a body leaves both sides in step.
    write_packet(&mut wire.client, 0, &[]);
    let answer = b"\xff\x74\x1f#HY000invalid sequence, received 0 while expecting 2";
    assert_eq!(wire.read(2), answer);
    write_packet(&mut wire.client, 0, &[0x0e]); // COM_PING
    assert_eq!(wire.read(1)[0], 0);
    assert_eq!(factory.contexts.lock().unwrap().len(), 1, "the old session stays");
    quit(wire, worker);
}

/// Go answers a client that ends its side during the authentication switch.
#[test]
fn a_login_cut_short_is_answered() {
    let plugin = [NATIVE.as_bytes(), &[0]].concat();
    let registry = registry_from_user_rows(vec![account("low_priv", "caching_sha2_password", "p")]);
    let (mut wire, _factory, worker) = start_login(None, registry, ClientPluginAuth, &plugin);
    assert_eq!(wire.read(2)[0], 0xfe, "the switch to the account's plugin");
    wire.client.shutdown(std::net::Shutdown::Write).unwrap();
    assert_eq!(wire.read(3), b"\xff\x51\x04#HY000EOF");
    assert!(worker.join().unwrap().is_err());
}

/// Go `handleDispatchError`: a commit whose outcome is unknown closes the
/// connection without a word to the client.
#[test]
fn an_undetermined_result_closes_the_connection() {
    let (mut wire, _factory, worker) = serve_low_priv(vec![account("low_priv", NATIVE, "")]);
    write_packet(&mut wire.client, 0, b"\x03undetermined");
    wire.reader.set_sequence(1);
    assert!(matches!(wire.reader.read_packet(), Err(tidb_protocol::PacketError::EndOfStream)));
    let error = worker.join().unwrap().unwrap_err();
    assert!(error.contains("ResultUndetermined"), "{error}");
}

/// Go `handleDispatchError` warns `command dispatched failed` with
/// `errStrForLog(err)`, the error's class included, and the statement that
/// `getLastStmtInConn` renders; NOWAIT's expected refusal is a debug line.
#[test]
fn a_dispatch_failure_logs_the_error_text_go_prints() {
    let sink = Arc::new(tidb_log::MemorySink::default());
    let config = tidb_log::Config { level: "info".into(), disable_timestamp: true, ..tidb_log::Config::default() };
    let (logger, _) = tidb_log::init_test_logger(sink.clone(), &config).unwrap();
    let restore = tidb_log::replace_globals(logger);
    let (mut wire, _factory, worker) = serve_low_priv(vec![account("low_priv", NATIVE, "")]);
    for sql in ["nowait", "duplicate"] {
        write_packet(&mut wire.client, 0, format!("\x03{sql}").as_bytes());
        assert_eq!(wire.read(1)[0], 0xff);
    }
    quit(wire, worker);
    let log = sink.string();
    let lines: Vec<&str> = log.lines().filter(|line| line.contains("command dispatched failed")).collect();
    let [line] = lines[..] else { panic!("{log}") };
    for part in [
        "[kv:1062]Duplicate entry '1' for key 't.PRIMARY'",
        "[sql=duplicate]",
        "addr:127.0.0.1:",
        "user:low_priv",
        "[command=Query]",
        "[txn_mode=OPTIMISTIC]",
    ] {
        assert!(line.contains(part), "{part}: {line}");
    }
    restore.restore();
}
