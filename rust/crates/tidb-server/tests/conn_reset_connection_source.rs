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

//! Go `pkg/server/conn_test.go`'s `COM_RESET_CONNECTION` tests, over a real
//! socket to a node on a mock store: Go `handleResetConnection` keeps the
//! account authenticated at login, and the old session when the account or the
//! database cannot be restored.

#![allow(missing_docs)]

use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::support::{run_query, run_write, write_packet};
use tidb_mysql::consts::{ComInitDB, ComResetConnection};
use tidb_protocol::{DEFAULT_MAX_ALLOWED_PACKET, PacketReader};
use tidb_server::{ConnectionCancellation, ConnectionTracker, serve_mysql_connection};
use tidb_session::domain::mock_store::MockStoreDomain;

use crate::grants_wire_protocol_source::{
    run_query_expect_error, try_authenticate, users,
};

const TABLE_ACCESS_DENIED: u16 = 1142;
const DB_ACCESS_DENIED: u16 = 1044;
const MUST_CHANGE_PASSWORD: u16 = 1820;

/// A node that serves every connection to its address.
struct Server {
    _node: Arc<MockStoreDomain>,
    address: SocketAddr,
}

impl Server {
    fn start() -> Self {
        let users = Arc::new(users());
        let node = MockStoreDomain::create_with_users(Arc::clone(&users)).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let factory = Arc::clone(node.factory());
        std::thread::spawn(move || {
            let tracker = Arc::new(ConnectionTracker::default());
            for stream in listener.incoming().flatten() {
                let (factory, users, tracker) = (Arc::clone(&factory), Arc::clone(&users), Arc::clone(&tracker));
                std::thread::spawn(move || {
                    let peer = stream.peer_addr().unwrap();
                    let _ = serve_mysql_connection(
                        stream,
                        peer,
                        ConnectionCancellation::default(),
                        factory.as_ref(),
                        users.as_ref(),
                        &tracker,
                        DEFAULT_MAX_ALLOWED_PACKET,
                    );
                });
            }
        });
        Self { _node: node, address }
    }

    fn login(&self, user: &str, password: &str) -> Conn {
        let mut client = TcpStream::connect(self.address).unwrap();
        let mut reader = PacketReader::new(client.try_clone().unwrap());
        let mut answer = try_authenticate(&mut client, &mut reader, user, password.as_bytes());
        if answer[0] == 0xfe {
            // AuthSwitchRequest: the account's own plugin asks for nothing.
            write_packet(&mut client, 3, b"");
            reader.set_sequence(4);
            answer = reader.read_packet().unwrap();
        }
        assert_eq!(answer[0], 0, "{user} logs in: {}", String::from_utf8_lossy(&answer));
        Conn { client, reader }
    }

    /// Go `testkit.NewTestKit`.
    fn root(&self) -> Conn {
        self.login("root", "rootpw")
    }

    /// Go `newResetTestConn`: a session marked by a user variable, which
    /// tells it from another.
    fn new_reset_test_conn(&self, user: &str) -> Conn {
        let mut conn = self.login(user, "");
        conn.mark();
        conn
    }
}

struct Conn {
    client: TcpStream,
    reader: PacketReader<TcpStream>,
}

impl Conn {
    fn must_exec(&mut self, sql: &str) {
        run_write(&mut self.client, &mut self.reader, sql);
    }

    fn must_query(&mut self, sql: &str) -> Vec<Vec<String>> {
        run_query(&mut self.client, &mut self.reader, sql)
    }

    fn must_get_err_code(&mut self, sql: &str, code: u16) {
        let error = run_query_expect_error(&mut self.client, &mut self.reader, sql);
        assert_eq!(error.0, code, "{sql}: {error:?}");
    }

    /// Go `MockConn.Dispatch`: the text of the server's error.
    fn dispatch(&mut self, command: u8, data: &str) -> Result<(), String> {
        write_packet(&mut self.client, 0, &[&[command], data.as_bytes()].concat());
        self.reader.set_sequence(1);
        let answer = self.reader.read_packet().unwrap();
        match answer[0] {
            0 => Ok(()),
            _ => Err(String::from_utf8_lossy(&answer[9..]).into_owned()),
        }
    }

    fn reset(&mut self) -> Result<(), String> {
        self.dispatch(ComResetConnection, "")
    }

    fn mark(&mut self) {
        self.must_exec("SET @old_session = 1");
    }

    /// Whether the connection still has the session that [`Self::mark`] was
    /// called on.
    fn has_old_session(&mut self) -> bool {
        self.must_query("SELECT @old_session IS NOT NULL") == [["1"]]
    }

    fn value(&mut self, sql: &str) -> String {
        self.must_query(sql)[0][0].clone()
    }
}

/// Go `TestFailedResetConnectionDoesNotBypassPrivilege`.
#[test]
fn test_failed_reset_connection_does_not_bypass_privilege() {
    let server = Server::start();
    let mut tk = server.root();
    tk.must_exec("CREATE TABLE test.reset_priv(id INT)");
    tk.must_exec("CREATE USER 'reset_priv'@'localhost'");
    let mut conn = server.new_reset_test_conn("reset_priv");
    conn.must_get_err_code("SELECT * FROM test.reset_priv", TABLE_ACCESS_DENIED);
    tk.must_exec("DROP USER 'reset_priv'@'localhost'");
    assert_eq!(conn.reset().unwrap_err(), "Could not reset connection");
    assert!(conn.has_old_session());
    conn.must_get_err_code("SELECT * FROM test.reset_priv", TABLE_ACCESS_DENIED);
}

/// Go `TestResetConnectionKeepsAuthenticatedAccount`.
#[test]
fn test_reset_connection_keeps_authenticated_account() {
    let server = Server::start();
    let mut tk = server.root();
    tk.must_exec("CREATE USER 'reset_host'@'%'");
    let mut conn = server.new_reset_test_conn("reset_host");
    tk.must_exec("CREATE USER 'reset_host'@'localhost'");
    conn.reset().unwrap();
    assert!(!conn.has_old_session());
    assert_eq!(conn.value("SELECT CURRENT_USER()"), "reset_host@%");

    tk.must_exec("DROP USER 'reset_host'@'%'");
    conn.reset().unwrap_err();
}

/// Go `TestResetConnectionKeepsAuthPluginPrivileges`.
#[test]
fn test_reset_connection_keeps_auth_plugin_privileges() {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            tidb_extension::reset();
            tidb_sem::disable();
        }
    }
    let _reset = Reset;
    tidb_extension::reset();
    let plugin = tidb_extension::AuthPlugin {
        name: "reset_plugin".into(),
        authenticate_user: Some(Arc::new(|_| Ok(()))),
        generate_auth_string: Some(Arc::new(|_| (String::new(), true))),
        validate_auth_string: Some(Arc::new(|_| true)),
        verify_privilege: Some(Arc::new(|request| request.static_priv != tidb_mysql::SelectPriv)),
        verify_dynamic_privilege: Some(Arc::new(|request| request.dynamic_priv != "RESTRICTED_TABLES_ADMIN")),
        ..Default::default()
    };
    tidb_extension::register("reset", vec![tidb_extension::with_custom_auth_plugins(vec![plugin])]).unwrap();
    tidb_extension::setup().unwrap();
    let server = Server::start();
    let mut tk = server.root();
    tk.must_exec("CREATE TABLE test.reset_plugin (id INT)");
    tk.must_exec("CREATE USER 'reset_plugin'@'localhost' IDENTIFIED WITH 'reset_plugin'");
    tk.must_exec("GRANT SELECT, RESTRICTED_TABLES_ADMIN ON *.* TO 'reset_plugin'@'localhost'");
    let mut conn = server.new_reset_test_conn("reset_plugin");
    conn.dispatch(ComInitDB, "metrics_schema").unwrap();
    // Changing the login plugin only affects future logins.
    tk.must_exec("ALTER USER 'reset_plugin'@'localhost' IDENTIFIED WITH 'mysql_native_password'");

    // Under SEM, restoring metrics_schema must consult the plugin's dynamic
    // privilege check.
    tidb_sem::enable();
    let error = conn.reset().unwrap_err();
    assert_eq!(error, "Access denied for user 'reset_plugin'@'localhost' to database 'metrics_schema'");
    assert!(conn.has_old_session());

    conn.dispatch(ComInitDB, "test").unwrap();
    conn.reset().unwrap();
    assert!(!conn.has_old_session());
    conn.must_get_err_code("SELECT * FROM reset_plugin", TABLE_ACCESS_DENIED);
    conn.must_get_err_code("USE metrics_schema", DB_ACCESS_DENIED);
}

/// Go `TestResetConnectionRejectsLockedAccount`.
#[test]
fn test_reset_connection_rejects_locked_account() {
    let server = Server::start();
    let mut tk = server.root();
    tk.must_exec("CREATE USER 'reset_lock'@'localhost'");
    let mut conn = server.new_reset_test_conn("reset_lock");
    tk.must_exec("ALTER USER 'reset_lock'@'localhost' ACCOUNT LOCK");
    conn.reset().unwrap_err();
    assert!(conn.has_old_session());
}

/// Go `TestResetConnectionChecksAutoLock`.
#[test]
fn test_reset_connection_checks_auto_lock() {
    let server = Server::start();
    let mut tk = server.root();
    tk.must_exec("CREATE USER 'reset_auto'@'%' FAILED_LOGIN_ATTEMPTS 3 PASSWORD_LOCK_TIME UNBOUNDED");
    // Re-matching the authenticated host '%' as a client address would select
    // '_'.
    tk.must_exec("CREATE USER 'reset_auto'@'_'");
    let (logger, logs) = tidb_logutil::observer::new(tidb_log::Level::Warn);
    let globals = tidb_log::replace_globals(logger);
    let mut conn = server.new_reset_test_conn("reset_auto");

    // Update storage without refreshing the privilege cache to simulate a
    // delayed notification.
    let set = |field: &str, value: &str| {
        format!(
            "UPDATE mysql.user SET user_attributes = JSON_SET(user_attributes, '$.Password_locking.{field}', {value}) \
             WHERE user = 'reset_auto' AND host = '%'"
        )
    };
    tk.must_exec(&set("failed_login_count", "1"));
    conn.reset().unwrap();
    assert!(!conn.has_old_session());
    conn.mark();
    let count = "SELECT user_attributes->>'$.Password_locking.failed_login_count' FROM mysql.user \
                 WHERE user = 'reset_auto' AND host = '%'";
    assert_eq!(tk.value(count), "1");
    tk.must_exec(&set("auto_account_locked", "'Y'"));
    let message = "account verification failed during connection reset";
    let mut check_reset_failure = |failures: usize, cause: &str| {
        assert_eq!(conn.reset().unwrap_err(), "Could not reset connection");
        assert!(conn.has_old_session());
        let entries = logs.filter_message(message);
        assert_eq!(entries.len(), failures);
        let fields = entries[failures - 1].context_map();
        assert_eq!((fields["user"].as_str(), fields["host"].as_str()), ("reset_auto", "%"));
        assert!(fields["error"].contains(cause), "{fields:?}");
        assert!(!format!("{:?}", logs.all()).contains("secret-lock-value"));
    };
    check_reset_failure(1, "Account is blocked");

    // A timestamp parse error includes the raw value from mysql.user.
    tk.must_exec(&set("auto_locked_last_changed", "'secret-lock-value'"));
    check_reset_failure(2, "invalid password lock timestamp");
    globals.restore();
}

/// Go `TestResetConnectionWithLockedUserRow`.
#[test]
fn test_reset_connection_with_locked_user_row() {
    let server = Server::start();
    let mut tk = server.root();
    tk.must_exec("SET GLOBAL innodb_lock_wait_timeout = 1");
    tk.must_exec("CREATE USER 'reset_txn'@'localhost' FAILED_LOGIN_ATTEMPTS 3 PASSWORD_LOCK_TIME 1");
    tk.must_exec("GRANT SELECT, UPDATE ON mysql.user TO 'reset_txn'@'localhost'");
    let mut conn = server.new_reset_test_conn("reset_txn");
    conn.must_exec("BEGIN PESSIMISTIC");
    let lock = "SELECT user FROM mysql.user WHERE user = 'reset_txn' AND host = 'localhost' FOR UPDATE";
    assert_eq!(conn.value(lock), "reset_txn");

    conn.reset().unwrap();
    assert!(!conn.has_old_session());
    assert_eq!(conn.value("SELECT @@tidb_current_ts"), "0", "not in a transaction");
    // A new login needs the row lock that the old transaction held.
    server.new_reset_test_conn("reset_txn");
}

/// Go `TestResetConnectionRestoresPasswordSandbox`.
#[test]
fn test_reset_connection_restores_password_sandbox() {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            tidb_vardef::IS_SAND_BOX_MODE_ENABLED.store(self.0, Ordering::SeqCst);
        }
    }
    let server = Server::start();
    let mut tk = server.root();
    tk.must_exec("CREATE USER 'reset_pwd'@'localhost'");
    tk.must_exec("GRANT SELECT ON test.* TO 'reset_pwd'@'localhost'");
    let _restore = Restore(tidb_vardef::IS_SAND_BOX_MODE_ENABLED.swap(true, Ordering::SeqCst));

    let mut conn = server.new_reset_test_conn("reset_pwd");
    conn.dispatch(ComInitDB, "test").unwrap();
    tk.must_exec("ALTER USER 'reset_pwd'@'localhost' PASSWORD EXPIRE");
    conn.reset().unwrap();
    conn.must_get_err_code("SELECT 1", MUST_CHANGE_PASSWORD);
    conn.must_get_err_code("USE test", MUST_CHANGE_PASSWORD);
    conn.must_exec("SET PASSWORD = ''");
    assert_eq!(conn.value("SELECT DATABASE()"), "test");
    assert!(!conn.has_old_session());
}

/// Go `TestResetConnectionRestoreDBFailure`.
#[test]
fn test_reset_connection_restore_db_failure() {
    let server = Server::start();
    let mut tk = server.root();
    tk.must_exec("CREATE USER 'reset_db'@'localhost'");
    tk.must_exec("GRANT SELECT ON test.* TO 'reset_db'@'localhost'");
    let mut conn = server.new_reset_test_conn("reset_db");
    conn.dispatch(ComInitDB, "test").unwrap();
    tk.must_exec("REVOKE SELECT ON test.* FROM 'reset_db'@'localhost'");
    let error = conn.reset().unwrap_err();
    assert_eq!(error, "Access denied for user 'reset_db'@'localhost' to database 'test'");
    assert!(conn.has_old_session());
}

/// Go `TestChangeUserAndResetSessionResourceGroupCounter`, its resets of a
/// user that is bound to a resource group.
#[test]
fn test_reset_connection_restores_resource_group() {
    let server = Server::start();
    let mut tk = server.root();
    tk.must_exec("CREATE RESOURCE GROUP rg_test RU_PER_SEC = 1000");
    tk.must_exec("CREATE USER u_rg RESOURCE GROUP rg_test");
    tk.must_exec("GRANT SELECT ON test.* TO u_rg");
    let mut conn = server.new_reset_test_conn("u_rg");
    conn.dispatch(ComInitDB, "test").unwrap();
    let group = "SELECT CURRENT_RESOURCE_GROUP()";
    for _ in 0..2 {
        conn.reset().unwrap();
        assert_eq!(conn.value(group), "rg_test");
    }

    // Restore the database while the privilege cache still references a
    // dropped group.
    tk.must_exec(
        "UPDATE mysql.user SET user_attributes = JSON_REMOVE(user_attributes, '$.resource_group') WHERE user = 'u_rg'",
    );
    tk.must_exec("DROP RESOURCE GROUP rg_test");
    conn.reset().unwrap();
    assert_eq!(conn.value(group), "default");
    assert_eq!(conn.value("SELECT DATABASE()"), "test");
}
