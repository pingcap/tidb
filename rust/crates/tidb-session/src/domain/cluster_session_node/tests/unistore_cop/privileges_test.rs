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

//! Go `pkg/privilege/privileges/privileges_test.go` and `cache_test.go`: an
//! authenticated account is checked with its own rows only, never with those
//! of another account whose host pattern also matches the client.

use super::super::node_fixture::{SALT, session_context_with_identity_from};
use super::sql_kit::{error, exec_all, exec_to_err, q};
use super::*;
use tidb_executor::sessionctx::PrivilegeManager;
use tidb_mysql::privilege::PrivilegeType;
use tidb_parser::auth::UserIdentity;

/// Go `Session().Auth(&auth.UserIdentity{Username, Hostname}, nil, nil, nil)`.
fn auth(
    stack: &UnistoreClusterStack,
    users: &ConfiguredUserStore,
    user: &str,
    host: &str,
    connection_id: u64,
) -> Session {
    let identity =
        users.authenticate_native(user, host, &SALT, &[]).unwrap_or_else(|_| panic!("{user}@{host} logs in"));
    // The privileges see the account's host, not the peer's address.
    stack.factory.open_session(session_context_with_identity_from(connection_id, identity, "127.0.0.1")).unwrap()
}

fn user_identity(username: &str, hostname: &str) -> UserIdentity {
    UserIdentity { username: username.to_owned(), hostname: hostname.to_owned(), ..Default::default() }
}

fn denied(session: &Session, privilege: PrivilegeType, database: &str, table: &str) {
    assert!(!session.request_verification(database, table, privilege), "{privilege:?} on {database}.{table}");
}

/// Go `TestCheckPrivilegeWithRoles`, "role account lookup".
#[test]
fn test_check_privilege_with_roles_role_account_lookup() {
    let (stack, users) = cop_backed_stack();
    let mut root = stack.factory.open_session(session_context(2189)).unwrap();
    exec_all(
        &mut root,
        &[
            "CREATE DATABASE IF NOT EXISTS test",
            "CREATE ROLE 'r_acct'@'%'",
            "GRANT SELECT ON test.* TO 'r_acct'@'%'",
            "CREATE USER 'role_acct'@'%', 'role_acct'@'127.0.0.1'",
            "GRANT ROLE_ADMIN, BACKUP_ADMIN ON *.* TO 'role_acct'@'%'",
            "GRANT 'r_acct'@'%' TO 'role_acct'@'%'",
            "SET DEFAULT ROLE 'r_acct'@'%' TO 'role_acct'@'%'",
        ],
    );
    let registry = users.accounts();
    let explicit = |user: &str, host: &str, name: &str| {
        registry.has_explicitly_granted_dynamic_privilege_with_roles(user, host, &[], name, false)
    };
    let with_user =
        |name: &str, user: &UserIdentity| registry.request_dynamic_verification_with_user(name, false, user);
    let grants = "SELECT GRANTEE, PRIVILEGE_TYPE FROM INFORMATION_SCHEMA.USER_PRIVILEGES \
                  ORDER BY GRANTEE, PRIVILEGE_TYPE";

    let mut exact = auth(&stack, &users, "role_acct", "127.0.0.1", 2190);
    assert_eq!(q(&mut exact, "SELECT CURRENT_ROLE()"), [["NONE"]]);
    assert!(registry.get_default_roles(&("role_acct".into(), "127.0.0.1".into())).is_empty());
    for name in ["ROLE_ADMIN", "BACKUP_ADMIN"] {
        assert!(!explicit("role_acct", "127.0.0.1", name), "{name}");
        assert!(!exact.request_dynamic_verification(name, false), "{name}");
    }
    error(&mut exact, "GRANT 'r_acct'@'%' TO 'role_acct'@'127.0.0.1'");
    assert_eq!(q(&mut exact, grants), [["'role_acct'@'127.0.0.1'", "USAGE"]]);
    assert!(!with_user("ROLE_ADMIN", &user_identity("role_acct", "127.0.0.1")));
    assert!(with_user("ROLE_ADMIN", &user_identity("role_acct", "%")));
    assert!(with_user("ROLE_ADMIN", &user_identity("role_acct", "10.0.0.1")));

    let mut wild = auth(&stack, &users, "role_acct", "10.0.0.1", 2191);
    assert_eq!(q(&mut wild, "SELECT CURRENT_ROLE()"), [["`r_acct`@`%`"]]);
    for name in ["ROLE_ADMIN", "BACKUP_ADMIN"] {
        assert!(explicit("role_acct", "%", name), "{name}");
        assert!(wild.request_dynamic_verification(name, false), "{name}");
    }
    assert_eq!(
        q(&mut wild, grants),
        [
            ["'role_acct'@'%'", "BACKUP_ADMIN"],
            ["'role_acct'@'%'", "ROLE_ADMIN"],
            ["'role_acct'@'%'", "USAGE"],
        ]
    );

    exec_all(&mut root, &["GRANT BACKUP_ADMIN ON *.* TO 'role_acct'@'127.0.0.1'"]);
    assert!(exact.request_dynamic_verification("BACKUP_ADMIN", false));
    assert!(!exact.request_dynamic_verification("ROLE_ADMIN", false));

    exec_all(
        &mut root,
        &[
            "CREATE USER 'role_case'@'example.com', 'role_case'@'%'",
            "GRANT ROLE_ADMIN ON *.* TO 'role_case'@'%'",
            "INSERT INTO mysql.global_grants (USER, HOST, PRIV, WITH_GRANT_OPTION) \
             VALUES ('role_case', 'Example.COM', 'BACKUP_ADMIN', 'N')",
            "FLUSH PRIVILEGES",
        ],
    );
    assert!(explicit("role_case", "example.com", "BACKUP_ADMIN"));
    assert!(!explicit("role_case", "example.com", "ROLE_ADMIN"));
    assert!(with_user("BACKUP_ADMIN", &user_identity("role_case", "EXAMPLE.COM")));
    assert!(!with_user("ROLE_ADMIN", &user_identity("role_case", "EXAMPLE.COM")));

    exec_all(
        &mut root,
        &[
            "CREATE USER 'role_unicode'@'localhost', 'role_unicode'@'localho\u{17f}t'",
            "GRANT BACKUP_ADMIN ON *.* TO 'role_unicode'@'localho\u{17f}t'",
        ],
    );
    assert!(!explicit("role_unicode", "localhost", "BACKUP_ADMIN"));
    assert!(!with_user("BACKUP_ADMIN", &user_identity("role_unicode", "localhost")));
    assert!(with_user("BACKUP_ADMIN", &user_identity("role_unicode", "localho\u{17f}t")));

    exec_all(
        &mut root,
        &[
            "CREATE DATABASE role_view_db",
            "CREATE TABLE role_view_db.t (a INT)",
            "INSERT INTO role_view_db.t VALUES (1)",
            "CREATE ROLE 'r_view'@'%'",
            "GRANT SELECT ON role_view_db.t TO 'r_view'@'%'",
            "CREATE USER 'role_view'@'%', 'role_view'@'127.0.0.1', 'role_invoker'@'%'",
            "GRANT 'r_view'@'%' TO 'role_view'@'%'",
            "SET DEFAULT ROLE 'r_view'@'%' TO 'role_view'@'%'",
            "GRANT CREATE VIEW ON role_view_db.* TO 'role_view'@'%', 'role_view'@'127.0.0.1'",
            "GRANT SELECT ON role_view_db.t TO 'role_view'@'127.0.0.1'",
            "GRANT SELECT ON role_view_db.* TO 'role_invoker'@'%'",
        ],
    );
    let mut view_wild = auth(&stack, &users, "role_view", "10.0.0.2", 2192);
    exec_all(&mut view_wild, &["CREATE VIEW role_view_db.v_wild AS SELECT a FROM role_view_db.t"]);
    let mut view_exact = auth(&stack, &users, "role_view", "127.0.0.1", 2193);
    exec_all(&mut view_exact, &["CREATE VIEW role_view_db.v_exact AS SELECT a FROM role_view_db.t"]);
    exec_all(&mut root, &["REVOKE SELECT ON role_view_db.t FROM 'role_view'@'127.0.0.1'"]);
    let mut invoker = auth(&stack, &users, "role_invoker", "127.0.0.1", 2194);
    assert_eq!(q(&mut invoker, "SELECT a FROM role_view_db.v_wild"), [["1"]]);
    error(&mut invoker, "SELECT a FROM role_view_db.v_exact");

    exec_all(
        &mut root,
        &[
            "CREATE USER 'role_empty'@'', 'role_empty'@'10.0.%'",
            "GRANT ROLE_ADMIN ON *.* TO 'role_empty'@'10.0.%'",
        ],
    );
    assert!(!with_user("ROLE_ADMIN", &UserIdentity::authenticated("role_empty", "10.0.1.2", "role_empty", "")));

    exec_all(
        &mut root,
        &[
            "CREATE ROLE 'r_drop'@'%'",
            "CREATE USER 'role_drop'@'%', 'role_drop'@'127.0.0.1'",
            "GRANT SUPER, SELECT ON *.* TO 'role_drop'@'%'",
            "GRANT 'r_drop'@'%' TO 'role_drop'@'%'",
        ],
    );
    let mut dropped = auth(&stack, &users, "role_drop", "127.0.0.1", 2195);
    exec_all(&mut root, &["DROP USER 'role_drop'@'127.0.0.1'"]);
    exec_all(
        &mut root,
        &[
            "CREATE ROLE 'r_pat'@'%'",
            "CREATE USER 'role_pat'@'10.0._', 'role_pat'@'10.0.%'",
            "GRANT SUPER, SELECT ON *.* TO 'role_pat'@'10.0._'",
            "GRANT 'r_pat'@'%' TO 'role_pat'@'10.0._'",
        ],
    );
    let mut pattern = auth(&stack, &users, "role_pat", "10.0.123", 2196);
    for (session, role) in [(&mut dropped, "r_drop"), (&mut pattern, "r_pat")] {
        denied(session, tidb_mysql::SuperPriv, "", "");
        denied(session, tidb_mysql::SelectPriv, "role_view_db", "t");
        assert!(!session.request_dynamic_verification("ROLE_ADMIN", false));
        assert!(!session.db_is_visible("role_view_db"));
        error(session, &format!("SET ROLE '{role}'@'%'"));
    }
}

/// Go `TestFindAllUserEffectiveRoles`, "account host match".
#[test]
fn test_find_all_user_effective_roles_account_host_match() {
    let (stack, users) = cop_backed_stack();
    let mut tk = stack.factory.open_session(session_context(2197)).unwrap();
    let registry = users.accounts();
    let explicit = |user: &str, host: &str, name: &str| {
        registry.has_explicitly_granted_dynamic_privilege_with_roles(user, host, &[], name, false)
    };
    exec_all(
        &mut tk,
        &["CREATE USER 'u_host'@'%', 'u_host'@'127.0.0.1'", "GRANT BACKUP_ADMIN ON *.* TO 'u_host'@'%'"],
    );
    assert!(!explicit("u_host", "127.0.0.1", "BACKUP_ADMIN"));
    assert!(explicit("u_host", "%", "BACKUP_ADMIN"));
    exec_all(&mut tk, &["DROP USER 'u_host'@'127.0.0.1'"]);
    assert!(!explicit("u_host", "127.0.0.1", "BACKUP_ADMIN"));

    exec_all(
        &mut tk,
        &[
            "CREATE USER 'u_fold'@'localhost', 'u_fold'@'localho\u{17f}t'",
            "GRANT ROLE_ADMIN ON *.* TO 'u_fold'@'localhost'",
            "GRANT BACKUP_ADMIN ON *.* TO 'u_fold'@'localho\u{17f}t'",
        ],
    );
    assert!(!explicit("u_fold", "localhost", "BACKUP_ADMIN"));
    assert!(explicit("u_fold", "LOCALHOST", "ROLE_ADMIN"));
    assert!(explicit("u_fold", "localho\u{17f}t", "BACKUP_ADMIN"));
    assert!(!explicit("u_fold", "localho\u{17f}t", "ROLE_ADMIN"));
}

/// Go `TestInfoSchemaUserAttributes`, the rows an account sees of itself.
#[test]
fn test_info_schema_user_attributes_of_the_account_itself() {
    let (stack, users) = cop_backed_stack();
    let mut root = stack.factory.open_session(session_context(2198)).unwrap();
    exec_all(
        &mut root,
        &[
            r#"CREATE USER 'ua_acct'@'%' ATTRIBUTE '{"k":"wild"}'"#,
            r#"CREATE USER 'ua_acct'@'127.0.0.1' ATTRIBUTE '{"k":"exact"}'"#,
        ],
    );
    for (host, account, connection_id) in [("127.0.0.1", "127.0.0.1", 2199), ("10.0.0.1", "%", 2200)] {
        let mut tk = auth(&stack, &users, "ua_acct", host, connection_id);
        assert_eq!(
            q(&mut tk, "SELECT user, host FROM information_schema.user_attributes ORDER BY user, host"),
            [["ua_acct", account]]
        );
    }
}

/// Go `TestValidateSetVar`, "instance scope privileges": the write of an
/// instance variable that a plain `SET` makes needs the privilege of
/// `SET INSTANCE`.
#[test]
fn test_validate_set_var_instance_scope_privileges() {
    let (stack, users) = cop_backed_stack();
    let mut admin = stack.factory.open_session(session_context(2201)).unwrap();
    exec_all(&mut admin, &["CREATE USER 'set_var'@'127.0.0.1'"]);
    let mut user = auth(&stack, &users, "set_var", "127.0.0.1", 2202);
    let assignment = "SET tidb_general_log = 0";
    for sql in [assignment, "SET SESSION tidb_general_log = 0", "SET INSTANCE tidb_general_log = 0"] {
        let error = error(&mut user, sql);
        assert_eq!(error.code, 1227, "{sql}");
        assert_eq!(
            error.message,
            "Access denied; you need (at least one of) the SUPER or SYSTEM_VARIABLES_ADMIN privilege(s) for this operation"
        );
    }
    exec_all(&mut admin, &["GRANT SYSTEM_VARIABLES_ADMIN ON *.* TO 'set_var'@'127.0.0.1'"]);
    assert!(exec_to_err(&mut user, assignment).is_none());
}
