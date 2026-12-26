//! The `mysql.user` row itself: `CREATE`/`ALTER`/`RENAME`/`DROP USER`, the
//! stored `authentication_string` per plugin, account locking, and
//! `SHOW CREATE USER`.

use crate::tests_support::*;
use crate::*;

/// CAPTURED: `CREATE USER ... IDENTIFIED BY` stores Go
/// `auth.EncodePassword`'s `*<40 UPPERCASE HEX>` double-SHA-1 in
/// `mysql.user.authentication_string`; a passwordless account stores the
/// EMPTY string, not a hash of the empty string. `ALTER USER ...
/// IDENTIFIED BY` and `SET PASSWORD FOR` both rewrite the same column to
/// the identical value.
#[test]
fn account_authentication_strings_follow_go_encode_password() {
    assert_eq!(
        tidb_privilege::encode_password("bobpw"),
        "*6793F32F5FAF66A40EFA6B5E9887765E983829BC"
    );
    assert_eq!(tidb_privilege::encode_password(""), "");

    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut session = Session::on_accounts(&registry);
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "127.0.0.1", "root", "%"));

    session
        .run("CREATE USER 'bob'@'%' IDENTIFIED BY 'bobpw'")
        .unwrap();
    assert_eq!(
        registry.auth_string("bob", "%").as_deref(),
        Some("*6793F32F5FAF66A40EFA6B5E9887765E983829BC")
    );
    session.run("CREATE USER 'nopw'@'%'").unwrap();
    assert_eq!(registry.auth_string("nopw", "%").as_deref(), Some(""));

    session
        .run("ALTER USER 'bob'@'%' IDENTIFIED BY 'bobpw2'")
        .unwrap();
    assert_eq!(
        registry.auth_string("bob", "%").as_deref(),
        Some("*35141DF602B302AB26CD0E9930DDBAF0E5865904")
    );
    session
        .run("SET PASSWORD FOR 'bob'@'%' = 'bobpw3'")
        .unwrap();
    assert_eq!(
        registry.auth_string("bob", "%").as_deref(),
        Some("*DBED499ADC8B1C308546E054BE45BEA463AC68B9")
    );

    // Captured error wording: ALTER USER quotes the account like CREATE
    // USER and is silenced by IF EXISTS; SET PASSWORD reports 1133
    // instead of reusing ErrCannotUser.
    crate::tests_support::assert_err(
        session.run("ALTER USER 'nosuch'@'%' IDENTIFIED BY 'p'"),
        1396,
        "Operation ALTER USER failed for 'nosuch'@'%'",
    );
    session
        .run("ALTER USER IF EXISTS 'nosuch'@'%' IDENTIFIED BY 'p'")
        .unwrap();
    crate::tests_support::assert_err(
        session.run("SET PASSWORD FOR 'nosuch'@'%' = 'p'"),
        1133,
        "Can't find any matching row in the user table",
    );
}

/// CAPTURED: `CREATE USER ... IDENTIFIED WITH <plugin> [BY '<password>' |
/// AS '<hash>']`. An accepted plugin creates a real, gantable account
/// regardless of whether this tier can verify a login against it; an
/// unrecognized name is Go's `ErrPluginIsNotLoaded` (1524), and a
/// malformed `AS` hash is Go's `ErrPasswordFormat` (1827).
#[test]
fn create_user_identified_with_stores_the_plugin_and_validates_credentials() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut session = Session::on_accounts(&registry);
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "127.0.0.1", "root", "%"));

    // `BY` hashes the caching_sha2 way and is a real 70-byte `$A$...` shape,
    // not the native `*40HEX` shape.
    session
        .run("CREATE USER 'dana'@'%' IDENTIFIED WITH caching_sha2_password BY 'danapw'")
        .unwrap();
    assert_eq!(
        registry.plugin("dana", "%").as_deref(),
        Some("caching_sha2_password")
    );
    let dana_auth = registry.auth_string("dana", "%").unwrap();
    assert_eq!(dana_auth.len(), 70);
    assert!(dana_auth.starts_with("$A$"));
    assert_eq!(
        row_text(session.run("SHOW GRANTS FOR 'dana'@'%'")),
        [["GRANT USAGE ON *.* TO `dana`@`%`"]]
    );

    // A plugin-only clause (no BY/AS) is a passwordless account under that
    // plugin.
    session
        .run("CREATE USER 'tok'@'%' IDENTIFIED WITH tidb_auth_token")
        .unwrap();
    assert_eq!(
        registry.plugin("tok", "%").as_deref(),
        Some("tidb_auth_token")
    );
    assert_eq!(registry.auth_string("tok", "%").as_deref(), Some(""));

    // `AS '<hash>'` stores an already-hashed string once it is the right
    // shape for the plugin.
    let hash40 = format!("*{}", "F".repeat(40));
    session
        .run(&format!(
            "CREATE USER 'preset'@'%' IDENTIFIED WITH mysql_native_password AS '{hash40}'"
        ))
        .unwrap();
    assert_eq!(
        registry.auth_string("preset", "%").as_deref(),
        Some(hash40.as_str())
    );

    // A malformed `AS` hash is ErrPasswordFormat (1827), not a silent
    // truncation or panic.
    crate::tests_support::assert_err(session.run("CREATE USER 'bad'@'%' IDENTIFIED WITH mysql_native_password AS 'short'"), 1827, "The password hash doesn't have the expected format. Check if the correct password algorithm is being used with the PASSWORD() function.");
    assert!(!registry.user_exists("bad", "%"));

    // An unrecognized plugin is ErrPluginIsNotLoaded (1524): this tier
    // registers no extension auth plugins, so nothing outside Go's built-in
    // CREATE USER switch can ever be loaded.
    crate::tests_support::assert_err(
        session.run("CREATE USER 'nope'@'%' IDENTIFIED WITH 'no_such_plugin' BY 'x'"),
        1524,
        "Plugin 'no_such_plugin' is not loaded",
    );
    assert!(!registry.user_exists("nope", "%"));

    // `mysql_clear_password` and `tidb_session_token` are built-in plugin
    // NAMES (reserved against extensions) but are not in Go's CREATE USER
    // switch either, so they are refused the same way.
    crate::tests_support::assert_err(
        session.run("CREATE USER 'clear'@'%' IDENTIFIED WITH mysql_clear_password BY 'x'"),
        1524,
        "Plugin 'mysql_clear_password' is not loaded",
    );
}

/// CAPTURED: `RENAME USER` carries the authentication string AND every
/// scoped grant row to the new identity, leaves the old identity with no
/// grant row at all, and reports Go's two distinct reason clauses.
#[test]
fn rename_user_moves_the_whole_account_row() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut session = Session::on_accounts(&registry);
    session.run("CREATE TABLE test.t (a int)").unwrap();
    session
        .run("CREATE USER 'bob'@'%' IDENTIFIED BY 'bobpw'")
        .unwrap();
    session.run("GRANT SELECT ON *.* TO 'bob'@'%'").unwrap();
    session.run("GRANT SELECT ON test.* TO 'bob'@'%'").unwrap();
    session.run("GRANT SELECT ON test.t TO 'bob'@'%'").unwrap();
    session.run("CREATE USER 'occupied'@'%'").unwrap();

    session.run("RENAME USER 'bob'@'%' TO 'bobby'@'%'").unwrap();
    assert_eq!(
        registry.auth_string("bobby", "%").as_deref(),
        Some("*6793F32F5FAF66A40EFA6B5E9887765E983829BC")
    );
    assert_eq!(
        row_text(session.run("SHOW GRANTS FOR 'bobby'@'%'")),
        [
            ["GRANT SELECT ON *.* TO `bobby`@`%`"],
            ["GRANT SELECT ON `test`.* TO `bobby`@`%`"],
            ["GRANT SELECT ON `test`.`t` TO `bobby`@`%`"],
        ]
    );
    assert!(session.run("SHOW GRANTS FOR 'bob'@'%'").is_err());

    let error = session
        .run("RENAME USER 'nosuch'@'%' TO 'x'@'%'")
        .unwrap_err();
    assert!(
        error.equal(&tidb_exeerrors::ERR_CANNOT_USER),
        "{error:?}"
    );
    assert!(error.to_string().ends_with(" old did not exist"), "{error}");
    let error = session
        .run("RENAME USER 'bobby'@'%' TO 'occupied'@'%'")
        .unwrap_err();
    assert!(
        error.equal(&tidb_exeerrors::ERR_CANNOT_USER),
        "{error:?}"
    );
    assert!(error.to_string().ends_with(" new did exist"), "{error}");
}

/// Go `executeRenameUser` renames every pair in one transaction: each pair
/// sees the renames before it, and a failing pair rolls back the ones that
/// succeeded (`TestRenameUser`'s swap through a temporary name).
#[test]
fn rename_user_is_one_transaction() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut session = Session::on_accounts(&registry);
    session.run("CREATE USER ru3, ru4, ru6@localhost").unwrap();

    let error = session
        .run("RENAME USER ru3 TO ru5@localhost, nosuch TO ru7")
        .unwrap_err();
    assert!(
        error.equal(&tidb_exeerrors::ERR_CANNOT_USER),
        "{error:?}"
    );
    assert!(error.to_string().ends_with(" old did not exist"), "{error}");
    assert!(
        registry.user_exists("ru3", "%"),
        "the first pair rolled back"
    );
    assert!(!registry.user_exists("ru5", "localhost"));

    session
        .run("RENAME USER 'ru3' TO 'ru3_tmp', ru6@localhost TO ru3, 'ru3_tmp' to ru6@localhost")
        .unwrap();
    assert!(registry.user_exists("ru3", "%"));
    assert!(registry.user_exists("ru6", "localhost"));
    assert!(!registry.user_exists("ru3_tmp", "%"));
}

/// Go `RevokeExec.Next` names the session's own account for `CURRENT_USER`.
#[test]
fn revoke_from_current_user_names_the_session_account() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut session = Session::on_accounts(&registry);
    session.run("CREATE USER u4").unwrap();
    session
        .run("GRANT ALL ON *.* TO u4 WITH GRANT OPTION")
        .unwrap();
    let mut u4 = Session::with_catalog(session.shared_catalog());
    u4.attach_privileges(registry.clone());
    u4.set_user(tidb_parser::auth::UserIdentity::authenticated("u4", "localhost", "u4", "%"));
    u4.run("REVOKE ALL ON *.* FROM CURRENT_USER()").unwrap();
    let grants = row_text(session.run("SHOW GRANTS FOR u4"));
    assert!(
        grants
            .iter()
            .all(|row| !row[0].starts_with("GRANT ALL PRIVILEGES")),
        "{grants:?}"
    );
}

/// CAPTURED: `RENAME USER` also moves `mysql.role_edges` (both directions)
/// and `mysql.default_roles` rows, so a renamed grantee keeps every role it
/// held, a renamed role keeps every grantee it was granted to (and those
/// grantees' `SHOW GRANTS` still lists it), and default-role membership
/// follows the rename too.
#[test]
fn rename_user_moves_role_edges_and_default_roles() {
    let mut session = session_with_privileges();
    session.run("CREATE ROLE 'r1'@'%'").unwrap();
    session.run("CREATE USER 'u1'@'%'").unwrap();
    session.run("GRANT 'r1'@'%' TO 'u1'@'%'").unwrap();
    session.run("SET DEFAULT ROLE 'r1'@'%' TO 'u1'@'%'").ok();

    // Renaming the GRANTEE: the new identity keeps the granted role.
    session.run("RENAME USER 'u1'@'%' TO 'u2'@'%'").unwrap();
    assert_eq!(
        row_text(session.run("SHOW GRANTS FOR 'u2'@'%' USING 'r1'@'%'")),
        [
            ["GRANT USAGE ON *.* TO `u2`@`%`"],
            ["GRANT `r1`@`%` TO `u2`@`%`"],
        ]
    );

    // Renaming the ROLE: the existing grantee's edge follows to the new name.
    session.run("RENAME USER 'r1'@'%' TO 'r2'@'%'").unwrap();
    assert_eq!(
        row_text(session.run("SHOW GRANTS FOR 'u2'@'%' USING 'r2'@'%'")),
        [
            ["GRANT USAGE ON *.* TO `u2`@`%`"],
            ["GRANT `r2`@`%` TO `u2`@`%`"],
        ]
    );
}

/// CAPTURED: `ALTER USER ... IDENTIFIED WITH <plugin> [BY '<password>' | AS
/// '<hash>']` rewrites BOTH `mysql.user.plugin` and `authentication_string`,
/// the same as `CREATE USER`'s clause; a bare `IDENTIFIED BY` (no `WITH`)
/// leaves the account's existing plugin untouched.
#[test]
fn alter_user_identified_with_changes_the_plugin_and_password() {
    let mut session = session_with_privileges();
    session
        .run("CREATE USER 'bob'@'%' IDENTIFIED BY 'bobpw'")
        .unwrap();
    let registry = session.privileges.clone().unwrap();
    assert_eq!(
        registry.plugin("bob", "%").as_deref(),
        Some("mysql_native_password")
    );

    // Plugin + password together.
    session
        .run("ALTER USER 'bob'@'%' IDENTIFIED WITH caching_sha2_password BY 'newpw'")
        .unwrap();
    assert_eq!(
        registry.plugin("bob", "%").as_deref(),
        Some("caching_sha2_password")
    );
    let auth = registry.auth_string("bob", "%").unwrap();
    assert!(auth.starts_with("$A$"), "got {auth:?}");

    // A bare IDENTIFIED BY afterwards keeps the now-current plugin rather
    // than resetting it to mysql_native_password.
    session
        .run("ALTER USER 'bob'@'%' IDENTIFIED BY 'again'")
        .unwrap();
    assert_eq!(
        registry.plugin("bob", "%").as_deref(),
        Some("caching_sha2_password")
    );
}

/// CAPTURED: `ALTER USER ... ACCOUNT LOCK` / `ACCOUNT UNLOCK` flips the same
/// `account_locked` flag a role's password-less row uses, so a locked plain
/// user refuses login exactly like a role does, and `ACCOUNT UNLOCK`
/// reverses it.
#[test]
fn alter_user_account_lock_unlock() {
    let mut session = session_with_privileges();
    session.run("CREATE USER 'bob'@'%'").unwrap();
    let registry = session.privileges.clone().unwrap();
    assert!(!registry.is_role("bob", "%"));

    session.run("ALTER USER 'bob'@'%' ACCOUNT LOCK").unwrap();
    assert!(registry.is_role("bob", "%"));

    session.run("ALTER USER 'bob'@'%' ACCOUNT UNLOCK").unwrap();
    assert!(!registry.is_role("bob", "%"));

    crate::tests_support::assert_err(
        session.run("ALTER USER 'nosuch'@'%' ACCOUNT LOCK"),
        1396,
        "Operation ALTER USER failed for 'nosuch'@'%'",
    );
    session
        .run("ALTER USER IF EXISTS 'nosuch'@'%' ACCOUNT LOCK")
        .unwrap();
}

/// CAPTURED: `DROP USER` clears the account's scoped grant rows too, so
/// an account later recreated under the same identity starts from USAGE
/// rather than inheriting the dropped account's grants.
#[test]
fn drop_user_clears_scoped_grant_rows() {
    let mut session = session_with_privileges();
    session.run("CREATE USER 'gone'@'%'").unwrap();
    session.run("GRANT SELECT ON test.* TO 'gone'@'%'").unwrap();
    session.run("DROP USER 'gone'@'%'").unwrap();
    session.run("CREATE USER 'gone'@'%'").unwrap();
    assert_eq!(
        row_text(session.run("SHOW GRANTS FOR 'gone'@'%'")),
        [["GRANT USAGE ON *.* TO `gone`@`%`"]]
    );
}

/// `SHOW CREATE USER`: CAPTURED against `pkg/executor/show.go`'s
/// `fetchShowCreateUser` (test store, `testkit.CreateMockStore`). A freshly
/// created native-password account prints the full DEFAULT clause set this
/// tier has no storage for beyond plugin/hash/lock:
/// `CREATE USER 'u'@'%' IDENTIFIED WITH 'mysql_native_password' AS
/// '*<HASH>' REQUIRE NONE PASSWORD EXPIRE DEFAULT ACCOUNT UNLOCK PASSWORD
/// HISTORY DEFAULT PASSWORD REUSE INTERVAL DEFAULT`. A passwordless account
/// prints `AS ''`.
#[test]
fn show_create_user_prints_the_captured_default_clause_set() {
    let mut session = session_with_privileges();
    session
        .run("CREATE USER 'plain'@'%' IDENTIFIED BY 'pw1234'")
        .unwrap();
    let rows = row_text(session.run("SHOW CREATE USER 'plain'@'%'"));
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0][0],
        "CREATE USER `plain`@`%` IDENTIFIED WITH 'mysql_native_password' AS \
         '*0DB55B5CA3F29C6BCD42E6CF2D2BA346859991AB' REQUIRE NONE PASSWORD \
         EXPIRE DEFAULT ACCOUNT UNLOCK PASSWORD HISTORY DEFAULT PASSWORD \
         REUSE INTERVAL DEFAULT"
    );

    session.run("CREATE USER 'nopw'@'%'").unwrap();
    let rows = row_text(session.run("SHOW CREATE USER 'nopw'@'%'"));
    assert_eq!(
        rows[0][0],
        "CREATE USER `nopw`@`%` IDENTIFIED WITH 'mysql_native_password' AS \
         '' REQUIRE NONE PASSWORD EXPIRE DEFAULT ACCOUNT UNLOCK PASSWORD \
         HISTORY DEFAULT PASSWORD REUSE INTERVAL DEFAULT"
    );
}

/// A `caching_sha2_password`/`tidb_sm3_password` account's `IDENTIFIED
/// WITH` clause names the real configured plugin, not the server default
/// (CAPTURED: Go reads `mysql.user.plugin`, not
/// `default_authentication_plugin`, whenever the row has a non-empty
/// plugin).
#[test]
fn show_create_user_names_the_accounts_own_plugin() {
    let mut session = session_with_privileges();
    session
        .run("CREATE USER 'sha2'@'%' IDENTIFIED WITH 'caching_sha2_password' BY 'pw1234'")
        .unwrap();
    let rows = row_text(session.run("SHOW CREATE USER 'sha2'@'%'"));
    assert!(rows[0][0]
        .starts_with("CREATE USER `sha2`@`%` IDENTIFIED WITH 'caching_sha2_password' AS '"));
}

/// A ROLE is a locked `mysql.user` row with no password (Go's `CREATE
/// ROLE`), so `SHOW CREATE USER` on one prints `ACCOUNT LOCK` and an empty
/// hash exactly like an `ALTER USER ... ACCOUNT LOCK`'d plain user would
/// (CAPTURED; the two are indistinguishable at this column set, which is
/// itself the captured Go behavior -- both are one `account_locked='Y'`
/// row).
#[test]
fn show_create_user_reflects_account_lock_for_roles_and_locked_users() {
    let mut session = session_with_privileges();
    session.run("CREATE ROLE 'role1'").unwrap();
    let rows = row_text(session.run("SHOW CREATE USER 'role1'@'%'"));
    assert!(rows[0][0].contains(" ACCOUNT LOCK "));

    session
        .run("CREATE USER 'locked'@'%' IDENTIFIED BY 'pw1234'")
        .unwrap();
    session.run("ALTER USER 'locked'@'%' ACCOUNT LOCK").unwrap();
    let rows = row_text(session.run("SHOW CREATE USER 'locked'@'%'"));
    assert!(rows[0][0].contains(" ACCOUNT LOCK "));
    session
        .run("ALTER USER 'locked'@'%' ACCOUNT UNLOCK")
        .unwrap();
    let rows = row_text(session.run("SHOW CREATE USER 'locked'@'%'"));
    assert!(rows[0][0].contains(" ACCOUNT UNLOCK "));
}

/// `SHOW CREATE USER` on a missing account is Go's `ErrCannotUser` (1396),
/// quoted `'user'@'host'` like every other account-management error this
/// tier reports the same way (CAPTURED against
/// `exeerrors.ErrCannotUser.GenWithStackByArgs("SHOW CREATE USER", ...)`).
#[test]
fn show_create_user_reports_cannot_user_for_a_missing_account() {
    let mut session = session_with_privileges();
    crate::tests_support::assert_err(
        session.run("SHOW CREATE USER 'nosuch'@'%'"),
        1396,
        "Operation SHOW CREATE USER failed for 'nosuch'@'%'",
    );
}

/// `SHOW CREATE USER CURRENT_USER()` resolves the SESSION's own identity,
/// the same account `SHOW GRANTS` (no `FOR`) resolves to.
#[test]
fn show_create_user_current_user_resolves_the_session_identity() {
    let mut session = session_with_privileges();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "127.0.0.1", "root", "%"));
    let rows = row_text(session.run("SHOW CREATE USER CURRENT_USER()"));
    assert!(rows[0][0].starts_with("CREATE USER `root`@`%` IDENTIFIED WITH"));
}

/// `REQUIRE SSL` / `REQUIRE NONE` are real stored state, and the
/// certificate-bearing forms are refused BY NAME rather than accepted and
/// then ignored.
///
/// MEASURED against a real TiDB in this checkout:
///
/// ```text
/// CREATE USER 'ssl'@'%' REQUIRE SSL     mysql.global_priv.PRIV {"ssl_type":1}
/// CREATE USER 'x509'@'%' REQUIRE X509   {"ssl_type":2}
/// CREATE USER 'plain'@'%'               {}
/// ALTER USER 'plain'@'%' REQUIRE SSL    {"ssl_type":1}
/// ALTER USER 'plain'@'%' REQUIRE NONE   {}
/// SHOW CREATE USER 'ssl'@'%'    ... AS '' REQUIRE SSL PASSWORD EXPIRE ...
/// SHOW CREATE USER 'plain'@'%'  ... AS '' REQUIRE NONE PASSWORD EXPIRE ...
/// ```
///
/// Every supported REQUIRE property is persisted and shown from global_priv.
#[test]
fn require_policies_are_stored_shown_and_invalid_forms_are_refused() {
    let mut session = session_with_privileges();
    session.run("CREATE USER 'ssl'@'%' REQUIRE SSL").unwrap();
    session.run("CREATE USER 'plain'@'%'").unwrap();

    let shown = |session: &mut Session, account: &str| {
        row_text(session.run(&format!("SHOW CREATE USER '{account}'@'%'")))[0][0].clone()
    };
    assert!(shown(&mut session, "ssl").contains(" REQUIRE SSL "));
    assert!(shown(&mut session, "plain").contains(" REQUIRE NONE "));

    // ALTER USER writes the same row, and REQUIRE NONE clears it.
    session.run("ALTER USER 'plain'@'%' REQUIRE SSL").unwrap();
    assert!(shown(&mut session, "plain").contains(" REQUIRE SSL "));
    session.run("ALTER USER 'plain'@'%' REQUIRE NONE").unwrap();
    assert!(shown(&mut session, "plain").contains(" REQUIRE NONE "));
    // Go master `executeAlterUser` (#70401) writes the policy only for an
    // ALTER with a REQUIRE clause, so a password-only ALTER keeps it.
    session
        .run("ALTER USER 'ssl'@'%' IDENTIFIED BY 'x'")
        .unwrap();
    assert!(shown(&mut session, "ssl").contains(" REQUIRE SSL "));

    session.run("CREATE USER 'x509'@'%' REQUIRE X509").unwrap();
    assert!(shown(&mut session, "x509").contains(" REQUIRE X509 "));
    for (account, clause) in [
        ("c2", "SUBJECT '/CN=x'"),
        ("c3", "ISSUER '/CN=x'"),
        ("c4", "CIPHER 'TLS_AES_256_GCM_SHA384'"),
        ("c5", "SAN 'URI:spiffe://domain/ns/*,DNS:client'"),
    ] {
        session
            .run(&format!("CREATE USER '{account}'@'%' REQUIRE {clause}"))
            .unwrap();
        assert!(shown(&mut session, account).contains(&format!(" REQUIRE {clause} ")));
        // An ALTER USER without REQUIRE keeps the policy (see above).
        session
            .run(&format!(
                "ALTER USER '{account}'@'%' IDENTIFIED BY 'rotated'"
            ))
            .unwrap();
        assert!(shown(&mut session, account).contains(&format!(" REQUIRE {clause} ")));
        session
            .run(&format!("ALTER USER '{account}'@'%' REQUIRE {clause}"))
            .unwrap();
        assert!(shown(&mut session, account).contains(&format!(" REQUIRE {clause} ")));
        session
            .run(&format!("ALTER USER '{account}'@'%' REQUIRE NONE"))
            .unwrap();
        assert!(shown(&mut session, account).contains(" REQUIRE NONE "));
    }
    session.run("ALTER USER 'plain'@'%' REQUIRE SUBJECT '/CN=x' AND ISSUER '/CN=ca' AND CIPHER 'TLS_AES_256_GCM_SHA384' AND SAN 'DNS:x'").unwrap();
    assert!(shown(&mut session, "plain").contains(
        " REQUIRE CIPHER 'TLS_AES_256_GCM_SHA384' ISSUER '/CN=ca' SUBJECT '/CN=x' SAN 'DNS:x' "
    ));
    for clause in [
        "SUBJECT '/UNKNOWN=x'",
        "ISSUER '/CN=x=y'",
        "CIPHER 'bogus'",
        "SAN 'EMAIL:x'",
        "SAN 'missing-colon'",
        "SUBJECT '/CN=a' AND SUBJECT '/CN=b'",
        // Go: `Duplicate require  clause` (no type name for TOKEN_ISSUER).
        "TOKEN_ISSUER 'a' AND TOKEN_ISSUER 'b'",
    ] {
        assert!(
            session
                .run(&format!("CREATE USER 'invalid'@'%' REQUIRE {clause}"))
                .is_err(),
            "{clause}"
        );
        assert!(session.run("SHOW CREATE USER 'invalid'@'%'").is_err());
    }
}

/// Go `executeCreateUser` / `executeAlterUser`'s TOKEN_ISSUER: recorded in
/// `mysql.user.Token_issuer` for a `tidb_auth_token` account (shown as
/// `token_issuer <value>`), a warning otherwise. Captured from a Go server:
///
/// ```text
/// CREATE USER 'invalid'@'%' REQUIRE TOKEN_ISSUER 'issuer'
///   Warning 1105 TOKEN_ISSUER is not needed for 'mysql_native_password' user
/// CREATE USER 'tok'@'%' IDENTIFIED WITH 'tidb_auth_token' REQUIRE TOKEN_ISSUER 'iss1' ATTRIBUTE '{"email": "a@b.c"}'
/// CREATE USER 'tok2'@'%' IDENTIFIED WITH 'tidb_auth_token'
///   Warning 1105 TOKEN_ISSUER is needed for 'tidb_auth_token' user, please use 'alter user' to declare it
/// ALTER USER 'tok2'@'%' REQUIRE TOKEN_ISSUER 'iss2'
/// ALTER USER 'invalid'@'%' REQUIRE TOKEN_ISSUER 'x'
///   Warning 1105 TOKEN_ISSUER is not needed for the auth plugin
/// ALTER USER 'invalid'@'%' IDENTIFIED WITH 'tidb_auth_token'
///   Warning 1105 Auth plugin 'tidb_auth_plugin' needs TOKEN_ISSUER
/// ```
#[test]
fn token_issuer_is_recorded_for_token_accounts_like_go() {
    let mut session = session_with_privileges();
    let shown = |session: &mut Session, account: &str| {
        row_text(session.run(&format!("SHOW CREATE USER '{account}'@'%'")))[0][0].clone()
    };
    let warnings = |session: &Session| -> Vec<(u16, String)> { warnings_of(session) };
    session.run("CREATE USER 'invalid'@'%' REQUIRE TOKEN_ISSUER 'issuer'").unwrap();
    assert_eq!(warnings(&session), [(1105, "TOKEN_ISSUER is not needed for 'mysql_native_password' user".to_owned())]);
    assert_eq!(
        shown(&mut session, "invalid"),
        "CREATE USER `invalid`@`%` IDENTIFIED WITH 'mysql_native_password' AS '' REQUIRE NONE PASSWORD EXPIRE DEFAULT ACCOUNT UNLOCK PASSWORD HISTORY DEFAULT PASSWORD REUSE INTERVAL DEFAULT"
    );
    session
        .run(r#"CREATE USER 'tok'@'%' IDENTIFIED WITH 'tidb_auth_token' REQUIRE TOKEN_ISSUER 'iss1' ATTRIBUTE '{"email": "a@b.c"}'"#)
        .unwrap();
    assert!(warnings(&session).is_empty());
    assert_eq!(
        shown(&mut session, "tok"),
        r#"CREATE USER `tok`@`%` IDENTIFIED WITH 'tidb_auth_token' AS '' REQUIRE NONE token_issuer iss1 PASSWORD EXPIRE DEFAULT ACCOUNT UNLOCK PASSWORD HISTORY DEFAULT PASSWORD REUSE INTERVAL DEFAULT ATTRIBUTE '{"email": "a@b.c"}'"#
    );
    session.run("CREATE USER 'tok2'@'%' IDENTIFIED WITH 'tidb_auth_token'").unwrap();
    assert_eq!(
        warnings(&session),
        [(1105, "TOKEN_ISSUER is needed for 'tidb_auth_token' user, please use 'alter user' to declare it".to_owned())]
    );
    session.run("ALTER USER 'tok2'@'%' REQUIRE TOKEN_ISSUER 'iss2'").unwrap();
    assert!(warnings(&session).is_empty());
    assert_eq!(
        shown(&mut session, "tok2"),
        "CREATE USER `tok2`@`%` IDENTIFIED WITH 'tidb_auth_token' AS '' REQUIRE NONE token_issuer iss2 PASSWORD EXPIRE DEFAULT ACCOUNT UNLOCK PASSWORD HISTORY DEFAULT PASSWORD REUSE INTERVAL DEFAULT"
    );
    session.run("ALTER USER 'invalid'@'%' REQUIRE TOKEN_ISSUER 'x'").unwrap();
    assert_eq!(warnings(&session), [(1105, "TOKEN_ISSUER is not needed for the auth plugin".to_owned())]);
    session.run("ALTER USER 'invalid'@'%' IDENTIFIED WITH 'tidb_auth_token'").unwrap();
    assert_eq!(warnings(&session), [(1105, "Auth plugin 'tidb_auth_plugin' needs TOKEN_ISSUER".to_owned())]);
}

/// Go `executeCreateUser`/`executeAlterUser`: the anonymous account's password
/// cannot be expired (3016); ALTER USER is atomic -- a missing account fails
/// the statement (1396) without changing the others -- and under IF EXISTS
/// each missing account is Note 3162.
#[test]
fn alter_user_is_atomic_and_refuses_anonymous_expiry() {
    let mut s = session_with_privileges();
    let error = s
        .run("CREATE USER ''@localhost IDENTIFIED BY 'pass' PASSWORD EXPIRE")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 3016, "{}", error.message);
    s.run("CREATE USER ''@localhost IDENTIFIED BY 'pass'")
        .unwrap();
    let error = s
        .run("ALTER USER ''@localhost PASSWORD EXPIRE")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 3016, "{}", error.message);

    s.run("CREATE USER test1 IDENTIFIED WITH 'mysql_native_password' BY '1234'")
        .unwrap();
    let before = row_text(
        s.run(r#"SELECT authentication_string FROM mysql.user WHERE User="test1" and Host="%""#),
    );
    let error = s
        .run("ALTER USER 'test1' IDENTIFIED BY '222', 'test_not_exist'@'localhost' IDENTIFIED BY '111'")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(
        (error.code, error.message.as_str()),
        (
            1396,
            "Operation ALTER USER failed for 'test_not_exist'@'localhost'"
        )
    );
    assert_eq!(
        row_text(s.run(
            r#"SELECT authentication_string FROM mysql.user WHERE User="test1" and Host="%""#
        )),
        before
    );
    s.run("ALTER USER IF EXISTS 'test1' IDENTIFIED BY '222', 'test_not_exist'@'localhost' IDENTIFIED BY '111'")
        .unwrap();
    assert_eq!(
        row_text(s.run("show warnings")),
        vec![vec![
            "Note",
            "3162",
            "User 'test_not_exist'@'localhost' does not exist."
        ]]
    );
}

/// Go `fetchShowCreateUser` reads the account from `mysql.user`, not the
/// privilege cache: an emptied `plugin` shows the global
/// `default_authentication_plugin`, and the metadata and locking columns
/// render as Go renders them (oracle-captured).
#[test]
fn show_create_user_renders_the_mysql_user_row() {
    let privs = tidb_privilege::PrivilegeRegistry::default();
    let mut boot = bootstrap_session(&privs);
    boot.run("CREATE USER 'u1'@'%' IDENTIFIED WITH 'mysql_native_password'")
        .unwrap();
    boot.run("SET GLOBAL default_authentication_plugin = 'caching_sha2_password'")
        .unwrap();
    boot.run("UPDATE mysql.user SET plugin = '' WHERE user = 'u1'")
        .unwrap();
    boot.run(
        "CREATE USER 'u2'@'%' FAILED_LOGIN_ATTEMPTS 3 PASSWORD_LOCK_TIME UNBOUNDED \
         COMMENT 'hello'",
    )
    .unwrap();
    boot.run("CREATE USER 'u3'@'%' ATTRIBUTE '{\"age\": 20}'")
        .unwrap();
    let show = |session: &mut Session, account: &str| {
        row_text(session.run(&format!("SHOW CREATE USER {account}")))[0][0].clone()
    };
    assert_eq!(
        show(&mut boot, "'u1'@'%'"),
        "CREATE USER `u1`@`%` IDENTIFIED WITH 'caching_sha2_password' AS '' REQUIRE NONE \
         PASSWORD EXPIRE DEFAULT ACCOUNT UNLOCK PASSWORD HISTORY DEFAULT PASSWORD REUSE \
         INTERVAL DEFAULT"
    );
    assert_eq!(
        show(&mut boot, "'u2'@'%'"),
        "CREATE USER `u2`@`%` IDENTIFIED WITH 'caching_sha2_password' AS '' REQUIRE NONE \
         PASSWORD EXPIRE DEFAULT ACCOUNT UNLOCK PASSWORD HISTORY DEFAULT PASSWORD REUSE \
         INTERVAL DEFAULT FAILED_LOGIN_ATTEMPTS 3 PASSWORD_LOCK_TIME UNBOUNDED \
         ATTRIBUTE '{\"comment\": \"hello\"}'"
    );
    assert_eq!(
        show(&mut boot, "'u3'@'%'"),
        "CREATE USER `u3`@`%` IDENTIFIED WITH 'caching_sha2_password' AS '' REQUIRE NONE \
         PASSWORD EXPIRE DEFAULT ACCOUNT UNLOCK PASSWORD HISTORY DEFAULT PASSWORD REUSE \
         INTERVAL DEFAULT ATTRIBUTE '{\"age\": 20}'"
    );
}

/// The privilege tables hold what Go's account executors write into them
/// (`grant.go`, `revoke.go`, `simple.go`), step for step on one account.
/// Captured from Go TiDB.
#[test]
fn account_statements_write_the_privilege_tables_like_go() {
    let privs = tidb_privilege::PrivilegeRegistry::default();
    let mut session = bootstrap_session(&privs);
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "%", "root", "%"));
    let rows = |session: &mut Session, sql: &str| row_text(session.run(sql));
    let run = |session: &mut Session, sql: &str| {
        session
            .run(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    };
    run(&mut session, "create user u0");
    assert_eq!(
        rows(
            &mut session,
            "select priv from mysql.global_priv where user='u0'"
        ),
        [["{}"]]
    );
    run(&mut session, "create user u1 require ssl");
    // Go master (#70401): an ALTER without REQUIRE keeps the policy.
    run(&mut session, "alter user u1 identified by 'x'");
    assert_eq!(
        rows(
            &mut session,
            "select priv from mysql.global_priv where user='u1'"
        ),
        [[r#"{"ssl_type":1}"#]]
    );
    run(&mut session, "alter user u1 require x509");
    run(&mut session, "grant select on *.* to u1");
    assert_eq!(
        rows(
            &mut session,
            "select priv from mysql.global_priv where user='u1'"
        ),
        [[r#"{"ssl_type":2}"#]]
    );
    run(&mut session, "create role r1");
    assert_eq!(
        rows(
            &mut session,
            "select priv from mysql.global_priv where user='r1'"
        ),
        [["{}"]]
    );

    run(&mut session, "grant select on test.* to u0");
    assert_eq!(
        rows(
            &mut session,
            "select Host, DB, User, Select_priv, Insert_priv from mysql.db where user='u0'"
        ),
        [["%", "test", "u0", "Y", "N"]]
    );
    run(&mut session, "create table test.t(a int, b int)");
    run(&mut session, "grant insert, select(a) on test.t to u0");
    assert_eq!(
        rows(
            &mut session,
            "select Grantor, Table_priv, Column_priv from mysql.tables_priv where user='u0'"
        ),
        [["root@%", "Insert", "Insert"]]
    );
    assert_eq!(
        rows(
            &mut session,
            "select Column_name, Column_priv from mysql.columns_priv where user='u0'"
        ),
        [["a", "Select"]]
    );
    let table_privs = "select Table_priv, Column_priv from mysql.tables_priv where user='u0'";
    run(
        &mut session,
        "grant select, update on test.t to u0 with grant option",
    );
    assert_eq!(
        rows(&mut session, table_privs),
        [["Select,Insert,Update,Grant", "Select,Insert,Update"]]
    );
    run(&mut session, "revoke insert, select on test.t from u0");
    assert_eq!(
        rows(&mut session, table_privs),
        [["Update,Grant", "Update"]]
    );
    run(&mut session, "revoke all on test.t from u0");
    assert_eq!(rows(&mut session, table_privs), [["Grant", ""]]);
    run(&mut session, "revoke select(a) on test.t from u0");
    assert_eq!(
        rows(
            &mut session,
            "select count(*) from mysql.columns_priv where user='u0'"
        ),
        [["0"]]
    );
    run(&mut session, "revoke select on test.* from u0");
    assert_eq!(
        rows(
            &mut session,
            "select count(*) from mysql.db where user='u0'"
        ),
        [["0"]]
    );
    let error = session
        .run("revoke select on test.* from u0")
        .expect_err("the db row is gone")
        .to_mysql_error();
    assert_eq!(
        error.message,
        "There is no such grant defined for user 'u0' on host '%' on database test"
    );
    // Go's `revokePriv` returns before touching the row for USAGE, so the
    // empty row `GRANT USAGE` created survives any number of revokes; and
    // `DB`/`Table_name` are utf8mb4_general_ci, so a REVOKE spelling the
    // table differently reaches the row the GRANT spelled
    // (executor/revoke.result).
    run(&mut session, "grant usage on test.* to u0");
    run(&mut session, "revoke usage on test.* from u0");
    run(&mut session, "revoke usage on test.* from u0");
    assert_eq!(
        rows(
            &mut session,
            "select Select_priv from mysql.db where user='u0'"
        ),
        [["N"]]
    );
    run(&mut session, "create table test.TABLE_PRIV(id int)");
    run(&mut session, "grant select on test.table_priv to u0");
    run(&mut session, "revoke select on test.TABLE_PRIV from u0");
    assert_eq!(
        rows(
            &mut session,
            "select count(*) from mysql.tables_priv where user='u0' and table_name='table_priv'"
        ),
        [["0"]]
    );

    run(
        &mut session,
        "grant backup_admin on *.* to u0 with grant option",
    );
    run(&mut session, "grant restore_admin on *.* to u0");
    let dynamic = "select user, host, priv, with_grant_option from mysql.global_grants \
                   where user='u0' order by priv";
    assert_eq!(
        rows(&mut session, dynamic),
        [
            ["u0", "%", "BACKUP_ADMIN", "Y"],
            ["u0", "%", "RESTORE_ADMIN", "N"]
        ]
    );
    run(&mut session, "revoke backup_admin on *.* from u0");
    assert_eq!(
        rows(&mut session, dynamic),
        [["u0", "%", "RESTORE_ADMIN", "N"]]
    );

    run(&mut session, "grant r1 to u0");
    assert_eq!(
        rows(&mut session, "select * from mysql.role_edges"),
        [["%", "r1", "%", "u0", "N"]]
    );
    run(&mut session, "set default role r1 to u0");
    assert_eq!(
        rows(&mut session, "select * from mysql.default_roles"),
        [["%", "u0", "%", "r1"]]
    );
    run(&mut session, "set default role all to u0");
    assert_eq!(
        rows(&mut session, "select * from mysql.default_roles"),
        [["%", "u0", "%", "r1"]]
    );

    run(&mut session, "grant select on test.* to u0");
    run(&mut session, "rename user u0 to u9");
    assert_eq!(
        rows(&mut session, "select user from mysql.db where db='test'"),
        [["u9"]]
    );
    assert_eq!(
        rows(&mut session, "select * from mysql.role_edges"),
        [["%", "r1", "%", "u9", "N"]]
    );
    assert_eq!(
        rows(&mut session, "select user from mysql.global_grants"),
        [["u9"]]
    );
    run(&mut session, "drop user u9");
    for table in ["db", "role_edges", "default_roles", "global_grants"] {
        assert_eq!(
            rows(&mut session, &format!("select count(*) from mysql.{table}")),
            [["0"]],
            "{table}"
        );
    }
    assert_eq!(
        rows(
            &mut session,
            "select count(*) from mysql.global_priv where user='u9'"
        ),
        [["0"]]
    );
}

/// Go master `TestAlterUserPreservesRequire` (#70401): an ALTER USER without
/// a REQUIRE clause keeps the account's TLS requirements; an explicit REQUIRE
/// still replaces them, and a TOKEN_ISSUER-only REQUIRE writes no
/// `mysql.global_priv` row.
#[test]
fn alter_user_preserves_require() {
    let mut session = session_with_privileges();
    let priv_of = |session: &mut Session, user: &str| {
        row_text(session.run(&format!("SELECT Priv FROM mysql.global_priv WHERE User='{user}' AND Host='%'")))
    };
    session
        .run("CREATE USER 'require_user'@'%' REQUIRE SUBJECT '/C=US/O=Example/CN=TiDB' SAN 'DNS:foo'")
        .unwrap();
    let required = vec![vec![r#"{"ssl_type":3,"x509_subject":"/C=US/O=Example/CN=TiDB","san":"DNS:foo"}"#.to_owned()]];
    assert_eq!(priv_of(&mut session, "require_user"), required);

    // ALTER USER without a REQUIRE clause must not wipe the TLS requirements.
    session.run("ALTER USER 'require_user'@'%' ACCOUNT LOCK").unwrap();
    assert_eq!(priv_of(&mut session, "require_user"), required);
    assert_eq!(
        row_text(session.run("SELECT Account_locked FROM mysql.user WHERE User='require_user' AND Host='%'")),
        [["Y"]]
    );
    assert_eq!(
        row_text(session.run("SHOW CREATE USER 'require_user'@'%'")),
        [["CREATE USER `require_user`@`%` IDENTIFIED WITH 'mysql_native_password' AS '' REQUIRE SUBJECT '/C=US/O=Example/CN=TiDB' SAN 'DNS:foo' PASSWORD EXPIRE DEFAULT ACCOUNT LOCK PASSWORD HISTORY DEFAULT PASSWORD REUSE INTERVAL DEFAULT"]]
    );

    // A few more attribute-only ALTERs must also preserve the requirements.
    for sql in [
        "ALTER USER 'require_user'@'%' ACCOUNT UNLOCK",
        "ALTER USER 'require_user'@'%' PASSWORD EXPIRE",
        "ALTER USER 'require_user'@'%' COMMENT ''",
    ] {
        session.run(sql).unwrap();
        assert_eq!(priv_of(&mut session, "require_user"), required, "{sql}");
    }

    // An explicit REQUIRE clause is still honored.
    session.run("ALTER USER 'require_user'@'%' REQUIRE SSL").unwrap();
    assert_eq!(priv_of(&mut session, "require_user"), [[r#"{"ssl_type":1}"#]]);
    // REQUIRE NONE explicitly clears the requirements.
    session.run("ALTER USER 'require_user'@'%' REQUIRE NONE").unwrap();
    assert_eq!(priv_of(&mut session, "require_user"), [["{}"]]);

    // A token-issuer-only REQUIRE is stored in mysql.user, not global_priv, so
    // it must not write an (empty) global_priv row.
    session
        .run("CREATE USER 'token_only'@'%' IDENTIFIED WITH 'tidb_auth_token' REQUIRE token_issuer 'issuer-abc'")
        .unwrap();
    let count = |session: &mut Session| {
        row_text(session.run("SELECT count(*) FROM mysql.global_priv WHERE User='token_only' AND Host='%'"))
    };
    assert_eq!(count(&mut session), [["0"]]);
    session.run("ALTER USER 'token_only'@'%' ACCOUNT LOCK").unwrap();
    assert_eq!(count(&mut session), [["0"]]);
    assert_eq!(
        row_text(session.run("SHOW CREATE USER 'token_only'@'%'")),
        [["CREATE USER `token_only`@`%` IDENTIFIED WITH 'tidb_auth_token' AS '' REQUIRE NONE token_issuer issuer-abc PASSWORD EXPIRE DEFAULT ACCOUNT LOCK PASSWORD HISTORY DEFAULT PASSWORD REUSE INTERVAL DEFAULT"]]
    );
}

/// Go keeps `SessionVars.User` as separate fields, so a name's own `@` never
/// ends it: `'root@x'@'%'` is not `'root'@'x@%'`, which the `'root'@'%'` row
/// would match.
#[test]
fn a_user_named_like_root_with_an_at_sign_has_no_rights_of_root() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut root = Session::on_accounts(&registry);
    root.run("CREATE TABLE test.t (a INT)").unwrap();
    root.run("CREATE USER 'root@x'@'%'").unwrap();
    let mut session = session_as(&registry, root.shared_catalog(), "root@x", "%");
    assert_err(
        session.run("SELECT * FROM test.t"),
        1142,
        "SELECT command denied to user 'root@x'@'%' for table 't'",
    );
    assert_eq!(session.run("CREATE USER bob").unwrap_err().to_mysql_error().code, 1227);
    assert!(!registry.user_exists("bob", "%"));
}

/// The statements that read the session's own account find one whose name
/// holds an `@`.
#[test]
fn a_user_name_with_an_at_sign_works_as_any_other() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut root = Session::on_accounts(&registry);
    root.run("CREATE TABLE test.t (a INT)").unwrap();
    root.run("CREATE USER 'a@b'@'%'").unwrap();
    root.run("GRANT ALL ON *.* TO 'a@b'@'%'").unwrap();
    root.run("CREATE ROLE rr").unwrap();
    root.run("GRANT rr TO 'a@b'@'%'").unwrap();
    let mut session = session_as(&registry, root.shared_catalog(), "a@b", "%");
    session.run("USE test").unwrap();
    session.run("INSERT INTO t VALUES (1)").unwrap();
    assert_eq!(row_text(session.run("SELECT * FROM t")), [["1"]]);
    assert_eq!(
        row_text(session.run("SELECT CURRENT_USER(), USER()")),
        [["a@b@%", "a@b@%"]]
    );
    assert_eq!(
        row_text(session.run("SHOW GRANTS"))[0],
        ["GRANT ALL PRIVILEGES ON *.* TO `a@b`@`%`"]
    );
    session.run("SET ROLE rr").unwrap();
    assert_eq!(row_text(session.run("SELECT CURRENT_ROLE()")), [["`rr`@`%`"]]);
    session.run("SET PASSWORD = 'x'").unwrap();
    assert_eq!(
        registry.auth_string("a@b", "%"),
        Some(tidb_privilege::encode_password("x"))
    );
}
