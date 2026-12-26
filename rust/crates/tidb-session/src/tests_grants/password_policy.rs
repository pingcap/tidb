//! Password locking and expiry: the `User_attributes` JSON Go stores, the
//! clauses `SHOW CREATE USER` prints back, and the sandboxed session an
//! expired password produces.

use crate::tests_support::*;
use crate::*;

#[test]
fn validate_password_enforces_account_writes_and_scores_sql_values() {
    let mut session = session_with_privileges();
    let registry = session.privileges.clone().unwrap();
    session
        .run("SET GLOBAL validate_password.enable = ON")
        .unwrap();
    session
        .run("SET GLOBAL validate_password.dictionary = '1234'")
        .unwrap();

    let error = session
        .run("CREATE USER 'weak'@'%' IDENTIFIED BY '1234'")
        .unwrap_err();
    assert!(&error.equal(&tidb_variable::variable_errors::ERR_NOT_VALID_PASSWORD));
    let wire = error.to_mysql_error();
    assert_eq!(wire.code, 1819);
    assert_eq!(wire.state, *b"HY000");
    assert!(!registry.user_exists("weak", "%"));

    // Go resolves account existence and the configured default plugin before
    // password validation. A missing account still reports 1133, and a
    // non-cleartext default plugin bypasses the cleartext policy entirely.
    crate::tests_support::assert_err(
        session.run("SET PASSWORD FOR 'missing'@'%' = '1'"),
        1133,
        "Can't find any matching row in the user table",
    );
    crate::tests_support::assert_err(
        session.run("ALTER USER 'missing'@'%' IDENTIFIED BY '1'"),
        1396,
        "Operation ALTER USER failed for 'missing'@'%'",
    );
    session
        .run("ALTER USER IF EXISTS 'missing'@'%' IDENTIFIED BY '1'")
        .unwrap();
    session
        .run("SET GLOBAL default_authentication_plugin = 'authentication_ldap_simple'")
        .unwrap();
    session.run("CREATE USER 'ldap-default'@'%'").unwrap();
    assert_eq!(
        registry.plugin("ldap-default", "%").as_deref(),
        Some(tidb_mysql::consts::AuthLDAPSimple)
    );
    session
        .run("SET GLOBAL default_authentication_plugin = 'mysql_native_password'")
        .unwrap();

    session
        .run(
            "CREATE USER 'sha2-policy'@'%' IDENTIFIED WITH 'caching_sha2_password' BY '!Abc87654321'",
        )
        .unwrap();
    let sha2_before = registry.auth_string("sha2-policy", "%").unwrap();
    crate::tests_support::assert_err(session.run("ALTER USER 'sha2-policy'@'%' IDENTIFIED BY '1234'"), 1819, "Your password does not satisfy the current policy requirements (Require Password Length: 8)");
    assert_eq!(
        registry.auth_string("sha2-policy", "%").as_deref(),
        Some(sha2_before.as_str())
    );
    session
        .run("ALTER USER 'sha2-policy'@'%' IDENTIFIED BY '!Def87654321'")
        .unwrap();
    assert_eq!(
        registry.plugin("sha2-policy", "%").as_deref(),
        Some(tidb_mysql::consts::AuthCachingSha2Password)
    );
    assert!(registry
        .auth_string("sha2-policy", "%")
        .is_some_and(|value| value.starts_with("$A$00A$")));

    session
        .run("CREATE USER 'operator'@'%' IDENTIFIED BY '!Abc87654321'")
        .unwrap();
    let original = registry.auth_string("operator", "%").unwrap();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("operator", "127.0.0.1", "operator", "%"));

    crate::tests_support::assert_err(session.run("ALTER USER CURRENT_USER() IDENTIFIED BY '1234'"), 1819, "Your password does not satisfy the current policy requirements (Require Password Length: 8)");
    assert_eq!(
        registry.auth_string("operator", "%").as_deref(),
        Some(original.as_str())
    );
    crate::tests_support::assert_err(session.run("SET PASSWORD = '1234'"), 1819, "Your password does not satisfy the current policy requirements (Require Password Length: 8)");
    assert_eq!(
        registry.auth_string("operator", "%").as_deref(),
        Some(original.as_str())
    );

    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT VALIDATE_PASSWORD_STRENGTH('operator123')"
        )
        .as_deref(),
        Some("0")
    );
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT VALIDATE_PASSWORD_STRENGTH('!Abc12345678')"
        )
        .as_deref(),
        Some("75")
    );
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT VALIDATE_PASSWORD_STRENGTH('!Abc87654321')"
        )
        .as_deref(),
        Some("100")
    );
}

/// Go's `builtinValidatePasswordStrengthSig`: `evalInt` scores a password
/// under four characters 0 before reading the globals, while `vecEvalInt`
/// has no such shortcut and scores it by the policies (captured from Go; NULL renders as NULL here:
/// a column of 'abc', 'abcd', NULL scores 25, 25, NULL; the constant 'abc'
/// scores 0).
#[test]
fn validate_password_strength_short_password_row_and_vectorized() {
    let mut session = session_with_privileges();
    session.run("SET GLOBAL validate_password.enable = ON").unwrap();
    session.run("CREATE TABLE test.pw (a VARCHAR(10))").unwrap();
    session.run("INSERT INTO test.pw VALUES ('abc'), ('abcd'), (NULL)").unwrap();
    let mut rows = row_text(session.run("SELECT a, VALIDATE_PASSWORD_STRENGTH(a) FROM test.pw"));
    rows.sort();
    assert_eq!(rows, vec![vec!["NULL", "NULL"], vec!["abc", "25"], vec!["abcd", "25"]]);
    assert_eq!(scalar_text(&mut session, "SELECT VALIDATE_PASSWORD_STRENGTH('abc')").as_deref(), Some("0"));
}

/// `FAILED_LOGIN_ATTEMPTS` / `PASSWORD_LOCK_TIME` storage, exactly as Go's
/// `mysql.user.user_attributes -> '$.Password_locking'` holds it.
///
/// Every expectation is one row of Go's own `TestFailedLoginTrackingBasic`
/// (`pkg/executor/test/passwordtest/password_management_test.go`), read back
/// through this tier's `password_locking` accessor rather than through JSON.
#[test]
fn password_locking_options_store_gos_values_and_merge_on_alter() {
    let mut session = session_with_privileges();
    let registry = session.privileges.clone().unwrap();
    let locking = |user: &str| registry.password_locking(user, "localhost");

    for (sql, user, attempts, lock_days) in [
        (
            "CREATE USER 'u1'@'localhost' FAILED_LOGIN_ATTEMPTS 3 PASSWORD_LOCK_TIME 3",
            "u1",
            3,
            3,
        ),
        (
            "CREATE USER 'u2'@'localhost' FAILED_LOGIN_ATTEMPTS 3 PASSWORD_LOCK_TIME UNBOUNDED",
            "u2",
            3,
            -1,
        ),
        (
            "CREATE USER 'u3'@'localhost' FAILED_LOGIN_ATTEMPTS 3",
            "u3",
            3,
            0,
        ),
        (
            "CREATE USER 'u4'@'localhost' PASSWORD_LOCK_TIME 3",
            "u4",
            0,
            3,
        ),
        (
            "CREATE USER 'u5'@'localhost' PASSWORD_LOCK_TIME UNBOUNDED",
            "u5",
            0,
            -1,
        ),
    ] {
        session.run(sql).unwrap();
        let stored = locking(user).unwrap_or_else(|| panic!("{sql}"));
        assert_eq!(stored.failed_login_attempts, attempts, "{sql}");
        assert_eq!(stored.password_lock_time_days, lock_days, "{sql}");
        assert_eq!(stored.failed_login_count, 0, "{sql}");
    }

    // ALTER merges over the CURRENT values: an option the statement did not
    // write keeps what the account already had (Go's
    // `readPasswordLockingInfo` + `alterUserFailedLoginJSON`).
    for (sql, user, attempts, lock_days) in [
        (
            "ALTER USER 'u3'@'localhost' PASSWORD_LOCK_TIME 6",
            "u3",
            3,
            6,
        ),
        (
            "ALTER USER 'u4'@'localhost' FAILED_LOGIN_ATTEMPTS 4",
            "u4",
            4,
            3,
        ),
        (
            "ALTER USER 'u5'@'localhost' ACCOUNT UNLOCK FAILED_LOGIN_ATTEMPTS 3 PASSWORD_LOCK_TIME 6",
            "u5",
            3,
            6,
        ),
    ] {
        session.run(sql).unwrap();
        let stored = locking(user).unwrap_or_else(|| panic!("{sql}"));
        assert_eq!(stored.failed_login_attempts, attempts, "{sql}");
        assert_eq!(stored.password_lock_time_days, lock_days, "{sql}");
    }

    // Captured: zeroing BOTH options drops the whole `Password_locking`
    // object (`user_attributes` reads NULL), and writing one of them back
    // brings the object back with the other at 0.
    session
        .run("ALTER USER 'u4'@'localhost' PASSWORD_LOCK_TIME 0 FAILED_LOGIN_ATTEMPTS 0")
        .unwrap();
    assert_eq!(locking("u4"), None);
    session
        .run("ALTER USER 'u4'@'localhost' ACCOUNT UNLOCK")
        .unwrap();
    assert_eq!(locking("u4"), None);
    session
        .run("ALTER USER 'u4'@'localhost' PASSWORD_LOCK_TIME 6")
        .unwrap();
    let stored = locking("u4").expect("Password_locking is back");
    assert_eq!(stored.failed_login_attempts, 0);
    assert_eq!(stored.password_lock_time_days, 6);
}

/// `SHOW CREATE USER`'s two new clause families, byte for byte against Go's
/// captured lines.
#[test]
fn show_create_user_prints_the_lockout_and_expiry_clauses() {
    let mut session = session_with_privileges();
    let show = |session: &mut Session, user: &str| {
        row_text(session.run(&format!("SHOW CREATE USER {user}")))[0][0].clone()
    };
    let head = "IDENTIFIED WITH 'mysql_native_password' AS '' REQUIRE NONE";
    let tail = "PASSWORD HISTORY DEFAULT PASSWORD REUSE INTERVAL DEFAULT";

    for (sql, user, line) in [
        (
            "CREATE USER e1 PASSWORD EXPIRE",
            "e1",
            format!("CREATE USER `e1`@`%` {head} PASSWORD EXPIRE ACCOUNT UNLOCK {tail}"),
        ),
        (
            "CREATE USER e2 PASSWORD EXPIRE DEFAULT",
            "e2",
            format!("CREATE USER `e2`@`%` {head} PASSWORD EXPIRE DEFAULT ACCOUNT UNLOCK {tail}"),
        ),
        (
            "CREATE USER e3 PASSWORD EXPIRE NEVER",
            "e3",
            format!("CREATE USER `e3`@`%` {head} PASSWORD EXPIRE NEVER ACCOUNT UNLOCK {tail}"),
        ),
        (
            "CREATE USER e4 PASSWORD EXPIRE INTERVAL 7 DAY",
            "e4",
            format!(
                "CREATE USER `e4`@`%` {head} PASSWORD EXPIRE INTERVAL 7 DAY ACCOUNT UNLOCK {tail}"
            ),
        ),
        (
            "CREATE USER e5",
            "e5",
            format!("CREATE USER `e5`@`%` {head} PASSWORD EXPIRE DEFAULT ACCOUNT UNLOCK {tail}"),
        ),
        (
            "CREATE USER e6 PASSWORD EXPIRE INTERVAL 5 DAY FAILED_LOGIN_ATTEMPTS 2 PASSWORD_LOCK_TIME 3",
            "e6",
            format!(
                "CREATE USER `e6`@`%` {head} PASSWORD EXPIRE INTERVAL 5 DAY ACCOUNT UNLOCK {tail} \
                 FAILED_LOGIN_ATTEMPTS 2 PASSWORD_LOCK_TIME 3"
            ),
        ),
        (
            "CREATE USER e7 FAILED_LOGIN_ATTEMPTS 3 PASSWORD_LOCK_TIME UNBOUNDED",
            "e7",
            format!(
                "CREATE USER `e7`@`%` {head} PASSWORD EXPIRE DEFAULT ACCOUNT UNLOCK {tail} \
                 FAILED_LOGIN_ATTEMPTS 3 PASSWORD_LOCK_TIME UNBOUNDED"
            ),
        ),
    ] {
        session.run(sql).unwrap();
        assert_eq!(show(&mut session, user), line, "{sql}");
    }

    // ALTER walks e5 through the whole family, and storing a password clears
    // the expired flag (all captured).
    for (sql, line) in [
        (
            "ALTER USER e5 PASSWORD EXPIRE INTERVAL 3 DAY",
            format!(
                "CREATE USER `e5`@`%` {head} PASSWORD EXPIRE INTERVAL 3 DAY ACCOUNT UNLOCK {tail}"
            ),
        ),
        (
            "ALTER USER e5 PASSWORD EXPIRE NEVER",
            format!("CREATE USER `e5`@`%` {head} PASSWORD EXPIRE NEVER ACCOUNT UNLOCK {tail}"),
        ),
        (
            "ALTER USER e5 PASSWORD EXPIRE DEFAULT",
            format!("CREATE USER `e5`@`%` {head} PASSWORD EXPIRE DEFAULT ACCOUNT UNLOCK {tail}"),
        ),
        (
            "ALTER USER e5 PASSWORD EXPIRE",
            format!("CREATE USER `e5`@`%` {head} PASSWORD EXPIRE ACCOUNT UNLOCK {tail}"),
        ),
    ] {
        session.run(sql).unwrap();
        assert_eq!(show(&mut session, "e5"), line, "{sql}");
    }
    session.run("ALTER USER e5 IDENTIFIED BY 'pw2'").unwrap();
    let line = show(&mut session, "e5");
    assert!(
        line.contains("PASSWORD EXPIRE DEFAULT ACCOUNT UNLOCK"),
        "storing a password unexpires it: {line}"
    );

    // A ROLE is Go's `Password_expired='Y'` row, so it prints the bare
    // clause -- the divergence this tier used to carry.
    session.run("CREATE ROLE r1").unwrap();
    assert_eq!(
        show(&mut session, "r1"),
        format!("CREATE USER `r1`@`%` {head} PASSWORD EXPIRE ACCOUNT LOCK {tail}")
    );
}

/// Go rejects `PASSWORD EXPIRE INTERVAL n DAY` outside `1 ..= 65535` with
/// `ErrWrongValue2("DAY", n)` (1525) before writing any row.
#[test]
fn password_expire_interval_out_of_range_is_rejected_and_creates_nothing() {
    let mut session = session_with_privileges();
    crate::tests_support::assert_err(
        session.run("CREATE USER bad PASSWORD EXPIRE INTERVAL 0 DAY"),
        1525,
        "Incorrect DAY value: '0'",
    );
    assert!(!session.privileges.clone().unwrap().user_exists("bad", "%"));
}

/// Go's `TiDBContext.checkSandBoxMode`: a session admitted with an expired
/// password may run `SET PASSWORD` and `ALTER USER` and nothing else, and the
/// statement that stores a new password lets it out again.
#[test]
fn a_sandboxed_session_may_only_fix_its_own_password() {
    let mut session = session_with_privileges();
    session
        .run("CREATE USER sandboxed IDENTIFIED BY 'old'")
        .unwrap();
    let registry = session.privileges.clone().unwrap();

    let mut sandbox = session_as(&registry, session.catalog.clone(), "sandboxed", "%");
    sandbox.enable_sandbox_mode();
    assert!(sandbox.in_sandbox_mode());
    for sql in ["SELECT 1", "SHOW DATABASES", "BEGIN", "SET @x = 1"] {
        assert!(
            sandbox.run(sql).is_err_and(
                |error| error.equal(&tidb_exeerrors::ERR_MUST_CHANGE_PASSWORD)
            ),
            "{sql} must be gated"
        );
    }
    // A syntax error is still a syntax error: Go gates the PARSED statement,
    // so parsing fails first.
    crate::tests_support::assert_err(sandbox.run("SELECT FROM WHERE"), 1064, "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 11 near \"FROM WHERE\" ");

    sandbox.run("SET PASSWORD = 'fixed'").unwrap();
    assert!(!sandbox.in_sandbox_mode());
    sandbox.run("SELECT 1").unwrap();
    assert_eq!(
        registry.auth_string("sandboxed", "%"),
        Some(tidb_privilege::encode_password("fixed"))
    );

    // `ALTER USER ... IDENTIFIED BY` is the other way out.
    let mut sandbox = session_as(&registry, session.catalog.clone(), "sandboxed", "%");
    sandbox.enable_sandbox_mode();
    crate::tests_support::assert_err(
        sandbox.run("SELECT 1"),
        1820,
        "You must reset your password using ALTER USER statement before executing this statement",
    );
    sandbox
        .run("ALTER USER CURRENT_USER() IDENTIFIED BY 'again'")
        .unwrap();
    assert!(!sandbox.in_sandbox_mode());
    sandbox.run("SELECT 1").unwrap();
}

/// Go `SimpleExec.checkSandboxMode` and `executeSetPwd`: a sandboxed account
/// that may alter users stays in the sandbox unless it changes its own
/// password, and Go's `USER()` form never leaves it.
#[test]
fn a_sandboxed_administrator_stays_until_its_own_password_changes() {
    let mut session = session_with_privileges();
    session.run("CREATE USER adm IDENTIFIED BY 'old'").unwrap();
    session.run("GRANT ALL ON *.* TO adm").unwrap();
    session.run("CREATE USER oth IDENTIFIED BY 'other'").unwrap();
    let registry = session.privileges.clone().unwrap();
    let mut sandbox = session_as(&registry, session.catalog.clone(), "adm", "%");
    sandbox.enable_sandbox_mode();
    for sql in [
        "SET PASSWORD FOR oth = 'x'",
        "ALTER USER oth IDENTIFIED BY 'x'",
        "ALTER USER oth COMMENT 'x'",
        "ALTER USER adm COMMENT 'x'",
        "ALTER USER USER() IDENTIFIED BY 'x'",
    ] {
        crate::tests_support::assert_err(
            sandbox.run(sql),
            1820,
            "You must reset your password using ALTER USER statement before executing this statement",
        );
        assert!(sandbox.in_sandbox_mode(), "{sql}");
    }
    assert_eq!(registry.auth_string("oth", "%"), Some(tidb_privilege::encode_password("other")));
    // The own account among others is enough, as in Go.
    sandbox.run("ALTER USER oth IDENTIFIED BY 'y', adm IDENTIFIED BY 'new'").unwrap();
    assert!(!sandbox.in_sandbox_mode());
    sandbox.run("SELECT 1").unwrap();
}

/// The account's `mysql.password_history` rows, as Go's tests count them.
fn history_count(session: &mut Session, user: &str, host: &str) -> usize {
    row_text(session.run(&format!(
        "SELECT count(*) FROM mysql.password_history WHERE User = '{user}' AND Host = '{host}'"
    )))[0][0]
        .parse()
        .expect("a count")
}

#[test]
fn password_history_checks_native_and_salted_credentials_before_publication() {
    for plugin in [
        "mysql_native_password",
        "caching_sha2_password",
        "tidb_sm3_password",
    ] {
        let mut session = session_with_privileges();
        let registry = session.privileges.clone().unwrap();
        session
            .run(&format!(
                "CREATE USER history_user IDENTIFIED WITH '{plugin}' BY 'first' PASSWORD HISTORY 3"
            ))
            .unwrap();
        session
            .run("ALTER USER history_user IDENTIFIED BY 'second'")
            .unwrap();
        let before = tidb_privilege::load::cluster_image_from_registry(&registry);
        for sql in [
            "ALTER USER history_user IDENTIFIED BY 'first'",
            "SET PASSWORD FOR history_user = 'first'",
        ] {
            let error = session.run(sql).unwrap_err().to_mysql_error();
            assert_eq!(error.code, 3638, "{plugin}: {sql}");
            assert_eq!(error.message, "Cannot use these credentials for 'history_user@%' because they contradict the password history policy.");
            assert_eq!(tidb_privilege::load::cluster_image_from_registry(&registry), before);
        }
        session.run("SET PASSWORD FOR history_user = ''").unwrap();
        // Go checks the encoded string: salted plugins encode empty plaintext
        // as a nonempty hash, while native encodes it as an empty credential.
        let expected = if plugin == "mysql_native_password" {
            2
        } else {
            3
        };
        assert_eq!(
            history_count(&mut session, "history_user", "%"),
            expected
        );
        session
            .run("RENAME USER history_user TO renamed_history")
            .unwrap();
        assert_eq!(history_count(&mut session, "history_user", "%"), 0);
        assert_eq!(
            history_count(&mut session, "renamed_history", "%"),
            expected
        );
        assert_eq!(
            session
                .run("SET PASSWORD FOR renamed_history = 'first'")
                .unwrap_err()
                .to_mysql_error()
                .code,
            3638
        );
        session.run("DROP USER renamed_history").unwrap();
        assert_eq!(history_count(&mut session, "renamed_history", "%"), 0);
    }
}

#[test]
fn password_history_uses_live_defaults_last_options_and_plugin_changes() {
    let mut session = session_with_privileges();
    let registry = session.privileges.clone().unwrap();
    session.run("SET GLOBAL password_history = 2").unwrap();
    session
        .run("CREATE USER history_default IDENTIFIED BY 'first'")
        .unwrap();
    assert_eq!(
        registry.password_reuse_policy("history_default", "%"),
        (None, None)
    );
    assert_eq!(
        history_count(&mut session, "history_default", "%"),
        1
    );
    session
        .run("ALTER USER history_default IDENTIFIED BY 'second'")
        .unwrap();
    assert_eq!(
        session
            .run("SET PASSWORD FOR history_default = 'first'")
            .unwrap_err()
            .to_mysql_error()
            .code,
        3638
    );
    session.run("ALTER USER history_default IDENTIFIED BY 'first' PASSWORD HISTORY 0 PASSWORD REUSE INTERVAL 0 DAY").unwrap();
    assert_eq!(history_count(&mut session, "history_default", "%"), 0);
    session.run("ALTER USER history_default PASSWORD HISTORY 5 PASSWORD HISTORY DEFAULT PASSWORD REUSE INTERVAL 7 DAY PASSWORD REUSE INTERVAL DEFAULT").unwrap();
    assert_eq!(
        registry.password_reuse_policy("history_default", "%"),
        (None, None)
    );
    session.run("SET GLOBAL password_history = 0").unwrap();
    session
        .run("SET PASSWORD FOR history_default = 'first'")
        .unwrap();
    assert_eq!(history_count(&mut session, "history_default", "%"), 0);
    session
        .run("ALTER USER history_default PASSWORD HISTORY 65536 PASSWORD REUSE INTERVAL 65536 DAY")
        .unwrap();
    assert_eq!(
        registry.password_reuse_policy("history_default", "%"),
        (Some(65535), Some(65535))
    );
    let shown = row_text(session.run("SHOW CREATE USER history_default"))[0][0].clone();
    assert!(shown.contains("PASSWORD HISTORY 65535 PASSWORD REUSE INTERVAL 65535 DAY"));
    session
        .run("ALTER USER history_default IDENTIFIED WITH caching_sha2_password BY 'first'")
        .unwrap();
    assert_eq!(
        history_count(&mut session, "history_default", "%"),
        1
    );
    session
        .run("ALTER USER history_default IDENTIFIED WITH authentication_ldap_simple")
        .unwrap();
    assert_eq!(history_count(&mut session, "history_default", "%"), 0);
    // Go CREATE stores nonempty LDAP credentials; ALTER's reuse owner exempts LDAP.
    session.run("CREATE USER history_ldap IDENTIFIED WITH authentication_ldap_simple AS 'directory-user' PASSWORD HISTORY 3").unwrap();
    assert_eq!(
        history_count(&mut session, "history_ldap", "%"),
        1
    );
    session.run("ALTER USER history_ldap IDENTIFIED WITH authentication_ldap_simple AS 'other-directory-user'").unwrap();
    assert_eq!(
        history_count(&mut session, "history_ldap", "%"),
        1
    );
}

/// Go `checkPasswordReusePolicy` reads `mysql.password_history` on every
/// statement, so the stored rows are what it checks -- captured in
/// `executor/password_management`: after `UPDATE mysql.password_history SET
/// Password_timestamp = date_sub(...)` ages every row past the one-day reuse
/// interval, the old password is accepted and the table keeps only the new
/// row. The check read the registry's own copy, which the UPDATE never
/// reached, and refused it.
#[test]
fn password_history_checks_the_stored_rows() {
    let privs = tidb_privilege::PrivilegeRegistry::default();
    let mut session = bootstrap_session(&privs);
    session
        .run("set global password_reuse_interval = 1")
        .unwrap();
    session
        .run("CREATE USER history_stored IDENTIFIED BY 'test'")
        .unwrap();
    for password in ["test1", "test2", "test3"] {
        session
            .run(&format!(
                "ALTER USER history_stored IDENTIFIED BY '{password}'"
            ))
            .unwrap();
    }
    let count = |session: &mut Session| {
        row_text(
            session
                .run("SELECT count(*) FROM mysql.password_history WHERE user = 'history_stored'"),
        )
    };
    assert_eq!(count(&mut session), [["4"]]);
    assert_eq!(
        session
            .run("ALTER USER history_stored IDENTIFIED BY 'test'")
            .unwrap_err()
            .to_mysql_error()
            .code,
        3638
    );
    session
        .run(
            "update mysql.password_history set Password_timestamp = \
             date_sub(Password_timestamp, interval '1 0:0:1' DAY_SECOND)",
        )
        .unwrap();
    session
        .run("ALTER USER history_stored IDENTIFIED BY 'test'")
        .unwrap();
    assert_eq!(count(&mut session), [["1"]]);
    session
        .run("set global password_reuse_interval = 0")
        .unwrap();
}
