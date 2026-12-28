// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

use super::*;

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

#[test]
fn a_refused_reset_keeps_the_old_session_registered() {
    let (mut wire, factory, worker) = serve_low_priv(vec![account("low_priv", NATIVE, "")]);
    *factory.shared.refuse_open.lock().unwrap() = true;
    write_packet(&mut wire.client, 0, &[0x1f]); // COM_RESET_CONNECTION
    let refused = wire.read(1);
    assert_eq!(refused[0], 0xff);
    assert!(String::from_utf8_lossy(&refused).ends_with("session refused"));
    assert!(factory.shared.closed.lock().unwrap().is_empty());
    write_packet(&mut wire.client, 0, b"\x03use second");
    assert_eq!(wire.read(1)[0], 0);
    assert_eq!(factory.shared.log.lock().unwrap().last().unwrap(), "session 1 on second");
    *factory.shared.refuse_open.lock().unwrap() = false;
    write_packet(&mut wire.client, 0, &[0x1f]);
    assert_eq!(wire.read(1)[0], 0);
    assert_eq!(*factory.shared.closed.lock().unwrap(), [1]);
    quit(wire, worker);
}
