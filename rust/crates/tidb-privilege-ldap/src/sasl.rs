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

//! Go `sasl.go`.

use std::sync::{LazyLock, PoisonError};
use tidb_goruntime::sync::Mutex;

use crate::dn::{Dn, parse_dn};
use crate::ldap_common::LdapAuthImpl;
use crate::ldap_conn::LDAP_RESULT_SUCCESS;

/// Go `ldapSASLAuthImpl`.
#[derive(Default)]
pub struct LdapSaslAuthImpl {
    inner: LdapAuthImpl,
    sasl_auth_method: Mutex<String>,
}

impl std::ops::Deref for LdapSaslAuthImpl {
    type Target = LdapAuthImpl;

    fn deref(&self) -> &LdapAuthImpl {
        &self.inner
    }
}

impl LdapSaslAuthImpl {
    /// Go `AuthLDAPSASL`: authenticates the user through LDAP SASL, relaying
    /// each server challenge to the client and its answer back.
    ///
    /// # Errors
    ///
    /// The user search, the connection, a bind step or the client exchange
    /// failed, or the server authenticated another user than `dn`'s.
    pub fn auth_ldap_sasl(
        &self,
        user_name: &str,
        dn: &str,
        client_cred: &[u8],
        auth_conn: &mut dyn tidb_privilege_conn::AuthConn,
    ) -> Result<(), String> {
        // The configuration is read-locked only while the DN and the
        // connection are resolved: the exchange below waits on the client,
        // which may never answer.
        let (resolved_dn, expected_dn, sasl_auth_method, pool, mut ldap_conn) = {
            let state = self.inner.read();
            let sasl_auth_method = self.get_sasl_auth_method();
            let pool = state.ldap_connection_pool();
            let resolved_dn = if dn.is_empty() {
                state.search_user(user_name)?
            } else {
                state.canonicalize_dn(user_name, dn)
            };
            let expected_dn = parse_dn(&resolved_dn)
                .ok()
                .filter(|dn| !dn.rdns.is_empty())
                .ok_or("invalid LDAP DN")?;
            let ldap_conn = state
                .get_connection()
                .map_err(|error| format!("create LDAP connection: {error}"))?;
            (resolved_dn, expected_dn, sasl_auth_method, pool?, ldap_conn)
        };
        let result = (|| {
            let write_cred = |auth_conn: &mut dyn tidb_privilege_conn::AuthConn, server_cred: &[u8]| {
                auth_conn.write_auth_more_data(server_cred)?;
                auth_conn.flush()
            };
            let mut cred = client_cred.to_vec();
            loop {
                let (result_code, server_cred) = ldap_conn
                    .server_bind_step(&cred, &resolved_dn, &sasl_auth_method)
                    .map_err(|error| error.to_string())?;
                // `LDAP_SUCCESS`: verify the bound identity before the final
                // token is sent.
                if result_code == LDAP_RESULT_SUCCESS {
                    let authz_id = ldap_conn
                        .who_am_i()
                        .map_err(|error| format!("verify LDAP SASL identity: {error}"))?;
                    verify_bound_identity(&authz_id, &expected_dn)?;
                    return write_cred(auth_conn, &server_cred);
                }
                write_cred(auth_conn, &server_cred)?;
                cred = auth_conn.read_packet()?;
            }
        })();
        // A connection whose exchange failed is closed: the server may hold
        // another identity or an unfinished bind for it.
        pool.put(result.is_ok().then_some(ldap_conn));
        result
    }

    /// Go `SetSASLAuthMethod`.
    pub fn set_sasl_auth_method(&self, sasl_auth_method: &str) {
        *self
            .sasl_auth_method
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = sasl_auth_method.to_owned();
    }

    /// Go `GetSASLAuthMethod`.
    pub fn get_sasl_auth_method(&self) -> String {
        self.sasl_auth_method
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Go `verifyBoundIdentity`: the server authenticated `expected_dn`. Only the
/// `dn:` authorization IDs of OpenLDAP are understood.
fn verify_bound_identity(authz_id: &[u8], expected_dn: &Dn) -> Result<(), String> {
    let authz_id = tidb_goruntime::go_utf8_text(authz_id);
    let authz_id = authz_id.trim_start_matches([' ', '\t', '\r', '\n']);
    if authz_id.trim().is_empty() {
        return Err("empty LDAP SASL identity".to_owned());
    }
    let raw_dn = authz_id
        .split_at_checked(3)
        .filter(|(prefix, _)| prefix.eq_ignore_ascii_case("dn:"))
        .map(|(_, raw_dn)| raw_dn)
        .ok_or("unsupported LDAP SASL identity format")?;
    if raw_dn.trim().is_empty() {
        return Err("empty LDAP SASL identity".to_owned());
    }
    let bound_dn = parse_dn(raw_dn)
        .ok()
        .filter(|dn| !dn.rdns.is_empty())
        .ok_or("invalid LDAP SASL identity")?;
    if !bound_dn.equal_fold(expected_dn) {
        return Err("LDAP SASL identity mismatch".to_owned());
    }
    Ok(())
}

/// Go `LDAPSASLAuthImpl`: authentication with LDAP SASL.
pub static LDAP_SASL_AUTH_IMPL: LazyLock<LdapSaslAuthImpl> =
    LazyLock::new(LdapSaslAuthImpl::default);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consts::{SASL_AUTH_METHOD_GSSAPI, SASL_AUTH_METHOD_SCRAM_SHA256};
    use crate::ldap_conn::ber;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::Arc;

    /// Go `mockAuthConn`.
    #[derive(Default)]
    struct MockAuthConn {
        packets: std::collections::VecDeque<Vec<u8>>,
        written: Vec<String>,
        flush_count: usize,
    }

    impl tidb_privilege_conn::AuthConn for MockAuthConn {
        fn write_auth_more_data(&mut self, data: &[u8]) -> Result<(), String> {
            self.written.push(String::from_utf8(data.to_vec()).unwrap());
            Ok(())
        }
        fn read_packet(&mut self) -> Result<Vec<u8>, String> {
            self.packets.pop_front().ok_or_else(|| "unexpected ReadPacket call".to_owned())
        }
        fn flush(&mut self) -> Result<(), String> {
            self.flush_count += 1;
            Ok(())
        }
    }

    /// Go `mockLDAPConfig`: the answers of one LDAP server.
    #[derive(Clone)]
    struct MockLdapConfig {
        method: &'static str,
        search_dn: &'static str,
        /// Go `mockBindStep`: the result code and the credentials.
        steps: &'static [(i64, Option<&'static str>)],
        who_am_i_result_code: i64,
        who_am_i_authz_id: Option<&'static str>,
    }

    const TWO_STEP: &[(i64, Option<&str>)] = &[(14, Some("challenge-1")), (0, Some("final-token"))];

    impl MockLdapConfig {
        fn new(method: &'static str, who_am_i_authz_id: Option<&'static str>) -> Self {
            Self { method, search_dn: "", steps: TWO_STEP, who_am_i_result_code: 0, who_am_i_authz_id }
        }
    }

    /// What the mock server saw.
    #[derive(Clone, Debug, PartialEq, Eq)]
    enum Seen {
        Connected,
        Closed,
        Simple(String),
        Sasl { dn: String, method: String, cred: String },
        WhoAmI,
    }

    /// Go `mockLDAPServer`.
    struct MockLdapServer {
        impl_: LdapSaslAuthImpl,
        seen: Arc<std::sync::Mutex<Vec<Seen>>>,
        closed: std::sync::mpsc::Receiver<()>,
    }

    /// The content of the next LDAP message, `None` at the end of `tcp`.
    fn read_message(tcp: &mut TcpStream) -> Option<Vec<u8>> {
        let mut header = [0u8; 2];
        tcp.read_exact(&mut header).ok()?;
        assert!(header[1] < 0x80, "a short message");
        let mut body = vec![0u8; usize::from(header[1])];
        tcp.read_exact(&mut body).ok()?;
        Some(body)
    }

    fn text(packet: &ber::Packet) -> String {
        String::from_utf8(packet.content.clone()).unwrap()
    }

    fn response(id: i64, op: u8, content: &[Vec<u8>]) -> Vec<u8> {
        ber::constructed(
            ber::TAG_SEQUENCE,
            &[
                ber::integer(ber::TAG_INTEGER, id),
                ber::constructed(ber::CLASS_APPLICATION | ber::CONSTRUCTED | op, content),
            ],
        )
    }

    fn result(code: i64, extra: Option<Vec<u8>>) -> Vec<Vec<u8>> {
        let empty = ber::string(ber::TAG_OCTET_STRING, b"");
        [ber::integer(ber::TAG_ENUMERATED, code), empty.clone(), empty].into_iter().chain(extra).collect()
    }

    fn serve(cfg: &MockLdapConfig, tcp: &mut TcpStream, record: &dyn Fn(Seen)) {
        let mut step = 0;
        while let Some(body) = read_message(tcp) {
            let parts = ber::children(&body).unwrap();
            let id = ber::integer_value(&parts[0]);
            let request = ber::children(&parts[1].content).unwrap();
            let answer = match parts[1].tag & ber::TAG_MASK {
                0 if request[2].tag == ber::CLASS_CONTEXT => {
                    record(Seen::Simple(text(&request[1])));
                    response(id, 1, &result(0, None))
                }
                0 => {
                    let sasl = ber::children(&request[2].content).unwrap();
                    record(Seen::Sasl { dn: text(&request[1]), method: text(&sasl[0]), cred: text(&sasl[1]) });
                    let (code, cred) = cfg.steps.get(step).copied().unwrap_or((0, None));
                    step += 1;
                    let cred = cred.map(|cred| ber::string(ber::CLASS_CONTEXT | 7, cred.as_bytes()));
                    response(id, 1, &result(code, cred))
                }
                3 => {
                    let entry = [
                        ber::string(ber::TAG_OCTET_STRING, cfg.search_dn.as_bytes()),
                        ber::constructed(ber::TAG_SEQUENCE, &[]),
                    ];
                    [response(id, 4, &entry), response(id, 5, &result(0, None))].concat()
                }
                23 => {
                    assert_eq!(text(&request[0]), "1.3.6.1.4.1.4203.1.11.3");
                    record(Seen::WhoAmI);
                    let value = cfg
                        .who_am_i_authz_id
                        .map(|authz_id| ber::string(ber::CLASS_CONTEXT | 11, authz_id.as_bytes()));
                    response(id, 24, &result(cfg.who_am_i_result_code, value))
                }
                op => panic!("unexpected mock LDAP op {op}"),
            };
            tcp.write_all(&answer).unwrap();
        }
    }

    /// Go `newMockLDAPServer`: a pool of one connection to it.
    fn new_mock_ldap_server(cfg: MockLdapConfig) -> MockLdapServer {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (on_close, closed) = std::sync::mpsc::channel();
        let impl_ = LdapSaslAuthImpl::default();
        impl_.set_sasl_auth_method(cfg.method);
        impl_.set_ldap_server_host("127.0.0.1");
        impl_.set_ldap_server_port(i64::from(port));
        impl_.set_bind_root_dn("cn=root,dc=example,dc=com");
        impl_.set_bind_root_pw("secret");
        impl_.set_bind_base_dn("dc=example,dc=com");
        impl_.set_search_attr("uid");
        impl_.set_max_capacity(1);
        impl_.set_init_capacity(1);
        let log = Arc::clone(&seen);
        std::thread::spawn(move || {
            for mut tcp in listener.incoming().flatten() {
                let record = |event| log.lock().unwrap().push(event);
                record(Seen::Connected);
                serve(&cfg, &mut tcp, &record);
                record(Seen::Closed);
                if on_close.send(()).is_err() {
                    return;
                }
            }
        });
        MockLdapServer { impl_, seen, closed }
    }

    impl MockLdapServer {
        fn auth(&self, dn: &str, cred: &str, packets: &[&str]) -> (Result<(), String>, MockAuthConn) {
            let mut conn = MockAuthConn {
                packets: packets.iter().map(|packet| packet.as_bytes().to_vec()).collect(),
                ..MockAuthConn::default()
            };
            (self.impl_.auth_ldap_sasl("alice", dn, cred.as_bytes(), &mut conn), conn)
        }

        fn count(&self, event: &Seen) -> usize {
            self.seen.lock().unwrap().iter().filter(|seen| *seen == event).count()
        }

        /// The connection went back to the pool: the next use takes it.
        fn assert_reused_connection(&self) {
            drop(self.impl_.read().get_connection().unwrap());
            assert_eq!(self.count(&Seen::Connected), 1);
        }

        /// Go `assertDiscardedConnection`: the connection was closed, and
        /// the next use of its slot makes another.
        fn assert_discarded_connection(&self) {
            self.closed.recv_timeout(std::time::Duration::from_secs(5)).expect("the connection is closed");
            drop(self.impl_.read().get_connection().unwrap());
            assert_eq!(self.count(&Seen::Connected), 2);
        }
    }

    const ALICE: &str = "uid=alice,ou=people,dc=example,dc=com";

    /// Go `TestLDAPBindSteps`: "scram_sha256_match", with what the server
    /// saw.
    #[test]
    fn test_ldap_bind_steps_scram_sha256_match() {
        let srv = new_mock_ldap_server(MockLdapConfig::new(
            SASL_AUTH_METHOD_SCRAM_SHA256,
            Some("dn:uid=alice,ou=people,dc=example,dc=com"),
        ));
        let (result, conn) = srv.auth("+ou=people,dc=example,dc=com", "n,,n=alice,r=clientnonce", &["client-final"]);
        result.unwrap();
        assert_eq!(conn.written, ["challenge-1", "final-token"]);
        assert_eq!(conn.flush_count, 2);
        let sasl = |cred: &str| Seen::Sasl {
            dn: ALICE.to_owned(),
            method: SASL_AUTH_METHOD_SCRAM_SHA256.to_owned(),
            cred: cred.to_owned(),
        };
        assert_eq!(
            *srv.seen.lock().unwrap(),
            [
                Seen::Connected,
                Seen::Simple("cn=root,dc=example,dc=com".to_owned()),
                sasl("n,,n=alice,r=clientnonce"),
                sasl("client-final"),
                Seen::WhoAmI,
            ]
        );
        srv.assert_reused_connection();
    }

    /// Go `TestLDAPBindSteps`: "scram_sha256_dn_mismatch".
    #[test]
    fn test_ldap_bind_steps_scram_sha256_dn_mismatch() {
        let srv = new_mock_ldap_server(MockLdapConfig::new(
            SASL_AUTH_METHOD_SCRAM_SHA256,
            Some("dn:uid=bob,ou=people,dc=example,dc=com"),
        ));
        let (result, conn) = srv.auth("+ou=people,dc=example,dc=com", "n,a=bob,n=bob,r=clientnonce", &["client-final"]);
        assert_eq!(result.unwrap_err(), "LDAP SASL identity mismatch");
        assert_eq!(conn.written, ["challenge-1"]);
        assert_eq!(srv.count(&Seen::WhoAmI), 1);
        srv.assert_discarded_connection();
    }

    /// Go `TestLDAPBindSteps`: "bind_step_error_discards_conn".
    #[test]
    fn test_ldap_bind_steps_bind_step_error_discards_conn() {
        let srv = new_mock_ldap_server(MockLdapConfig {
            steps: &[(14, Some("challenge-1")), (49, None)],
            ..MockLdapConfig::new(SASL_AUTH_METHOD_SCRAM_SHA256, None)
        });
        let (result, conn) = srv.auth("+ou=people,dc=example,dc=com", "n,,n=alice,r=clientnonce", &["client-final"]);
        result.unwrap_err();
        assert_eq!(conn.written, ["challenge-1"]);
        assert_eq!(srv.count(&Seen::WhoAmI), 0);
        srv.assert_discarded_connection();
    }

    /// Go `TestLDAPBindSteps`: "read_packet_error_discards_conn".
    #[test]
    fn test_ldap_bind_steps_read_packet_error_discards_conn() {
        let srv = new_mock_ldap_server(MockLdapConfig::new(SASL_AUTH_METHOD_GSSAPI, None));
        let (result, conn) = srv.auth(ALICE, "gss-step-1", &[]);
        assert_eq!(result.unwrap_err(), "unexpected ReadPacket call");
        assert_eq!(conn.written, ["challenge-1"]);
        assert_eq!(srv.count(&Seen::WhoAmI), 0);
        srv.assert_discarded_connection();
    }

    /// Go `TestLDAPBindSteps`: "gssapi_dn_canonical_match" and
    /// "openldap_cn_auth_match".
    #[test]
    fn test_ldap_bind_steps_dn_match() {
        for (method, dn, authz_id) in [
            // case_and_spacing
            (SASL_AUTH_METHOD_GSSAPI, ALICE, "  DN: UID = Alice , OU = People , DC = Example , DC = Com  "),
            // multi_valued_rdn_order
            (
                SASL_AUTH_METHOD_GSSAPI,
                "cn=alice+uid=alice,dc=example,dc=com",
                "dn:uid=alice+cn=alice,dc=example,dc=com",
            ),
            // escaped_trailing_space
            (SASL_AUTH_METHOD_GSSAPI, r"uid=alice,ou=People\ ", r"dn:uid=alice,ou=People\ "),
            // plus_cn_auth_scram
            (SASL_AUTH_METHOD_SCRAM_SHA256, "+cn=scram-sha-256,cn=auth", "dn:uid=alice,cn=scram-sha-256,cn=auth"),
            // plus_cn_auth_gssapi_realm
            (
                SASL_AUTH_METHOD_GSSAPI,
                "+cn=example.com,cn=gssapi,cn=auth",
                "dn:uid=alice,cn=example.com,cn=gssapi,cn=auth",
            ),
            // explicit_cn_auth
            (
                SASL_AUTH_METHOD_GSSAPI,
                "uid=alice_ldap,cn=example.com,cn=gssapi,cn=auth",
                "dn:uid=alice_ldap,cn=example.com,cn=gssapi,cn=auth",
            ),
        ] {
            let srv = new_mock_ldap_server(MockLdapConfig::new(method, Some(authz_id)));
            let (result, conn) = srv.auth(dn, "step-1", &["step-2"]);
            assert_eq!(result, Ok(()), "{dn} {authz_id}");
            assert_eq!(conn.written, ["challenge-1", "final-token"], "{dn}");
            assert_eq!(srv.count(&Seen::WhoAmI), 1);
            srv.assert_reused_connection();
        }
    }

    /// Go `TestLDAPBindSteps`: "gssapi_dn_mismatch" and
    /// "openldap_cn_auth_mismatch".
    #[test]
    fn test_ldap_bind_steps_dn_mismatch() {
        for (dn, authz_id) in [
            (ALICE, "dn:uid=bob,ou=people,dc=example,dc=com"),
            // cn_auth_against_ou_dn
            ("+ou=people,dc=example,dc=com", "dn:uid=alice,cn=gssapi,cn=auth"),
            // wrong_realm
            ("+cn=example.com,cn=gssapi,cn=auth", "dn:uid=alice,cn=other.com,cn=gssapi,cn=auth"),
            // wrong_user
            ("+cn=gssapi,cn=auth", "dn:uid=bob,cn=gssapi,cn=auth"),
            // wrong_ou_same_uid
            ("uid=alice,ou=admins,dc=example,dc=com", "dn:uid=alice,ou=contractors,dc=example,dc=com"),
        ] {
            let srv = new_mock_ldap_server(MockLdapConfig::new(SASL_AUTH_METHOD_GSSAPI, Some(authz_id)));
            let (result, conn) = srv.auth(dn, "gss-step-1", &["gss-step-2"]);
            assert_eq!(result.unwrap_err(), "LDAP SASL identity mismatch", "{dn} {authz_id}");
            assert_eq!(conn.written, ["challenge-1"], "{dn}");
            srv.assert_discarded_connection();
        }
    }

    /// Go `TestLDAPBindSteps`: "search_user_dn_match".
    #[test]
    fn test_ldap_bind_steps_search_user_dn_match() {
        let srv = new_mock_ldap_server(MockLdapConfig {
            search_dn: ALICE,
            ..MockLdapConfig::new(SASL_AUTH_METHOD_GSSAPI, Some("dn:uid=alice,ou=people,dc=example,dc=com"))
        });
        let (result, conn) = srv.auth("", "gss-step-1", &["gss-step-2"]);
        result.unwrap();
        assert_eq!(conn.written, ["challenge-1", "final-token"]);
        assert_eq!(srv.count(&Seen::WhoAmI), 1);
    }

    /// Go `TestLDAPBindSteps`: "whoami_empty_and_error".
    #[test]
    fn test_ldap_bind_steps_whoami_empty_and_error() {
        const EMPTY: &str = "empty LDAP SASL identity";
        const UNSUPPORTED: &str = "unsupported LDAP SASL identity format";
        for (code, authz_id, expected) in [
            (0, None, EMPTY),
            (0, Some("   "), EMPTY),
            (0, Some("dn:"), EMPTY),
            (0, Some("u:"), UNSUPPORTED),
            (0, Some(r"u:CORP\alice"), UNSUPPORTED),
            (0, Some(ALICE), UNSUPPORTED),
            (0, Some("dn:alice"), "invalid LDAP SASL identity"),
            (53, None, "verify LDAP SASL identity: LDAP Result Code 53"),
        ] {
            let srv = new_mock_ldap_server(MockLdapConfig {
                who_am_i_result_code: code,
                ..MockLdapConfig::new(SASL_AUTH_METHOD_GSSAPI, authz_id)
            });
            let (result, conn) = srv.auth(ALICE, "gss-step-1", &["gss-step-2"]);
            let error = result.unwrap_err();
            assert!(error.starts_with(expected), "{authz_id:?}: {error}");
            assert_eq!(conn.written, ["challenge-1"], "{authz_id:?}");
            srv.assert_discarded_connection();
        }
    }
}
