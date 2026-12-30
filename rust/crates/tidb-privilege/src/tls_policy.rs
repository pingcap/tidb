// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::BTreeMap;

/// Immutable properties extracted from the verified TLS leaf by the socket owner.
/// This value describes a certificate; it does not itself establish trust.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TlsPeerIdentity {
    /// Go's MySQL/OpenSSL cipher name, from the negotiated cipher identifier.
    pub cipher: String,
    /// Original ASN.1 name order, using Go's supported /key=value names.
    pub issuer: String,
    /// Original ASN.1 name order, using Go's supported /key=value names.
    pub subject: String,
    /// URI, DNS and IP SANs. Policy alternatives are OR within a type, AND across types.
    pub sans: BTreeMap<String, Vec<String>>,
}

/// Go `pkixAttributeTypeNames`: the name attributes TiDB checks, by OID.
const PKIX_ATTRIBUTE_TYPE_NAMES: [(&str, &str); 10] = [
    ("2.5.4.6", "C"),
    ("2.5.4.10", "O"),
    ("2.5.4.11", "OU"),
    ("2.5.4.3", "CN"),
    ("2.5.4.5", "SERIALNUMBER"),
    ("2.5.4.7", "L"),
    ("2.5.4.8", "ST"),
    ("2.5.4.9", "STREET"),
    ("2.5.4.17", "POSTALCODE"),
    ("1.2.840.113549.1.9.1", "emailAddress"),
];

/// Go `util.X509NameOnline`: a name's `(oid, value)` attributes in their
/// ASN.1 order, printed in OpenSSL's `X509_NAME_oneline` form; attributes
/// TiDB does not check are left out, and no supported one prints `""`.
pub fn x509_name_online<'a>(names: impl IntoIterator<Item = (&'a str, &'a str)>) -> String {
    let mut oneline = String::new();
    for (oid, value) in names {
        if let Some((_, name)) = PKIX_ATTRIBUTE_TYPE_NAMES.iter().find(|(known, _)| *known == oid) {
            oneline.push('/');
            oneline.push_str(name);
            oneline.push('=');
            oneline.push_str(value);
        }
    }
    oneline
}

/// Go `util.CheckSupportX509NameOneline`: `oneline` is `X509_NAME_oneline`
/// text naming only attributes TiDB checks.
pub fn check_support_x509_name_oneline(oneline: &str) -> Result<(), String> {
    for entry in oneline.split('/').filter(|entry| !entry.is_empty()) {
        let kvs: Vec<_> = entry.split('=').collect();
        if kvs.len() != 2 {
            return Err(format!("invalid X509_NAME input: {oneline}"));
        }
        if !PKIX_ATTRIBUTE_TYPE_NAMES.iter().any(|(_, name)| *name == kvs[0]) {
            return Err(format!("Unsupport check '{}' in current version TiDB", kvs[0]));
        }
    }
    Ok(())
}

/// Go `util.ParseAndCheckSAN` over a stored policy's `san` text: each SAN type with its
/// alternatives.
pub fn parse_and_check_san(raw: &str) -> Result<BTreeMap<String, Vec<String>>, String> {
    let mut result = BTreeMap::<String, Vec<String>>::new();
    for item in raw.split(',') {
        let (kind, value) = item
            .split_once(':')
            .ok_or_else(|| format!("invalid SAN value {item}"))?;
        let kind = kind.trim().to_uppercase();
        if !matches!(kind.as_str(), "URI" | "DNS" | "IP") {
            return Err(format!(
                "unsupported SAN key {kind}, current only support map[DNS:{{}} IP:{{}} URI:{{}}]"
            ));
        }
        result.entry(kind).or_default().push(value.trim().into());
    }
    Ok(result)
}

/// Go `matchURIWithWildcard`: URI SANs match when a required path segment that
/// is exactly `*` stands for one non-empty segment and all else is equal.
pub(super) fn match_uri_with_wildcard(required: &str, given: &str) -> bool {
    if !required.contains('*') {
        return required == given;
    }
    let (Ok(required), Ok(given)) = (tidb_go_url::parse(required), tidb_go_url::parse(given)) else {
        return false;
    };
    let user = |uri: &tidb_go_url::URL| uri.user.as_ref().map(tidb_go_url::Userinfo::string);
    if required.scheme != given.scheme
        || required.opaque != given.opaque
        || user(&required) != user(&given)
        || required.host != given.host
        || required.omit_host != given.omit_host
        || required.force_query != given.force_query
        || required.raw_query != given.raw_query
        || required.escaped_fragment() != given.escaped_fragment()
    {
        return false;
    }
    let (required, given) = (required.escaped_path(), given.escaped_path());
    let required: Vec<_> = required.split(|b| *b == b'/').collect();
    let given: Vec<_> = given.split(|b| *b == b'/').collect();
    required.len() == given.len()
        && required.iter().zip(given).all(|(r, g)| if *r == b"*" { !g.is_empty() } else { *r == g })
}

/// A certificate's URI name as Go reads it (`url.Parse`) and prints it
/// (`uri.String()`).
pub fn certificate_uri(raw: &str) -> Option<String> {
    tidb_go_url::parse(raw).ok().map(|uri| uri.string())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn admission_policy_batch_specified_policy_survives_shared_reload_and_rename() {
        use crate::PrivilegeRegistry;
        let registry = PrivilegeRegistry::default();
        registry.create_user("cert", "%", "");
        let raw = r#"{"ssl_type":3,"ssl_cipher":"TLS_AES_256_GCM_SHA384","x509_issuer":"/CN=ca","x509_subject":"/CN=client","san":"DNS:client,URI:spiffe://domain/ns/*"}"#;
        registry.set_tls_policy("cert", "%", raw);
        let peer = TlsPeerIdentity {
            cipher: "TLS_AES_256_GCM_SHA384".into(),
            issuer: "/CN=ca".into(),
            subject: "/CN=client".into(),
            sans: BTreeMap::from([
                ("DNS".into(), vec!["client".into()]),
                ("URI".into(), vec!["spiffe://domain/ns/default".into()]),
            ]),
        };
        let reloaded = PrivilegeRegistry::default();
        reloaded.create_user("cert", "%", "");
        reloaded.load_global_priv(registry.global_priv_rows());
        assert!(reloaded.admits_account_tls_peer("cert", "127.0.0.1", true, true, Some(&peer)));
        assert!(!reloaded.admits_account_tls_peer("cert", "127.0.0.1", true, false, Some(&peer)));
        assert!(!reloaded.admits_account_tls_peer("cert", "127.0.0.1", false, true, Some(&peer)));
        assert!(!reloaded.admits_account_tls_peer("cert", "127.0.0.1", true, true, None));
        assert!(reloaded.rename_user("cert", "%", "renamed", "%"));
        assert_eq!(reloaded.global_priv_rows()[0].priv_json, raw);
        assert!(reloaded.admits_account_tls_peer("renamed", "127.0.0.1", true, true, Some(&peer)));
        assert!(reloaded.drop_user("renamed", "%"));
        assert!(reloaded.global_priv_rows().is_empty());
    }

    #[test]
    fn admission_policy_batch_uri_matches_fresh_go_oracle() {
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("testdata/tls-uri-oracle.json")).unwrap();
        for case in cases.as_array().unwrap() {
            let required = case["required"].as_str().unwrap();
            let given = case["given"].as_str().unwrap();
            let canonical = certificate_uri(given);
            assert_eq!(
                canonical.as_deref(),
                case["canonical"].as_str(),
                "canonical {given:?}"
            );
            assert_eq!(
                match_uri_with_wildcard(required, given),
                case["matches"].as_bool().unwrap(),
                "{required:?} vs {given:?}"
            );
        }
    }

    /// What Go's `url.Parse` makes of a colon in the query of a URI without a
    /// scheme, and of a user name with a byte it refuses.
    #[test]
    fn a_certificate_uri_is_read_as_go_reads_it() {
        assert_eq!(certificate_uri("a?b:c").as_deref(), Some("a?b:c"));
        assert_eq!(certificate_uri("spiffe://a b@host/x"), None);
    }

    /// Go `util.TestX509NameParseMatch`.
    #[test]
    fn x509_name_parse_match() {
        assert_eq!(x509_name_online([]), "");
        let check = [
            ("2.5.4.6", "SE"),
            ("2.5.4.8", "Stockholm2"),
            ("2.5.4.7", "Stockholm"),
            ("2.5.4.10", "MySQL demo client certificate"),
            ("2.5.4.11", "testUnit"),
            ("2.5.4.3", "client"),
            ("1.2.840.113549.1.9.1", "client@example.com"),
            // Not a name TiDB checks: left out.
            ("2.5.4.12", "title"),
        ];
        assert_eq!(
            x509_name_online(check),
            "/C=SE/ST=Stockholm2/L=Stockholm/O=MySQL demo client certificate/OU=testUnit/CN=client/emailAddress=client@example.com"
        );
    }

    /// Go `util.CheckSupportX509NameOneline`'s two refusals.
    #[test]
    fn x509_name_oneline_check_refuses_like_go() {
        assert_eq!(check_support_x509_name_oneline("/C=SE/CN=client"), Ok(()));
        assert_eq!(
            check_support_x509_name_oneline("/C=SE/CN"),
            Err("invalid X509_NAME input: /C=SE/CN".to_owned())
        );
        assert_eq!(
            check_support_x509_name_oneline("/C=SE/title=x"),
            Err("Unsupport check 'title' in current version TiDB".to_owned())
        );
    }
}
