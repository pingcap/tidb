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

//! `github.com/go-ldap/ldap/v3` (TiDB's `YangKeao/ldap` fork) `dn.go`: the
//! distinguished names of RFC 4514 that the `ldap` package compares.

use tidb_goruntime::go_hex;
use tidb_goruntime::go_utf8_text;
use tidb_hack::GoCaseCompare;

use crate::ldap_conn::ber;

/// Go `AttributeTypeAndValue`.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct AttributeTypeAndValue {
    /// The attribute type.
    pub type_: Vec<u8>,
    /// The attribute value.
    pub value: Vec<u8>,
}

impl AttributeTypeAndValue {
    /// Go `AttributeTypeAndValue.EqualFold`: the letter case of the type and
    /// of the value is not significant.
    fn equal_fold(&self, other: &Self) -> bool {
        go_utf8_text(&self.type_).go_equal_fold(&go_utf8_text(&other.type_))
            && go_utf8_text(&self.value).go_equal_fold(&go_utf8_text(&other.value))
    }
}

/// Go `RelativeDN`.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct RelativeDn {
    /// The attributes, in the order they were written in.
    pub attributes: Vec<AttributeTypeAndValue>,
}

impl RelativeDn {
    /// Go `RelativeDN.EqualFold`: the order of the attributes is not
    /// significant.
    fn equal_fold(&self, other: &Self) -> bool {
        self.attributes.len() == other.attributes.len()
            && self.has_all_attributes_fold(&other.attributes)
            && other.has_all_attributes_fold(&self.attributes)
    }

    /// Go `RelativeDN.hasAllAttributesFold`.
    fn has_all_attributes_fold(&self, attrs: &[AttributeTypeAndValue]) -> bool {
        attrs.iter().all(|attr| self.attributes.iter().any(|mine| mine.equal_fold(attr)))
    }
}

/// Go `DN`.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Dn {
    /// The relative names, the most specific first.
    pub rdns: Vec<RelativeDn>,
}

/// The characters read so far of an attribute's type or value.
#[derive(Default)]
struct Buffer {
    bytes: Vec<u8>,
    unescaped_trailing_spaces: usize,
}

impl Buffer {
    /// Go `ParseDN`'s `stringFromBuffer`: unescaped spaces at the end are
    /// not part of it.
    fn take(&mut self) -> Vec<u8> {
        self.bytes.truncate(self.bytes.len() - self.unescaped_trailing_spaces);
        self.unescaped_trailing_spaces = 0;
        std::mem::take(&mut self.bytes)
    }
}

/// Go `ParseDN`.
///
/// # Errors
///
/// `name` is not a distinguished name of RFC 4514.
pub fn parse_dn(name: &str) -> Result<Dn, String> {
    let name = name.as_bytes();
    let mut dn = Dn::default();
    let mut rdn = RelativeDn::default();
    let mut attribute = AttributeTypeAndValue::default();
    let mut buffer = Buffer::default();
    let mut escaping = false;
    let mut i = 0;
    while i < name.len() {
        let ch = name[i];
        i += 1;
        if escaping {
            buffer.unescaped_trailing_spaces = 0;
            escaping = false;
            if b" \"#+,;<=>\\".contains(&ch) {
                buffer.bytes.push(ch);
                continue;
            }
            // Not a special character: a hex encoded octet.
            let digits = name.get(i - 1..=i).ok_or("got corrupted escaped character")?;
            buffer.bytes.extend(
                go_hex::decode_string(digits).map_err(|error| format!("failed to decode escaped character: {error}"))?,
            );
            i += 1;
            continue;
        }
        match ch {
            b'\\' => {
                buffer.unescaped_trailing_spaces = 0;
                escaping = true;
            }
            b'=' if attribute.type_.is_empty() => {
                attribute.type_ = buffer.take();
                // A value that starts with `#` is BER encoded.
                if name.get(i) == Some(&b'#') {
                    let rest = &name[i + 1..];
                    let end = rest
                        .iter()
                        .position(|ch| matches!(ch, b',' | b'+'))
                        .filter(|end| *end > 0)
                        .unwrap_or(rest.len());
                    let raw = go_hex::decode_string(&rest[..end])
                        .map_err(|error| format!("failed to decode BER encoding: {error}"))?;
                    let packet = ber::parse_one(&raw, &mut 0)
                        .map_err(|error| format!("failed to decode BER packet: {error}"))?;
                    buffer.bytes.extend(packet.content);
                    i += 1 + end;
                }
            }
            b',' | b'+' | b';' => {
                if attribute.type_.is_empty() {
                    return Err("incomplete type, value pair".to_owned());
                }
                attribute.value = buffer.take();
                rdn.attributes.push(std::mem::take(&mut attribute));
                if ch != b'+' {
                    dn.rdns.push(std::mem::take(&mut rdn));
                }
            }
            // Unescaped spaces at the start are not part of it.
            b' ' if buffer.bytes.is_empty() => {}
            _ => {
                if ch == b' ' {
                    buffer.unescaped_trailing_spaces += 1;
                } else {
                    buffer.unescaped_trailing_spaces = 0;
                }
                buffer.bytes.push(ch);
            }
        }
    }
    if !buffer.bytes.is_empty() {
        if attribute.type_.is_empty() {
            return Err("DN ended with incomplete type, value pair".to_owned());
        }
        attribute.value = buffer.take();
        rdn.attributes.push(attribute);
        dn.rdns.push(rdn);
    }
    Ok(dn)
}

impl Dn {
    /// Go `DN.EqualFold`: the same relative names in the same order, without
    /// regard to letter case.
    #[must_use]
    pub fn equal_fold(&self, other: &Self) -> bool {
        self.rdns.len() == other.rdns.len()
            && self.rdns.iter().zip(&other.rdns).all(|(mine, other)| mine.equal_fold(other))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `TestSuccessfulDNParsing`.
    #[test]
    fn test_successful_dn_parsing() {
        let cases: &[(&str, &[&[(&str, &str)]])] = &[
            ("", &[]),
            (
                "cn=Jim\\2C \\22Hasse Hö\\22 Hansson!,dc=dummy,dc=com",
                &[&[("cn", "Jim, \"Hasse Hö\" Hansson!")], &[("dc", "dummy")], &[("dc", "com")]],
            ),
            ("UID=jsmith,DC=example,DC=net", &[&[("UID", "jsmith")], &[("DC", "example")], &[("DC", "net")]]),
            (
                "OU=Sales+CN=J. Smith,DC=example,DC=net",
                &[&[("OU", "Sales"), ("CN", "J. Smith")], &[("DC", "example")], &[("DC", "net")]],
            ),
            ("1.3.6.1.4.1.1466.0=#04024869", &[&[("1.3.6.1.4.1.1466.0", "Hi")]]),
            ("1.3.6.1.4.1.1466.0=#04024869,DC=net", &[&[("1.3.6.1.4.1.1466.0", "Hi")], &[("DC", "net")]]),
            ("CN=Lu\\C4\\8Di\\C4\\87", &[&[("CN", "Lučić")]]),
            ("  CN  =  Lu\\C4\\8Di\\C4\\87  ", &[&[("CN", "Lučić")]]),
            ("   A   =   1   ,   B   =   2   ", &[&[("A", "1")], &[("B", "2")]]),
            ("   A   =   1   +   B   =   2   ", &[&[("A", "1"), ("B", "2")]]),
            (
                r"   \ \ A\ \    =   \ \ 1\ \    ,   \ \ B\ \    =   \ \ 2\ \    ",
                &[&[("  A  ", "  1  ")], &[("  B  ", "  2  ")]],
            ),
            (
                r"   \ \ A\ \    =   \ \ 1\ \    +   \ \ B\ \    =   \ \ 2\ \    ",
                &[&[("  A  ", "  1  "), ("  B  ", "  2  ")]],
            ),
            ("cn=john.doe;dc=example,dc=net", &[&[("cn", "john.doe")], &[("dc", "example")], &[("dc", "net")]]),
            // Escaped `;` should not be treated as RDN
            (
                r"cn=john.doe\;weird name,dc=example,dc=net",
                &[&[("cn", "john.doe;weird name")], &[("dc", "example")], &[("dc", "net")]],
            ),
            (
                "cn=ZXhhbXBsZVRleHQ=,dc=dummy,dc=com",
                &[&[("cn", "ZXhhbXBsZVRleHQ=")], &[("dc", "dummy")], &[("dc", "com")]],
            ),
        ];
        for (name, rdns) in cases {
            let expected = Dn {
                rdns: rdns
                    .iter()
                    .map(|attributes| RelativeDn {
                        attributes: attributes
                            .iter()
                            .map(|(type_, value)| AttributeTypeAndValue {
                                type_: type_.as_bytes().to_vec(),
                                value: value.as_bytes().to_vec(),
                            })
                            .collect(),
                    })
                    .collect(),
            };
            assert_eq!(parse_dn(name), Ok(expected), "{name}");
        }
    }

    /// Go `TestErrorDNParsing`.
    #[test]
    fn test_error_dn_parsing() {
        for (name, error) in [
            ("*", "DN ended with incomplete type, value pair"),
            ("cn=Jim\\0Test", "failed to decode escaped character: encoding/hex: invalid byte: U+0054 'T'"),
            ("cn=Jim\\0", "got corrupted escaped character"),
            ("DC=example,=net", "DN ended with incomplete type, value pair"),
            ("1=#0402486", "failed to decode BER encoding: encoding/hex: odd length hex string"),
            ("test,DC=example,DC=com", "incomplete type, value pair"),
            ("=test,DC=example,DC=com", "incomplete type, value pair"),
        ] {
            assert_eq!(parse_dn(name), Err(error.to_owned()), "{name}");
        }
    }

    /// Go `TestDNEqualFold`, with the rows of `TestDNEqual` that differ by
    /// more than letter case.
    #[test]
    fn test_dn_equal_fold() {
        for (a, b, equal) in [
            ("o=A", "o=a", true),
            ("o=A,o=b", "o=a,o=B", true),
            ("o=a+o=B", "o=A+o=b", true),
            ("cn=users,ou=example,dc=com", "cn=Users,ou=example,dc=com", true),
            ("o=A", "O=a", true),
            ("o=A,o=b", "o=a,O=B", true),
            ("o=a+o=B", "o=A+O=b", true),
            ("", "", true),
            ("o=A", "o=B", false),
            ("o=A,o=B", "o=A,o=C", false),
            ("o=A+o=B", "o=A+o=C", false),
            ("o=A+o=B", "O=B+o=A", true),
            ("o=A+o=B", "O=B+o=A+O=B", false),
            ("o=A+o=B", "O=B+o=A+O=C", false),
            ("o=A+o=B+o=C", "O=B+o=A", false),
            ("cn=\\ John\\20Doe, ou=People, dc=sun.com", "cn= \\ John Doe,ou=People,dc=sun.com", true),
            ("cn=John Doe, ou=People, dc=sun.com", "cn=John  Doe, ou=People, dc=sun.com", false),
            ("cn=john;dc=example,dc=com", "cn=john,dc=example,dc=com", true),
        ] {
            let (left, right) = (parse_dn(a).unwrap(), parse_dn(b).unwrap());
            assert_eq!(left.equal_fold(&right), equal, "{a:?} {b:?}");
            assert_eq!(right.equal_fold(&left), equal, "{b:?} {a:?}");
        }
    }
}
