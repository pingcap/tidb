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

//! Go `pkg/util/password-validation`: password-policy validation.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use tidb_goruntime::{go_chars, GoChars, GoString};
use tidb_vardef::option_values::tidb_opt_on;

const VALIDATE_PASSWORD_POLICY: &str = "validate_password.policy";
const VALIDATE_PASSWORD_CHECK_USER_NAME: &str = "validate_password.check_user_name";
const VALIDATE_PASSWORD_LENGTH: &str = "validate_password.length";
const VALIDATE_PASSWORD_MIXED_CASE_COUNT: &str = "validate_password.mixed_case_count";
const VALIDATE_PASSWORD_NUMBER_COUNT: &str = "validate_password.number_count";
const VALIDATE_PASSWORD_SPECIAL_CHAR_COUNT: &str = "validate_password.special_char_count";
const VALIDATE_PASSWORD_DICTIONARY: &str = "validate_password.dictionary";

const MAX_PWD_VALIDATION_LENGTH: usize = 100;
const MIN_PWD_VALIDATION_LENGTH: usize = 4;

/// Go `variable.GlobalVarAccessor`'s `GetGlobalSysVar`: reads a global
/// system variable's source-form string value.
pub trait GlobalVarAccessor {
    /// The accessor's read-error type (a TiDB error in production).
    type Error;
    /// Returns the global value of `name`, or the accessor's error.
    fn get_global_sys_var(&self, name: &str) -> Result<String, Self::Error>;
}

/// The two username spellings stored on Go's `auth.UserIdentity`.
pub struct PasswordUser {
    /// The connection login username (`UserIdentity.Username`).
    pub username: GoString,
    /// The matched grant username (`UserIdentity.AuthUsername`).
    pub auth_username: GoString,
}

/// A password-validation error, unifying the accessor read error, the
/// integer-parse error Go surfaces from `strconv.ParseInt`, and the policy
/// rejection Go raises as `ErrNotValidPassword`.
#[derive(Debug)]
pub enum PwdError<E> {
    /// The global-variable accessor failed.
    Accessor(E),
    /// A numeric policy variable did not parse as an integer.
    ParseInt(std::num::ParseIntError),
    /// The password violates the policy (Go `ErrNotValidPassword`); carries
    /// the specific warning that Go passes as the message argument.
    NotValid(String),
}

impl<E: std::fmt::Display> std::fmt::Display for PwdError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PwdError::Accessor(e) => write!(f, "{e}"),
            PwdError::ParseInt(e) => write!(f, "{e}"),
            // Reproduces ErrNotValidPassword's message template
            // "Your password does not satisfy the current policy
            // requirements (%s)".
            PwdError::NotValid(warn) => write!(
                f,
                "Your password does not satisfy the current policy requirements ({warn})"
            ),
        }
    }
}

impl<E: std::fmt::Debug + std::fmt::Display> std::error::Error for PwdError<E> {}

/// Go `ValidateDictionaryPassword`: rejects a password containing any
/// dictionary word (returns `Ok(false)` when a word is contained).
pub fn validate_dictionary_password<A: GlobalVarAccessor>(
    pwd: &GoString,
    accessor: &A,
) -> Result<bool, PwdError<A::Error>> {
    let dictionary = accessor
        .get_global_sys_var(VALIDATE_PASSWORD_DICTIONARY)
        .map_err(PwdError::Accessor)?;
    let mut words = dictionary
        .split(';')
        .filter(|word| {
            (MIN_PWD_VALIDATION_LENGTH..=MAX_PWD_VALIDATION_LENGTH).contains(&word.len())
        })
        .peekable();
    if words.peek().is_none() {
        return Ok(true);
    }
    let decoded;
    let pwd = match pwd.as_utf8() {
        Ok(text) => text,
        Err(_) => {
            decoded = pwd.to_utf8_lossy_go();
            &decoded
        }
    };
    let pwd = tidb_mysql::utf8_to_case_cow::<false>(pwd);
    let mut absent_ascii = 0u128;
    for word in words {
        // Lowercasing an ASCII initial is independent of the rest of the word.
        // Remember absent initials so dictionary entries can share that scan.
        let first = word.as_bytes()[0];
        let candidate = if first.is_ascii() {
            let first = first.to_ascii_lowercase();
            let bit = 1u128 << first;
            if absent_ascii & bit != 0 {
                continue;
            }
            let Some(start) = memchr::memchr(first, pwd.as_bytes()) else {
                absent_ascii |= bit;
                continue;
            };
            &pwd.as_bytes()[start..]
        } else {
            pwd.as_bytes()
        };
        let word = tidb_mysql::utf8_to_case_cow::<false>(word);
        if candidate.starts_with(word.as_bytes())
            || memchr::memmem::find(candidate, word.as_bytes()).is_some()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Go `ValidateUserNameInPassword`: returns a warning if the password
/// contains the (possibly byte-reversed) current user name.
pub fn validate_user_name_in_password<A: GlobalVarAccessor>(
    pwd: &GoString,
    current_user: Option<&PasswordUser>,
    accessor: &A,
) -> Result<String, PwdError<A::Error>> {
    let pwd_bytes = pwd.as_bytes();
    let check_user_name = accessor
        .get_global_sys_var(VALIDATE_PASSWORD_CHECK_USER_NAME)
        .map_err(PwdError::Accessor)?;
    if let Some(user) = current_user {
        if tidb_opt_on(&check_user_name) {
            // Go iterates [AuthUsername, Username] in that order.
            let auth = user.auth_username.as_bytes();
            for (i, name) in [auth, user.username.as_bytes()].into_iter().enumerate() {
                if name.is_empty() || name.len() > pwd_bytes.len() || (i == 1 && name == auth) {
                    continue;
                }
                // The first byte must occur for either orientation to match.
                let Some(start) = memchr::memchr(name[0], pwd_bytes) else {
                    continue;
                };
                let tail = &pwd_bytes[start + 1..];
                if tail.starts_with(&name[1..]) || memchr::memmem::find(tail, name).is_some() {
                    return Ok("Password Contains User Name".to_owned());
                }
                // A reversed match ends at an occurrence of the first byte.
                // Check this occurrence without constructing a reversed buffer.
                let prefix = &pwd_bytes[..start];
                if prefix.len() >= name.len() - 1
                    && prefix[prefix.len() - (name.len() - 1)..]
                        .iter()
                        .rev()
                        .eq(&name[1..])
                {
                    return Ok("Password Contains Reversed User Name".to_owned());
                }
                if memchr::memchr(name[0], tail).is_none() {
                    continue;
                }
                let reversed: Vec<u8> = name.iter().rev().copied().collect();
                if memchr::memmem::find(pwd_bytes, &reversed).is_some() {
                    return Ok("Password Contains Reversed User Name".to_owned());
                }
            }
        }
    }
    Ok(String::new())
}

/// Go `ValidatePasswordLowPolicy`: enforces the minimum length (in runes).
pub fn validate_password_low_policy<A: GlobalVarAccessor>(
    pwd: &GoString,
    accessor: &A,
) -> Result<String, PwdError<A::Error>> {
    let validate_length: i64 = accessor
        .get_global_sys_var(VALIDATE_PASSWORD_LENGTH)
        .map_err(PwdError::Accessor)?
        .parse()
        .map_err(PwdError::ParseInt)?;
    let bytes = pwd.len() as i64;
    if validate_length > bytes
        || (validate_length > pwd.len().div_ceil(4) as i64
            && (go_chars(pwd).count() as i64) < validate_length)
    {
        return Ok(format!("Require Password Length: {validate_length}"));
    }
    Ok(String::new())
}

#[derive(Default)]
struct CharacterCounts {
    lower: i64,
    upper: i64,
    number: i64,
    special: i64,
}

impl CharacterCounts {
    // Resume the same rune iterator for each requirement. Earlier scans also
    // count the characters that later requirements may need.
    fn scan_until(&mut self, chars: &mut GoChars<'_>, enough: impl Fn(&Self) -> bool) {
        while !enough(self) {
            let Some(ch) = chars.next() else { break };
            match ch {
                'A'..='Z' => self.upper += 1,
                'a'..='z' => self.lower += 1,
                '0'..='9' => self.number += 1,
                ch if ch.is_ascii() => self.special += 1,
                ch if tidb_mysql::is_unicode_uppercase_letter(ch) => self.upper += 1,
                ch if tidb_mysql::is_unicode_lowercase_letter(ch) => self.lower += 1,
                ch if tidb_mysql::is_unicode_decimal_digit(ch) => self.number += 1,
                _ => self.special += 1,
            }
        }
    }
}

/// Go `ValidatePasswordMediumPolicy`: enforces mixed-case, digit, and
/// special-character minimum counts.
pub fn validate_password_medium_policy<A: GlobalVarAccessor>(
    pwd: &GoString,
    accessor: &A,
) -> Result<String, PwdError<A::Error>> {
    let mut chars = go_chars(pwd);
    let mut counts = CharacterCounts::default();
    let mixed_case_count: i64 = accessor
        .get_global_sys_var(VALIDATE_PASSWORD_MIXED_CASE_COUNT)
        .map_err(PwdError::Accessor)?
        .parse()
        .map_err(PwdError::ParseInt)?;
    counts.scan_until(&mut chars, |c| {
        c.lower >= mixed_case_count && c.upper >= mixed_case_count
    });
    if counts.lower < mixed_case_count {
        return Ok(format!(
            "Require Password Lowercase Count: {mixed_case_count}"
        ));
    }
    if counts.upper < mixed_case_count {
        return Ok(format!(
            "Require Password Uppercase Count: {mixed_case_count}"
        ));
    }

    let require_number_count: i64 = accessor
        .get_global_sys_var(VALIDATE_PASSWORD_NUMBER_COUNT)
        .map_err(PwdError::Accessor)?
        .parse()
        .map_err(PwdError::ParseInt)?;
    counts.scan_until(&mut chars, |c| c.number >= require_number_count);
    if counts.number < require_number_count {
        return Ok(format!(
            "Require Password Digit Count: {require_number_count}"
        ));
    }

    let require_special_char_count: i64 = accessor
        .get_global_sys_var(VALIDATE_PASSWORD_SPECIAL_CHAR_COUNT)
        .map_err(PwdError::Accessor)?
        .parse()
        .map_err(PwdError::ParseInt)?;
    counts.scan_until(&mut chars, |c| c.special >= require_special_char_count);
    if counts.special < require_special_char_count {
        return Ok(format!(
            "Require Password Non-alphanumeric Count: {require_special_char_count}"
        ));
    }
    Ok(String::new())
}

/// Go `ValidatePassword`: full policy check (LOW -> MEDIUM -> STRONG).
pub fn validate_password<A: GlobalVarAccessor>(
    pwd: &GoString,
    current_user: Option<&PasswordUser>,
    accessor: &A,
) -> Result<(), PwdError<A::Error>> {
    let validate_policy = accessor
        .get_global_sys_var(VALIDATE_PASSWORD_POLICY)
        .map_err(PwdError::Accessor)?;

    let warn = validate_user_name_in_password(pwd, current_user, accessor)?;
    if !warn.is_empty() {
        return Err(PwdError::NotValid(warn));
    }
    let warn = validate_password_low_policy(pwd, accessor)?;
    if !warn.is_empty() {
        return Err(PwdError::NotValid(warn));
    }
    if validate_policy == "LOW" {
        return Ok(());
    }

    let warn = validate_password_medium_policy(pwd, accessor)?;
    if !warn.is_empty() {
        return Err(PwdError::NotValid(warn));
    }
    if validate_policy == "MEDIUM" {
        return Ok(());
    }

    if !validate_dictionary_password(pwd, accessor)? {
        return Err(PwdError::NotValid(
            "Password contains word in the dictionary".to_owned(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::convert::Infallible;

    use super::*;

    #[derive(Default)]
    struct MapAccessor(BTreeMap<String, String>);

    impl MapAccessor {
        fn set(&mut self, name: &str, value: &str) {
            self.0.insert(name.to_owned(), value.to_owned());
        }
    }

    impl GlobalVarAccessor for MapAccessor {
        type Error = Infallible;
        fn get_global_sys_var(&self, name: &str) -> Result<String, Infallible> {
            Ok(self.0.get(name).cloned().unwrap_or_default())
        }
    }

    fn user(username: &str, auth_username: &str) -> PasswordUser {
        PasswordUser {
            username: username.into(),
            auth_username: auth_username.into(),
        }
    }

    fn password(value: &str) -> GoString {
        value.into()
    }

    // Go TestValidateDictionaryPassword.
    #[test]
    fn test_validate_dictionary_password() {
        let mut acc = MapAccessor::default();
        acc.set(
            VALIDATE_PASSWORD_DICTIONARY,
            "abc;123;1234;5678;HIJK;中文测试;。，；！",
        );
        for (pwd, expected) in [
            ("abcdefg", true),
            ("abcd123efg", true),
            ("abcd1234efg", false),
            ("abcd12345efg", false),
            ("abcd123efghij", true),
            ("abcd123efghijk", false),
            ("abcd123efghij中文测试", false),
            ("abcd123。，；！", false),
        ] {
            assert_eq!(
                validate_dictionary_password(&password(pwd), &acc).unwrap(),
                expected,
                "{pwd}"
            );
        }
    }

    #[test]
    fn dictionary_distinguishes_private_use_from_invalid_bytes() {
        let mut acc = MapAccessor::default();
        let literal = "\u{10ff80}abc";
        acc.set(VALIDATE_PASSWORD_DICTIONARY, literal);
        let invalid = GoString::from(vec![0x80, b'a', b'b', b'c']);
        assert!(validate_dictionary_password(&invalid, &acc).unwrap());
        assert!(!validate_dictionary_password(&password(literal), &acc).unwrap());
        acc.set(VALIDATE_PASSWORD_DICTIONARY, "�abc");
        assert!(validate_dictionary_password(&password(literal), &acc).unwrap());
        assert!(!validate_dictionary_password(&invalid, &acc).unwrap());
    }

    #[test]
    fn username_warning_precedence() {
        let mut acc = MapAccessor::default();
        acc.set(VALIDATE_PASSWORD_CHECK_USER_NAME, "ON");
        let u = user("client", "owner");
        for (pwd, expected) in [
            ("clientrenwo", "Password Contains Reversed User Name"),
            ("renwoowner", "Password Contains User Name"),
            ("o--renwo", "Password Contains Reversed User Name"),
        ] {
            assert_eq!(
                validate_user_name_in_password(&password(pwd), Some(&u), &acc).unwrap(),
                expected
            );
        }
    }

    // Go TestValidateUserNameInPassword.
    #[test]
    fn test_validate_user_name_in_password() {
        let u = user("user", "authuser");
        let cases = [
            ("", ""),
            ("user", "Password Contains User Name"),
            ("authuser", "Password Contains User Name"),
            ("resu000", "Password Contains Reversed User Name"),
            ("resuhtua", "Password Contains Reversed User Name"),
            ("User", ""),
            ("authUser", ""),
            ("Resu", ""),
            ("Resuhtua", ""),
        ];

        let mut acc = MapAccessor::default();
        acc.set(VALIDATE_PASSWORD_CHECK_USER_NAME, "ON");
        for (pwd, warn) in cases {
            assert_eq!(
                validate_user_name_in_password(&password(pwd), Some(&u), &acc).unwrap(),
                warn,
                "{pwd}"
            );
        }

        // Disabled -> never warns.
        acc.set(VALIDATE_PASSWORD_CHECK_USER_NAME, "OFF");
        for (pwd, _) in cases {
            assert_eq!(
                validate_user_name_in_password(&password(pwd), Some(&u), &acc).unwrap(),
                "",
                "{pwd}"
            );
        }
    }

    // Go TestValidatePasswordLowPolicy.
    #[test]
    fn test_validate_password_low_policy() {
        let mut acc = MapAccessor::default();
        acc.set(VALIDATE_PASSWORD_LENGTH, "8");
        assert_eq!(
            validate_password_low_policy(&password("1234"), &acc).unwrap(),
            "Require Password Length: 8"
        );
        assert_eq!(
            validate_password_low_policy(&password("12345678"), &acc).unwrap(),
            ""
        );

        acc.set(VALIDATE_PASSWORD_LENGTH, "12");
        assert_eq!(
            validate_password_low_policy(&password("12345678"), &acc).unwrap(),
            "Require Password Length: 12"
        );
    }

    // Go TestValidatePasswordMediumPolicy.
    #[test]
    fn test_validate_password_medium_policy() {
        let mut acc = MapAccessor::default();
        acc.set(VALIDATE_PASSWORD_MIXED_CASE_COUNT, "1");
        acc.set(VALIDATE_PASSWORD_SPECIAL_CHAR_COUNT, "2");
        acc.set(VALIDATE_PASSWORD_NUMBER_COUNT, "3");

        assert_eq!(
            validate_password_medium_policy(&password("!@A123"), &acc).unwrap(),
            "Require Password Lowercase Count: 1"
        );
        assert_eq!(
            validate_password_medium_policy(&password("!@a123"), &acc).unwrap(),
            "Require Password Uppercase Count: 1"
        );
        assert_eq!(
            validate_password_medium_policy(&password("!@Aa12"), &acc).unwrap(),
            "Require Password Digit Count: 3"
        );
        assert_eq!(
            validate_password_medium_policy(&password("!Aa123"), &acc).unwrap(),
            "Require Password Non-alphanumeric Count: 2"
        );
        assert_eq!(
            validate_password_medium_policy(&password("!@Aa123"), &acc).unwrap(),
            ""
        );
    }

    // Go TestValidatePassword.
    #[test]
    fn test_validate_password() {
        let u = user("user", "authuser");
        let mut acc = MapAccessor::default();
        // Registry defaults the test relies on (see sysvar.go).
        acc.set(VALIDATE_PASSWORD_CHECK_USER_NAME, "ON");
        acc.set(VALIDATE_PASSWORD_LENGTH, "8");
        acc.set(VALIDATE_PASSWORD_MIXED_CASE_COUNT, "1");
        acc.set(VALIDATE_PASSWORD_NUMBER_COUNT, "1");
        acc.set(VALIDATE_PASSWORD_SPECIAL_CHAR_COUNT, "1");
        acc.set(VALIDATE_PASSWORD_DICTIONARY, "");

        acc.set(VALIDATE_PASSWORD_POLICY, "LOW");
        assert!(validate_password(&password("1234"), Some(&u), &acc).is_err());
        assert!(validate_password(&password("user1234"), Some(&u), &acc).is_err());
        assert!(validate_password(&password("authuser1234"), Some(&u), &acc).is_err());
        assert!(validate_password(&password("User1234"), Some(&u), &acc).is_ok());

        acc.set(VALIDATE_PASSWORD_POLICY, "MEDIUM");
        assert!(validate_password(&password("User1234"), Some(&u), &acc).is_err());
        assert!(validate_password(&password("!User1234"), Some(&u), &acc).is_ok());
        assert!(validate_password(&password("！User1234"), Some(&u), &acc).is_ok());

        acc.set(VALIDATE_PASSWORD_POLICY, "STRONG");
        acc.set(VALIDATE_PASSWORD_DICTIONARY, "User");
        assert!(validate_password(&password("!User1234"), Some(&u), &acc).is_err());
        assert!(validate_password(&password("!ABcd1234"), Some(&u), &acc).is_ok());
    }
}
