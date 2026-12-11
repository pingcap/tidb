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

//! Complete transcreation of Go `pkg/keyspace` (`keyspace.go`,
//! `username_policy.go`): keyspace-name resolution from the global config,
//! the etcd namespace paths a keyspace scopes, and the username policy that
//! keyspace-qualifies account names in Starter deployments.
//!
//! Go reads the API version and keyspace ID off client-go's `tikv.Codec` and
//! answers PD's `pd.APIContext`; neither client library exists here, so the
//! same two facts arrive through [`KeyspaceCodec`] and the same answer leaves
//! as [`ApiContext`] — the values are unchanged, only the carrier types are
//! local. `WrapZapcoreWithKeyspace` wraps a zap core to stamp every record
//! with the keyspace name; its observable contract is the field itself, which
//! [`keyspace_name_log_field`] supplies for this workspace's logger
//! composition.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::sync::OnceLock;

use tidb_config::config_tree::config::get_global_keyspace_name;
use tidb_config_deploymode as deploymode;
use tidb_config_kerneltype as kerneltype;
use tidb_log::{Field, Value};
use tidb_mysql::errors::FormatArg;
use tidb_terror::TerrorError;

/// Go `System`: the SYSTEM keyspace name.
pub const SYSTEM: &str = "SYSTEM";

/// Go's private `tidbKeyspaceEtcdPathPrefix`.
const TIDB_KEYSPACE_ETCD_PATH_PREFIX: &str = "/keyspaces/tidb/";

/// The two facts Go reads off `tikv.Codec`.
pub trait KeyspaceCodec {
    /// Whether the codec speaks API v1 (Go `GetAPIVersion() == APIVersion_V1`).
    fn is_api_v1(&self) -> bool;
    /// Go `GetKeyspaceID`.
    fn keyspace_id(&self) -> u32;
}

/// Go `CodecV1`: the API-v1 codec, which has no keyspace.
#[derive(Clone, Copy, Debug, Default)]
pub struct CodecV1;

impl KeyspaceCodec for CodecV1 {
    fn is_api_v1(&self) -> bool {
        true
    }

    fn keyspace_id(&self) -> u32 {
        // Go `codecV1.GetKeyspaceID`: `apicodec.NullspaceID`.
        u32::MAX
    }
}

/// Go `MakeKeyspaceEtcdNamespace`: empty for API v1, the keyspace path
/// otherwise.
pub fn make_keyspace_etcd_namespace(codec: &dyn KeyspaceCodec) -> String {
    if codec.is_api_v1() {
        return String::new();
    }
    format!("{TIDB_KEYSPACE_ETCD_PATH_PREFIX}{}", codec.keyspace_id())
}

/// Go `MakeKeyspaceEtcdNamespaceSlash`: the same path with a trailing slash.
pub fn make_keyspace_etcd_namespace_slash(codec: &dyn KeyspaceCodec) -> String {
    if codec.is_api_v1() {
        return String::new();
    }
    format!("{TIDB_KEYSPACE_ETCD_PATH_PREFIX}{}/", codec.keyspace_id())
}

/// Go `GetKeyspaceNameBySettings`.
pub fn get_keyspace_name_by_settings() -> String {
    get_global_keyspace_name()
}

/// Go's `keyspaceNameBytes` + `genKeyspaceNameOnce` pair.
static KEYSPACE_NAME_BYTES: OnceLock<Option<Vec<u8>>> = OnceLock::new();

/// Go `GetKeyspaceNameBytesBySettings`: the keyspace name as bytes, computed
/// once; `None` (Go's nil slice) on a classic kernel, where the once-guard
/// stores nothing.
pub fn get_keyspace_name_bytes_by_settings() -> Option<&'static [u8]> {
    KEYSPACE_NAME_BYTES
        .get_or_init(|| {
            if !kerneltype::is_next_gen() {
                return None;
            }
            Some(get_global_keyspace_name().into_bytes())
        })
        .as_deref()
}

/// Go `IsKeyspaceNameEmpty`.
pub fn is_keyspace_name_empty(keyspace_name: &str) -> bool {
    keyspace_name.is_empty()
}

/// The log field Go's `WrapZapcoreWithKeyspace` stamps onto every record:
/// `keyspaceName`, present only when the name is set.
pub fn keyspace_name_log_field() -> Option<Field> {
    let keyspace_name = get_keyspace_name_by_settings();
    if is_keyspace_name_empty(&keyspace_name) {
        return None;
    }
    Some(Field::new("keyspaceName", Value::Str(keyspace_name)))
}

/// Go `pd.APIContext`, as [`build_api_context`] constructs it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApiContext {
    /// Go `pd.NewAPIContextV1()`: the default keyspace.
    V1,
    /// Go `pd.NewAPIContextV2(name)`: scoped to one keyspace.
    V2(String),
}

/// Go `BuildAPIContext`.
pub fn build_api_context(keyspace_name: &str) -> ApiContext {
    if keyspace_name.is_empty() {
        ApiContext::V1
    } else {
        ApiContext::V2(keyspace_name.to_owned())
    }
}

/// Go `UsernamePolicy`, with `GetUsernamePolicy` deciding which rules apply.
///
/// Go models this as an interface with two implementations chosen by
/// deployment mode; both are stateless beyond the prefix, so one enum carries
/// them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UsernamePolicy {
    /// Go's `defaultUsernamePolicy`: everything is permitted untouched.
    Default,
    /// Go's `prefixPolicy`: usernames carry a `keyspace.` prefix. An empty
    /// prefix keeps the policy permissive — bootstrap may run before the
    /// keyspace name is configured.
    Prefix {
        /// The keyspace prefix, without the trailing dot.
        user_prefix: String,
    },
}

/// Go `GetUsernamePolicy`: the prefix policy in Starter deployments, the
/// permissive default otherwise.
pub fn get_username_policy() -> UsernamePolicy {
    if deploymode::is_starter() {
        UsernamePolicy::Prefix {
            user_prefix: get_keyspace_name_by_settings(),
        }
    } else {
        UsernamePolicy::Default
    }
}

// Match the whole keyspace component without allocating a dotted prefix.
fn strip_username_prefix<'a>(username: &'a str, prefix: &str) -> Option<&'a str> {
    username.strip_prefix(prefix)?.strip_prefix('.')
}

#[inline(never)]
fn username_prefix_error(prefix: &str, username: &str) -> TerrorError {
    tidb_exeerrors::ERR_USER_NAME_NEED_PREFIX.gen_with_stack_by_args(&[
        FormatArg::from(prefix),
        FormatArg::from(prefix),
        FormatArg::from(username),
    ])
}

impl UsernamePolicy {
    /// Go `ValidateUsername`: under a non-empty prefix, the name must start
    /// with `prefix.`.
    #[inline]
    pub fn validate_username(&self, username: &str) -> Result<(), TerrorError> {
        let Self::Prefix { user_prefix } = self else {
            return Ok(());
        };
        if user_prefix.is_empty() || strip_username_prefix(username, user_prefix).is_some() {
            return Ok(());
        }
        Err(username_prefix_error(user_prefix, username))
    }

    /// Go `ValidateUsernameFormat`: a prefixed name has exactly one dot.
    pub fn validate_username_format(&self, username: &str) -> bool {
        match self {
            Self::Default => true,
            Self::Prefix { .. } => {
                let bytes = username.as_bytes();
                // A byte accumulator fits every possible match on short names.
                // For longer input stop searching as soon as a second dot is found.
                if bytes.len() <= usize::from(u8::MAX) {
                    bytes.iter().map(|&b| u8::from(b == b'.')).sum::<u8>() == 1
                } else {
                    memchr::memchr(b'.', bytes)
                        .is_some_and(|first| memchr::memchr(b'.', &bytes[first + 1..]).is_none())
                }
            }
        }
    }

    /// Go `GetUsernameVariants`: the prefixed spelling of an unprefixed name,
    /// or nothing when the name already carries the prefix.
    pub fn get_username_variants(&self, username: &str) -> Vec<String> {
        let Self::Prefix { user_prefix } = self else {
            return Vec::new();
        };
        if user_prefix.is_empty() || strip_username_prefix(username, user_prefix).is_some() {
            return Vec::new();
        }
        let mut variant = String::with_capacity(user_prefix.len() + 1 + username.len());
        variant.push_str(user_prefix);
        variant.push('.');
        variant.push_str(username);
        vec![variant]
    }

    /// Go `GetOriginalUsername`: strips the prefix, or answers empty when the
    /// policy does not transform this input.
    pub fn get_original_username(&self, username: &str) -> String {
        let Self::Prefix { user_prefix } = self else {
            return String::new();
        };
        if user_prefix.is_empty() {
            return String::new();
        }
        strip_username_prefix(username, user_prefix).map_or_else(String::new, ToOwned::to_owned)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn username_format_counts_exactly_one_ascii_dot() {
        let policy = UsernamePolicy::Prefix {
            user_prefix: "ks".into(),
        };
        for size in [0, 1, 254, 255, 256, 257, 512] {
            let plain = "a".repeat(size);
            assert!(!policy.validate_username_format(&plain));
            assert!(policy.validate_username_format(&format!("{plain}.")));
            assert!(!policy.validate_username_format(&format!(".{plain}.")));
            assert_eq!(
                policy.validate_username_format(&".".repeat(size)),
                size == 1
            );
        }
        assert!(!policy.validate_username_format("ks．名"));
        assert!(policy.validate_username_format("ks.名"));
    }

    struct FakeCodec {
        v1: bool,
        keyspace_id: u32,
    }

    impl KeyspaceCodec for FakeCodec {
        fn is_api_v1(&self) -> bool {
            self.v1
        }

        fn keyspace_id(&self) -> u32 {
            self.keyspace_id
        }
    }

    // Go `MakeKeyspaceEtcdNamespace`/`Slash`: v1 has no namespace, v2 scopes
    // by keyspace ID.
    #[test]
    fn etcd_namespaces_scope_by_keyspace_id() {
        assert_eq!(make_keyspace_etcd_namespace(&CodecV1), "");
        assert_eq!(make_keyspace_etcd_namespace_slash(&CodecV1), "");

        let v2 = FakeCodec {
            v1: false,
            keyspace_id: 42,
        };
        assert_eq!(make_keyspace_etcd_namespace(&v2), "/keyspaces/tidb/42");
        assert_eq!(
            make_keyspace_etcd_namespace_slash(&v2),
            "/keyspaces/tidb/42/"
        );
    }

    // Go `TestNoKeyspaceNameSet`'s name-side assertions: with no keyspace
    // configured the name is empty and no log field is produced.
    #[test]
    fn an_unset_keyspace_name_is_empty() {
        let name = get_keyspace_name_by_settings();
        assert!(is_keyspace_name_empty(&name));
        assert!(keyspace_name_log_field().is_none());
        // On a classic kernel the bytes are Go's nil slice.
        if !kerneltype::is_next_gen() {
            assert!(get_keyspace_name_bytes_by_settings().is_none());
        }
    }

    // Go `BuildAPIContext`.
    #[test]
    fn the_api_context_follows_the_keyspace_name() {
        assert_eq!(build_api_context(""), ApiContext::V1);
        assert_eq!(build_api_context("ks"), ApiContext::V2("ks".to_owned()));
    }

    // Go `TestUsernamePolicy`'s default-policy half: everything is permitted
    // and nothing is transformed.
    #[test]
    fn the_default_policy_is_permissive() {
        let policy = UsernamePolicy::Default;
        assert!(policy.validate_username("user").is_ok());
        assert!(policy.validate_username_format("a.b.c"));
        assert!(policy.get_username_variants("user").is_empty());
        assert_eq!(policy.get_original_username("ks.user"), "");
    }

    // Go `TestUsernamePolicy`'s prefix-policy half.
    #[test]
    fn the_prefix_policy_qualifies_usernames() {
        let policy = UsernamePolicy::Prefix {
            user_prefix: "ks".to_owned(),
        };

        assert!(policy.validate_username("ks.user").is_ok());
        assert!(policy.validate_username_format("other.user"));
        assert!(!policy.validate_username_format("other.user.extra"));

        let error = policy.validate_username("user").unwrap_err();
        assert!(error.stack().is_some());
        // The rendered form carries the identity: class ddl, code 1468
        // (mysql.ErrUsername), and the formatted message.
        assert_eq!(
            error.to_string(),
            "[ddl:1468]User name must start with `ks.` (use `ks.user` instead)"
        );

        assert_eq!(
            policy.get_username_variants("user"),
            vec!["ks.user".to_owned()]
        );
        assert!(policy.get_username_variants("ks.user").is_empty());
        assert_eq!(
            policy.get_username_variants("other.user"),
            vec!["ks.other.user".to_owned()]
        );
        assert_eq!(
            policy.get_username_variants("other.user.extra"),
            vec!["ks.other.user.extra".to_owned()]
        );
        assert_eq!(policy.get_original_username("ks.user"), "user");
        assert_eq!(policy.get_original_username("other.user"), "");
    }

    // An empty prefix keeps the prefix policy permissive, which is how
    // bootstrap runs before the keyspace name is configured.
    #[test]
    fn an_empty_prefix_keeps_the_policy_permissive() {
        let policy = UsernamePolicy::Prefix {
            user_prefix: String::new(),
        };
        assert!(policy.validate_username("user").is_ok());
        assert!(policy.get_username_variants("user").is_empty());
        assert_eq!(policy.get_original_username("user"), "");
    }
}
