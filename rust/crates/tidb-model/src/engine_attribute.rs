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

//! `pkg/meta/model/engine_attribute.go`: the JSON `ENGINE_ATTRIBUTE` table
//! property and its storage-class definitions.

use serde::Serialize;

use crate::job::PersistedRawJson;
use crate::serde_helpers::{
    go_json_field_matches, ignore_unknown, impl_go_json_deserialize, impl_go_json_merge_object,
    NullNoopSeed,
};
use tidb_goruntime::go_runtime::GoSharedSlice;

/// Go `EngineAttribute`: the JSON form of a table's `ENGINE_ATTRIBUTE`.
///
/// Go stores `StorageClass` as a `json.RawMessage`. `None` is the nil byte
/// slice; `Some` retains the exact validated JSON text, including duplicate
/// object members, member order, number lexemes, and insignificant whitespace.
#[derive(Clone, Debug, Default, Serialize)]
pub struct EngineAttribute {
    /// The raw `storage_class` sub-document, if present.
    #[serde(rename = "storage_class", default)]
    pub storage_class: Option<PersistedRawJson>,
}

impl_go_json_merge_object!(EngineAttribute, destination, map, key, {
    if go_json_field_matches(&key, "storage_class") {
        // `json.RawMessage.UnmarshalJSON` copies every valid JSON value,
        // including the exact bytes `null`; only an absent member stays nil.
        destination.storage_class = Some(map.next_value()?);
    } else {
        ignore_unknown(&mut map)?;
    }
});

impl_go_json_deserialize!(EngineAttribute);

/// Go `ParseEngineAttributeFromString`: parses an `EngineAttribute` from a
/// JSON string. An empty string yields the default (no storage class);
/// invalid JSON is an error.
///
/// The error is the text Go's `json.Unmarshal` returns, which TiDB forwards
/// inside `ErrEngineAttributeInvalidFormat`: a `SyntaxError` from
/// `checkValid`, or the `UnmarshalTypeError` of a top-level value that is
/// not an object (a top-level `null` leaves the struct untouched).
pub fn parse_engine_attribute_from_string(input: &str) -> Result<EngineAttribute, String> {
    if input.is_empty() {
        return Ok(EngineAttribute::default());
    }
    tidb_goruntime::go_json_scanner::check_valid(input.as_bytes()).map_err(|error| error.to_string())?;
    if let Some(kind) = tidb_goruntime::go_json_scanner::non_object_kind(input) {
        return Err(format!(
            "json: cannot unmarshal {kind} into Go value of type model.EngineAttribute"
        ));
    }
    serde_json::from_str(input).map_err(|error| error.to_string())
}

/// The `STANDARD` storage-class tier name.
pub const STORAGE_CLASS_TIER_STANDARD: &str = "STANDARD";
/// The `IA` (infrequent-access) storage-class tier name.
pub const STORAGE_CLASS_TIER_IA: &str = "IA";
/// The default storage-class tier (Go `StorageClassTierDefault`).
pub const STORAGE_CLASS_TIER_DEFAULT: &str = STORAGE_CLASS_TIER_STANDARD;

/// Go `StorageClassDef`: the tier and scope definition of a storage class,
/// as `decodeStorageClassDef` (package ddl) reads it. Go's
/// `StorageClassSettings` is a list of these.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct StorageClassDef {
    /// The tier name.
    pub tier: String,
    /// Scope: the partition/table names this applies to.
    #[serde(serialize_with = "null_when_empty")]
    pub names_in: Vec<String>,
    /// Scope: an upper bound.
    pub less_than: Option<String>,
    /// Scope: an explicit value set.
    #[serde(serialize_with = "null_when_empty")]
    pub values_in: Vec<String>,
    /// The transition rules.
    #[serde(serialize_with = "null_when_empty")]
    pub transitions: Vec<StorageClassTransitRule>,
}

/// A nil slice, as Go leaves an absent list, is `null` in JSON.
fn null_when_empty<T: Serialize, S: serde::Serializer>(list: &[T], serializer: S) -> Result<S::Ok, S::Error> {
    (!list.is_empty()).then_some(list).serialize(serializer)
}

impl StorageClassDef {
    /// Go `HasNoScopeDef`: whether no scope (names/less-than/values) is set.
    #[must_use]
    pub fn has_no_scope_def(&self) -> bool {
        self.names_in.is_empty() && self.less_than.is_none() && self.values_in.is_empty()
    }
}

/// Go `StorageClassTransitRule`: when a tier transition happens.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(default)]
pub struct StorageClassTransitRule {
    /// The tier to transition to.
    pub tier: String,
    /// Days after which the transition happens.
    pub after_days: u64,
    /// Extra seconds after which the transition happens. Go master
    /// (c767f6fd8c0) marshals it even when zero: "CSE requires after_seconds
    /// to be present even for days-only rules."
    pub after_seconds: u64,
}

impl_go_json_merge_object!(StorageClassTransitRule, destination, map, key, {
    if go_json_field_matches(&key, "tier") {
        map.next_value_seed(NullNoopSeed(&mut destination.tier))?;
    } else if go_json_field_matches(&key, "after_days") {
        map.next_value_seed(NullNoopSeed(&mut destination.after_days))?;
    } else if go_json_field_matches(&key, "after_seconds") {
        map.next_value_seed(NullNoopSeed(&mut destination.after_seconds))?;
    } else {
        ignore_unknown(&mut map)?;
    }
});

impl_go_json_deserialize!(StorageClassTransitRule);

impl StorageClassTransitRule {
    /// Go `TotalSeconds`: total seconds until the transition.
    #[must_use]
    pub fn total_seconds(&self) -> u64 {
        // Go's unsigned arithmetic wraps modulo 2^N. Use explicit wrapping
        // operations so debug and release builds have the same observable
        // boundary behavior.
        self.after_days
            .wrapping_mul(86_400)
            .wrapping_add(self.after_seconds)
    }
}

pub(crate) fn shared_storage_class_string(
    tier: &str,
    transitions: &GoSharedSlice<StorageClassTransitRule>,
) -> String {
    if transitions.is_empty() {
        return tier.to_owned();
    }
    transitions.with_visible(|rules| build_storage_class_string(tier, rules))
}

/// Go `buildStorageClassString`: the JSON string describing a tier and its
/// transitions (just the tier name when there are none).
///
/// Package-private in Go, where `TableInfo` and `PartitionDefinition` expose
/// it as `StorageClassString`; public here for holders of the same two fields.
pub fn build_storage_class_string(tier: &str, transitions: &[StorageClassTransitRule]) -> String {
    if transitions.is_empty() {
        return tier.to_owned();
    }
    #[derive(Serialize)]
    struct StorageClassInfo<'a> {
        tier: &'a str,
        #[serde(skip_serializing_if = "<[_]>::is_empty")]
        transitions: &'a [StorageClassTransitRule],
    }
    // Go ignores the marshal error (it cannot fail for these types).
    String::from_utf8(
        crate::serde_helpers::to_go_json(&StorageClassInfo { tier, transitions })
            .unwrap_or_default(),
    )
    .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `TestStorageClassTransitionsJSONIncludesAfterSeconds`.
    #[test]
    fn storage_class_transitions_json_includes_after_seconds() {
        for seconds in [0u64, 17] {
            let rules = [StorageClassTransitRule { tier: "IA".to_owned(), after_days: 30, after_seconds: seconds }];
            let json = String::from_utf8(crate::serde_helpers::to_go_json(&rules).unwrap()).unwrap();
            assert_eq!(json, format!(r#"[{{"tier":"IA","after_days":30,"after_seconds":{seconds}}}]"#));
        }
    }

    #[test]
    fn parse_empty_and_valid() {
        // Empty -> default (no storage class).
        let attr = parse_engine_attribute_from_string("").unwrap();
        assert!(attr.storage_class.is_none());
        assert_eq!(
            serde_json::to_string(&attr).unwrap(),
            r#"{"storage_class":null}"#
        );
        assert!(parse_engine_attribute_from_string("null")
            .unwrap()
            .storage_class
            .is_none());

        // Valid JSON with a storage_class sub-document.
        let attr = parse_engine_attribute_from_string(r#"{"storage_class":{"defs":[]}}"#).unwrap();
        assert!(attr.storage_class.is_some());

        // Invalid JSON is an error.
        assert!(parse_engine_attribute_from_string("not json").is_err());
    }

    #[test]
    fn storage_class_retains_raw_message_text_until_go_marshal() {
        let attr = parse_engine_attribute_from_string(
            r#" {"storage_class": { "n":1.00, "dup":1, "dup":2, "text":"<x>" }} "#,
        )
        .unwrap();
        let raw = attr.storage_class.as_ref().unwrap();
        assert_eq!(raw.get(), r#"{ "n":1.00, "dup":1, "dup":2, "text":"<x>" }"#);

        // Go's parent encoder compacts RawMessage whitespace and applies its
        // HTML-safe string escaping while retaining member order, duplicates,
        // and the numeric lexical form.
        assert_eq!(
            String::from_utf8(crate::serde_helpers::to_go_json(&attr).unwrap()).unwrap(),
            r#"{"storage_class":{"n":1.00,"dup":1,"dup":2,"text":"\u003cx\u003e"}}"#
        );

        let explicit_null = parse_engine_attribute_from_string(r#"{"storage_class":null}"#)
            .unwrap()
            .storage_class
            .unwrap();
        assert_eq!(explicit_null.get(), "null");
        assert!(parse_engine_attribute_from_string(" \n null\t ")
            .unwrap()
            .storage_class
            .is_none());
    }

    #[test]
    fn engine_attribute_uses_go_object_member_matching_and_overwrite_order() {
        let missing = parse_engine_attribute_from_string(r#"{"unknown":{"x":1}}"#).unwrap();
        assert!(missing.storage_class.is_none());

        let explicit_null =
            parse_engine_attribute_from_string(r#"{"storage_class":null}"#).unwrap();
        assert_eq!(explicit_null.storage_class.unwrap().get(), "null");

        let duplicate = parse_engine_attribute_from_string(
            r#"{"storage_class":{"first":1},"storage_class":{"last":2}}"#,
        )
        .unwrap();
        assert_eq!(duplicate.storage_class.unwrap().get(), r#"{"last":2}"#);

        // `encoding/json` falls back to Unicode SimpleFold after checking for
        // an exact tag. Both the ordinary case fold and long-s equivalence
        // reach the same unique field, and later members still win.
        let folded = parse_engine_attribute_from_string(
            r#"{"STORAGE_CLASS":1,"\u017ftorage_cla\u017fs":2}"#,
        )
        .unwrap();
        assert_eq!(folded.storage_class.unwrap().get(), "2");

        // A key with a different punctuation pattern is unknown, not folded.
        let punctuation = parse_engine_attribute_from_string(r#"{"storage-class":1}"#).unwrap();
        assert!(punctuation.storage_class.is_none());

        // ParseEngineAttributeFromString returns no partially decoded value on
        // either a top-level type mismatch or a syntax error, exactly like its
        // Go `return nil, err` path.
        assert!(parse_engine_attribute_from_string(r#"[1,2]"#).is_err());
        assert!(parse_engine_attribute_from_string(r#"{"storage_class":1,"later":}"#).is_err());
    }

    #[test]
    fn has_no_scope_def() {
        assert!(StorageClassDef::default().has_no_scope_def());
        for def in [
            StorageClassDef { names_in: vec!["p0".to_owned()], ..Default::default() },
            StorageClassDef { less_than: Some("100".to_owned()), ..Default::default() },
            StorageClassDef { values_in: vec!["1".to_owned()], ..Default::default() },
        ] {
            assert!(!def.has_no_scope_def());
        }
        // Go fills omitted scalar fields with their zero values.
        let transition: StorageClassTransitRule = serde_json::from_str("{}").unwrap();
        assert_eq!(transition, StorageClassTransitRule::default());
    }

    #[test]
    fn raw_message_struct_copies_share_the_go_byte_slice() {
        let attr = parse_engine_attribute_from_string(r#"{"storage_class":1}"#).unwrap();
        let copied = attr.clone();
        let source = attr.storage_class.as_ref().unwrap();
        let alias = copied.storage_class.as_ref().unwrap();
        assert!(source.backing_ptr_eq(alias));
        alias.set_byte(0, b'2');
        assert_eq!(source.get(), "2");
        assert_eq!(
            serde_json::to_string(&attr).unwrap(),
            r#"{"storage_class":2}"#
        );

        alias.set_byte(0, b'x');
        assert!(serde_json::to_string(&attr).is_err());
    }

    #[test]
    fn total_seconds() {
        let r = StorageClassTransitRule {
            tier: "IA".to_owned(),
            after_days: 2,
            after_seconds: 30,
        };
        assert_eq!(r.total_seconds(), 2 * 86400 + 30);

        // Boundary mutation: ordinary `*`/`+` would panic in a debug build,
        // while Go's uint arithmetic wraps.
        let overflow = StorageClassTransitRule {
            after_days: u64::MAX,
            after_seconds: u64::MAX,
            ..Default::default()
        };
        assert_eq!(
            overflow.total_seconds(),
            u64::MAX.wrapping_mul(86_400).wrapping_add(u64::MAX)
        );
    }

    #[test]
    fn build_storage_class_string_cases() {
        // No transitions -> just the tier name.
        assert_eq!(build_storage_class_string("STANDARD", &[]), "STANDARD");
        // With transitions -> a JSON object carrying them.
        let s = build_storage_class_string(
            "STANDARD",
            &[StorageClassTransitRule {
                tier: "IA".to_owned(),
                after_days: 30,
                after_seconds: 0,
            }],
        );
        assert!(s.contains("\"tier\":\"STANDARD\""));
        assert!(s.contains("\"transitions\""));
        assert!(s.contains("\"tier\":\"IA\""));
        // Go master (c767f6fd8c0) marshals after_seconds even when zero.
        assert!(s.contains("\"after_seconds\":0"));

        assert_eq!(
            build_storage_class_string("<&>", &[StorageClassTransitRule::default()]),
            r#"{"tier":"\u003c\u0026\u003e","transitions":[{"tier":"","after_days":0,"after_seconds":0}]}"#
        );
    }
}
