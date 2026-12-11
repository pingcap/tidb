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

//! Go `nameroute/router.go`.

use std::collections::HashMap;

use sha2::Digest;
use tidb_ast::CiString;
use tidb_mysql::consts::{MaxDatabaseNameLength, MaxTableNameLength};

use super::parser::{parse_rules, validate_identifier};
use crate::errors::{self, Result};

/// Go `ObjectName`: a schema when `table` is empty, or a table otherwise.
#[derive(Clone, Debug, Default)]
pub struct ObjectName {
    /// Go `Schema`.
    pub schema: CiString,
    /// Go `Table`.
    pub table: CiString,
}

impl ObjectName {
    /// Go `IsTable`.
    #[must_use]
    pub fn is_table(&self) -> bool {
        !self.table.original().is_empty()
    }
}

/// Go `Rule`: maps one exact source schema or table to one exact target.
#[derive(Clone, Debug)]
pub struct Rule {
    /// Go `Source`.
    pub source: ObjectName,
    /// Go `Target`.
    pub target: ObjectName,
}

/// Go `Router`: applies exact rules to original source names. Table rules
/// take precedence over schema rules, and a [`Router::route`] call never
/// routes its result again.
#[derive(Debug)]
pub struct Router {
    rules: Vec<Rule>,
    schema_rules: HashMap<String, ObjectName>,
    table_rules: HashMap<ObjectKey, ObjectName>,
    canonical_rules: Vec<String>,
    fingerprint: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ObjectKey {
    schema: String,
    table: String,
}

/// Go `Parse`: parses and validates rename specifications.
///
/// # Errors
/// A specification is malformed, or the rules conflict.
pub fn parse<S: AsRef<str>>(specs: &[S]) -> Result<Router> {
    new(parse_rules(specs)?)
}

/// Go `New`: validates rules and creates a router.
///
/// # Errors
/// A rule names an invalid object, or two rules share a source or target,
/// or a rule maps an object to itself.
pub fn new(rules: Vec<Rule>) -> Result<Router> {
    let mut normalized = Vec::with_capacity(rules.len());
    let mut sources: HashMap<ObjectKey, usize> = HashMap::with_capacity(rules.len());
    let mut targets: HashMap<ObjectKey, usize> = HashMap::with_capacity(rules.len());

    for (i, rule) in rules.iter().enumerate() {
        let normalized_rule = normalize_rule(rule)
            .map_err(|err| errors::errorf(format!("invalid rename rule {}: {err}", i + 1)))?;
        let source_key = key_of(&normalized_rule.source);
        if let Some(previous) = sources.get(&source_key) {
            return Err(errors::errorf(format!(
                "rename rules {} and {} have duplicate source {}",
                previous + 1,
                i + 1,
                format_object(&normalized_rule.source)
            )));
        }
        let target_key = key_of(&normalized_rule.target);
        if let Some(previous) = targets.get(&target_key) {
            return Err(errors::errorf(format!(
                "rename rules {} and {} have duplicate target {}",
                previous + 1,
                i + 1,
                format_object(&normalized_rule.target)
            )));
        }
        if source_key == target_key {
            return Err(errors::errorf(format!(
                "rename rule {} maps {} to itself",
                i + 1,
                format_object(&normalized_rule.source)
            )));
        }
        sources.insert(source_key, i);
        targets.insert(target_key, i);
        normalized.push(normalized_rule);
    }

    let mut schema_rules = HashMap::new();
    let mut table_rules = HashMap::new();
    for rule in &normalized {
        if rule.source.is_table() {
            table_rules.insert(key_of(&rule.source), rule.target.clone());
        } else {
            schema_rules.insert(
                rule.source.schema.lowercase().to_owned(),
                rule.target.clone(),
            );
        }
    }
    let canonical_rules = canonicalize(&normalized);
    let fingerprint = fingerprint(&canonical_rules);
    Ok(Router {
        rules: normalized,
        schema_rules,
        table_rules,
        canonical_rules,
        fingerprint,
    })
}

impl Router {
    /// Go `Rules`: a copy of the normalized rules.
    #[must_use]
    pub fn rules(&self) -> Vec<Rule> {
        self.rules.clone()
    }

    /// Go `Route`: applies at most one rule to the original source name. It
    /// returns the source unchanged when no rule matches.
    #[must_use]
    pub fn route(&self, schema: &CiString, table: &CiString) -> (CiString, CiString, bool) {
        if !table.original().is_empty() {
            let key = ObjectKey {
                schema: schema.lowercase().to_owned(),
                table: table.lowercase().to_owned(),
            };
            if let Some(target) = self.table_rules.get(&key) {
                return (target.schema.clone(), target.table.clone(), true);
            }
        }
        if let Some(target) = self.schema_rules.get(schema.lowercase()) {
            return (target.schema.clone(), table.clone(), true);
        }
        (schema.clone(), table.clone(), false)
    }

    /// Go `ValidateTargets`: a concrete set of source objects has unique
    /// targets after routing. This also detects a renamed object colliding
    /// with an unchanged object in the restore set.
    ///
    /// # Errors
    /// An object is invalid, or two sources route to one target.
    pub fn validate_targets(&self, objects: &[ObjectName]) -> Result<()> {
        let mut targets: HashMap<ObjectKey, ObjectName> = HashMap::with_capacity(objects.len());
        let mut seen_sources = std::collections::HashSet::with_capacity(objects.len());
        for object in objects {
            let normalized = normalize_object(object)
                .map_err(|err| errors::errorf(format!("invalid restore object: {err}")))?;
            let source_key = key_of(&normalized);
            if !seen_sources.insert(source_key) {
                continue;
            }

            let (target_schema, target_table, _) =
                self.route(&normalized.schema, &normalized.table);
            let target = ObjectName {
                schema: target_schema,
                table: target_table,
            };
            let target_key = key_of(&target);
            if let Some(previous) = targets.get(&target_key) {
                return Err(errors::errorf(format!(
                    "source objects {} and {} conflict at target {}",
                    format_object(previous),
                    format_object(&normalized),
                    format_object(&target)
                )));
            }
            targets.insert(target_key, normalized);
        }
        Ok(())
    }

    /// Go `CanonicalRules`: an order-independent, unambiguous
    /// representation of the rules suitable for persistence in restore
    /// configuration.
    #[must_use]
    pub fn canonical_rules(&self) -> Vec<String> {
        self.canonical_rules.clone()
    }

    /// Go `Fingerprint`: an order-independent SHA-256 fingerprint of the
    /// rules.
    #[must_use]
    pub fn fingerprint(&self) -> [u8; 32] {
        self.fingerprint
    }
}

fn normalize_rule(rule: &Rule) -> std::result::Result<Rule, String> {
    let source = normalize_object(&rule.source).map_err(|err| format!("invalid source: {err}"))?;
    let target = normalize_object(&rule.target).map_err(|err| format!("invalid target: {err}"))?;
    if source.is_table() != target.is_table() {
        return Err("source and target must both name a schema or both name a table".to_owned());
    }
    Ok(Rule { source, target })
}

fn normalize_object(object: &ObjectName) -> std::result::Result<ObjectName, String> {
    validate_identifier(object.schema.original(), MaxDatabaseNameLength)
        .map_err(|err| format!("invalid schema name: {err}"))?;
    let schema = CiString::from_utf8(object.schema.original());
    if object.table.original().is_empty() {
        return Ok(ObjectName {
            schema,
            table: CiString::default(),
        });
    }
    validate_identifier(object.table.original(), MaxTableNameLength)
        .map_err(|err| format!("invalid table name: {err}"))?;
    Ok(ObjectName {
        schema,
        table: CiString::from_utf8(object.table.original()),
    })
}

fn key_of(object: &ObjectName) -> ObjectKey {
    ObjectKey {
        schema: object.schema.lowercase().to_owned(),
        table: object.table.lowercase().to_owned(),
    }
}

fn canonicalize(rules: &[Rule]) -> Vec<String> {
    let mut canonical: Vec<String> = rules
        .iter()
        .map(|rule| {
            format!(
                "{}:{}",
                format_object(&rule.source),
                format_object(&rule.target)
            )
        })
        .collect();
    canonical.sort();
    canonical
}

fn fingerprint(canonical: &[String]) -> [u8; 32] {
    let mut hash = sha2::Sha256::new();
    for rule in canonical {
        hash.update((rule.len() as u64).to_be_bytes());
        hash.update(rule.as_bytes());
    }
    hash.finalize().into()
}

/// Go `formatObject`.
pub(crate) fn format_object(object: &ObjectName) -> String {
    let mut formatted = quote_identifier(object.schema.original());
    if object.is_table() {
        formatted.push('.');
        formatted.push_str(&quote_identifier(object.table.original()));
    }
    formatted
}

fn quote_identifier(identifier: &str) -> String {
    format!("`{}`", identifier.replace('`', "``"))
}
