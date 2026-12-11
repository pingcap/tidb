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

//! Go `nameroute/parser.go`. Rust strings are valid UTF-8, so Go's
//! invalid-UTF-8 rejections have no input to reject.

use tidb_ast::CiString;
use tidb_go_strconv::{quote_bytes, quote_rune};
use tidb_mysql::consts::{MaxDatabaseNameLength, MaxTableNameLength};

use super::router::{ObjectName, Rule};
use crate::errors::{self, Result};

/// Go `ParseRules`: parses rename specifications in either schema or table
/// form. A specification has the form `source:target` or
/// `source_schema.source_table:target_schema.target_table`. Identifiers may
/// be quoted with MySQL backticks; a backtick inside a quoted identifier is
/// escaped by doubling it.
///
/// # Errors
/// A specification is malformed.
pub fn parse_rules<S: AsRef<str>>(specs: &[S]) -> Result<Vec<Rule>> {
    let mut rules = Vec::with_capacity(specs.len());
    for (i, spec) in specs.iter().enumerate() {
        let spec = spec.as_ref();
        let mut parser = SpecParser {
            input: spec,
            pos: 0,
        };
        let rule = parser.parse_rule().map_err(|err| {
            errors::errorf(format!(
                "invalid rename rule {} {}: {err}",
                i + 1,
                quote_bytes(spec.as_bytes())
            ))
        })?;
        rules.push(rule);
    }
    Ok(rules)
}

struct SpecParser<'a> {
    input: &'a str,
    pos: usize,
}

impl SpecParser<'_> {
    fn parse_rule(&mut self) -> std::result::Result<Rule, String> {
        self.skip_spaces();
        let source = self
            .parse_object_name()
            .map_err(|err| format!("invalid source: {err}"))?;
        self.skip_spaces();
        if !self.consume(b':') {
            return Err(format!("expected ':' at byte {}", self.pos));
        }
        self.skip_spaces();
        let target = self
            .parse_object_name()
            .map_err(|err| format!("invalid target: {err}"))?;
        self.skip_spaces();
        if self.pos != self.input.len() {
            return Err(format!(
                "unexpected character {} at byte {}",
                quote_rune(char::from(self.input.as_bytes()[self.pos])),
                self.pos
            ));
        }
        if source.is_table() != target.is_table() {
            return Err(
                "source and target must both name a schema or both name a table".to_owned(),
            );
        }
        Ok(Rule { source, target })
    }

    fn parse_object_name(&mut self) -> std::result::Result<ObjectName, String> {
        let schema = self.parse_identifier(MaxDatabaseNameLength)?;
        self.skip_spaces();
        if !self.consume(b'.') {
            return Ok(ObjectName {
                schema: CiString::from_utf8(&schema),
                table: CiString::default(),
            });
        }
        self.skip_spaces();
        let table = self.parse_identifier(MaxTableNameLength)?;
        Ok(ObjectName {
            schema: CiString::from_utf8(&schema),
            table: CiString::from_utf8(&table),
        })
    }

    fn parse_identifier(&mut self, max_length: usize) -> std::result::Result<String, String> {
        if self.pos >= self.input.len() {
            return Err(format!("expected identifier at byte {}", self.pos));
        }
        if self.input.as_bytes()[self.pos] == b'`' {
            return self.parse_quoted_identifier(max_length);
        }

        let start = self.pos;
        while let Some(r) = self.input[self.pos..].chars().next() {
            if r == '.' || r == ':' || r.is_whitespace() {
                break;
            }
            if !is_unquoted_identifier_rune(r) {
                return Err(format!(
                    "character {} at byte {} must be inside backticks",
                    quote_rune(r),
                    self.pos
                ));
            }
            self.pos += r.len_utf8();
        }
        if self.pos == start {
            return Err(format!("expected identifier at byte {}", self.pos));
        }
        let identifier = &self.input[start..self.pos];
        validate_identifier(identifier, max_length)?;
        Ok(identifier.to_owned())
    }

    fn parse_quoted_identifier(
        &mut self,
        max_length: usize,
    ) -> std::result::Result<String, String> {
        let start = self.pos;
        self.pos += 1;
        let mut result = String::with_capacity(16);
        while let Some(r) = self.input[self.pos..].chars().next() {
            if r == '`' {
                if self.input.as_bytes().get(self.pos + 1) == Some(&b'`') {
                    result.push('`');
                    self.pos += 2;
                    continue;
                }
                self.pos += 1;
                validate_identifier(&result, max_length)?;
                return Ok(result);
            }
            result.push(r);
            self.pos += r.len_utf8();
        }
        Err(format!(
            "unterminated quoted identifier starting at byte {start}"
        ))
    }

    fn skip_spaces(&mut self) {
        while let Some(r) = self.input[self.pos..].chars().next() {
            if !r.is_whitespace() {
                return;
            }
            self.pos += r.len_utf8();
        }
    }

    fn consume(&mut self, ch: u8) -> bool {
        if self.input.as_bytes().get(self.pos) != Some(&ch) {
            return false;
        }
        self.pos += 1;
        true
    }
}

/// Go `isUnquotedIdentifierRune`.
fn is_unquoted_identifier_rune(r: char) -> bool {
    if !r.is_ascii() {
        return !r.is_whitespace() && !r.is_control();
    }
    r.is_ascii_alphanumeric() || r == '_' || r == '$'
}

/// Go `validateIdentifier`.
pub(super) fn validate_identifier(
    identifier: &str,
    max_length: usize,
) -> std::result::Result<(), String> {
    if identifier.is_empty() {
        return Err("identifier must not be empty".to_owned());
    }
    if identifier.contains('\0') {
        return Err("identifier must not contain NUL".to_owned());
    }
    if identifier
        .chars()
        .next_back()
        .is_some_and(char::is_whitespace)
    {
        return Err("identifier must not end with whitespace".to_owned());
    }
    if identifier.chars().count() > max_length {
        return Err(format!(
            "identifier {} exceeds the maximum length of {max_length} characters",
            quote_bytes(identifier.as_bytes())
        ));
    }
    Ok(())
}
