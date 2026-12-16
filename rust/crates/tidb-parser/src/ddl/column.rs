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

//! Shared CREATE/ALTER column-definition envelope parsing.
//!
//! Column-option grammar is split into sibling leaves beneath `ddl/column/`:
//! dispatch in `options`, generated-column grammar in `generated`, and the
//! DDL-only DEFAULT/ON UPDATE time family in `time`. This envelope stays
//! shared by CREATE and ALTER column definitions.

use tidb_ast::{ColumnDef, ColumnOption, ColumnType, InlineKeyOption};
use tidb_lexer::kw;
use tidb_lexer::TokenKind;

use crate::{PResult, Parser};

use super::field_type::{
    canonical_field_charset, normalize_binary_charset, type_rejects_charset,
    type_supports_string_options,
};

impl<'sql> Parser<'sql> {
    /// Parses Go's shared `HandParser.parseColumnDef` envelope:
    /// `name type [options...]`. CREATE TABLE and every column-bearing ALTER
    /// action use this exact routine, so neither statement family owns a
    /// duplicate implementation.
    pub(super) fn parse_column_def(&mut self) -> PResult<ColumnDef> {
        let mut path = self.parse_name_path()?;
        let name = path.pop().expect("parse_name_path always has one segment");
        self.parse_column_def_after_name_with_qualifier(name.to_string(), path)
    }

    /// Parses the shared column type/options tail after the source name.
    fn parse_column_def_after_name_with_qualifier(
        &mut self,
        name: String,
        qualifier: tidb_ast::NamePath,
    ) -> PResult<ColumnDef> {
        // Go handles `SERIAL` before `parseFieldType`: it is a column
        // definition macro, not a real type. Retain its three injected
        // options in source order, then parse any ordinary option tail.
        if self.is_kw(kw::SERIAL) {
            self.advance();
            let mut options = vec![
                ColumnOption::NotNull,
                ColumnOption::AutoIncrement,
                ColumnOption::InlineKey(InlineKeyOption::unique(false)),
            ];
            options.extend(self.parse_column_options()?);
            return Ok(ColumnDef {
                qualifier,
                name,
                ty: ColumnType {
                    name: "BIGINT".to_owned(),
                    args: Vec::new(),
                    unsigned: true,
                    zerofill: false,
                    binary: false,
                    charset: None,
                },
                options,
            });
        }
        let mut ty = self.parse_column_type()?;
        // Direct port of `parseStringOptions`: BINARY may come before a
        // charset clause or trail it, and `CHARACTER SET binary` canonicalizes
        // a character family to its binary storage type. These modifiers are
        // grammar-owned by the field type, so consume them before ordinary
        // column options such as NOT NULL and COLLATE.
        let supports_string_options = type_supports_string_options(&ty.name);
        // Go's `parseStringOptions` has two terminal alternatives.  `BYTE`
        // changes the storage type and returns immediately; `ASCII` installs
        // LATIN1 and also returns immediately.  In particular, neither may
        // consume a following charset or a second field-type `BINARY`.
        // Keep that boundary explicit instead of letting the common modifier
        // tail accidentally accept combinations the Go parser rejects.
        let terminal_string_option = if supports_string_options && self.is_kw(kw::BYTE) {
            self.advance();
            ty.charset = Some("BINARY".to_owned());
            normalize_binary_charset(&mut ty);
            true
        } else if supports_string_options && self.is_kw(kw::ASCII) {
            // Go's ASCII branch returns immediately from parseStringOptions:
            // it is latin1 and does not consume a following BINARY token.
            self.advance();
            ty.charset = Some("LATIN1".to_owned());
            true
        } else if supports_string_options && self.is_kw(kw::UNICODE) {
            self.advance();
            return Err(self.err_coded(
                &crate::parser_errors::ERR_UNKNOWN_CHARACTER_SET,
                "Unknown character set: 'ucs2'",
            ));
        } else if supports_string_options && self.is_kw(kw::BINARY) {
            self.advance();
            ty.binary = true;
            false
        } else {
            false
        };
        if !terminal_string_option {
            if self.accept_column_charset_kw() {
                if !type_supports_string_options(&ty.name) || type_rejects_charset(&ty.name) {
                    return Err(self.err_here("column type does not allow CHARACTER SET"));
                }
                let raw = if self.peek().kind == TokenKind::Str {
                    self.bumped_string()
                } else {
                    self.parse_charset_name()?
                };
                // Go `parseCharsetName`: `charset.GetCharsetInfo`, else the
                // parse fails with `ErrUnknownCharacterSet` (`[parser:1115]
                // Unknown character set: 'utf16'`) naming the written token.
                let charset = canonical_field_charset(&raw).ok_or_else(|| {
                    self.err_coded(
                        &crate::parser_errors::ERR_UNKNOWN_CHARACTER_SET,
                        &format!("Unknown character set: '{raw}'"),
                    )
                })?;
                ty.charset = Some(charset.to_ascii_uppercase());
                if ty.charset.as_deref() == Some("BINARY") {
                    normalize_binary_charset(&mut ty);
                }
            }
            if supports_string_options && self.is_kw(kw::BINARY) {
                self.advance();
                if !type_rejects_charset(&ty.name) {
                    ty.binary = true;
                }
            }
        }
        let options = self.parse_column_options()?;
        Ok(ColumnDef {
            qualifier,
            name,
            ty,
            options,
        })
    }

    /// Go's `CharsetKw`: `CHARACTER SET`, `CHARSET`, or `CHAR SET`.
    fn accept_column_charset_kw(&mut self) -> bool {
        if self.is_kw(kw::CHARSET) {
            self.advance();
            return true;
        }
        if (self.is_kw(kw::CHARACTER) || self.is_kw(kw::CHAR)) && self.is_kw_at(1, kw::SET) {
            self.advance();
            self.advance();
            return true;
        }
        false
    }
}
