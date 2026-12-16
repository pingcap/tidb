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

//! Shared `CREATE`/`ALTER TABLE` column-option dispatcher.
//!
//! This is the source-owned Rust leaf for Go
//! `HandParser.parseColumnOptions`. It dispatches to the narrower default,
//! generated/time, CHECK, reference, and inline-key leaves rather than
//! copying their grammar into a broad table parser.

use tidb_ast::{AutoRandomOption, ColumnFormat, ColumnOption, ColumnStorage, InlineKeyOption};
use tidb_lexer::kw;
use tidb_charset::collation_name;
use tidb_lexer::TokenKind;

use crate::{is_ident_like_name, PResult, Parser};

impl<'sql> Parser<'sql> {
    /// Direct Go port of `HandParser.parseColumnOptions`, after the column
    /// type is consumed. The ordered loop is intentional: duplicate and
    /// repeated options remain AST-visible exactly as Go leaves them.
    pub(super) fn parse_column_options(&mut self) -> PResult<Vec<ColumnOption>> {
        let mut options = Vec::new();
        loop {
            let option = if self.is_kw(kw::NOT) {
                self.advance();
                self.expect_kw(kw::NULL)?;
                ColumnOption::NotNull
            } else if self.is_kw(kw::NULL) {
                self.advance();
                ColumnOption::Null
            } else if self.is_kw(kw::PRIMARY) || self.is_kw(kw::KEY) || self.is_kw(kw::UNIQUE) {
                self.parse_inline_key_option()?
            } else if self.is_kw(kw::AUTO_INCREMENT) {
                self.advance();
                ColumnOption::AutoIncrement
            } else if self.is_kw(kw::SERIAL) {
                // Go's option-level `SERIAL DEFAULT VALUE` is a macro that
                // injects these two entries before the current UNIQUE entry.
                // Keep their written source order rather than collapsing it
                // into a synthetic type or execution-only flag.
                self.advance();
                self.expect_kw(kw::DEFAULT)?;
                self.expect_kw(kw::VALUE)?;
                options.push(ColumnOption::NotNull);
                options.push(ColumnOption::AutoIncrement);
                ColumnOption::InlineKey(InlineKeyOption::unique(false))
            } else if self.is_kw(kw::DEFAULT) {
                self.advance();
                ColumnOption::Default(self.parse_column_default_expression()?)
            } else if self.is_kw(kw::AS) || self.is_kw(kw::GENERATED) {
                self.parse_generated_or_mariadb_row_option()?
            } else if self.is_kw(kw::ON) {
                self.advance();
                self.expect_kw(kw::UPDATE)?;
                ColumnOption::OnUpdate(self.parse_now_sym_option_fraction()?)
            } else if self.is_kw(kw::COMMENT) {
                self.advance();
                let token = self.peek().clone();
                if token.kind != TokenKind::Str {
                    return Err(self.err_here("expected a string literal after COMMENT"));
                }
                self.advance();
                ColumnOption::Comment(self.decode_string(&token.text))
            } else if self.is_kw(kw::SECONDARY_ENGINE_ATTRIBUTE) {
                self.advance();
                self.accept_optional_equals();
                let token = self.peek().clone();
                if token.kind != TokenKind::Str {
                    return Err(
                        self.err_here("expected a string literal after SECONDARY_ENGINE_ATTRIBUTE")
                    );
                }
                self.advance();
                ColumnOption::SecondaryEngineAttribute(self.decode_string(&token.text))
            } else if self.is_kw(kw::COLLATE) {
                // Go's yacc action checks `HasCollateOption` only in the
                // base/first-option production.  Consequently a duplicate
                // COLLATE is rejected when the first option is COLLATE, but
                // remains source-valid when an earlier option (for example
                // NOT NULL) precedes both COLLATE clauses.  Consume and
                // validate the collation name before reporting the duplicate,
                // matching Go's post-name error boundary.
                let duplicate_first_option =
                    matches!(options.first(), Some(ColumnOption::Collate(_)));
                self.advance();
                // Go's ColumnOption `CollationName` accepts StringName, so a
                // quoted collation (for example `COLLATE 'binary'`) follows
                // the same restore path as its bare identifier spelling.
                let name = if self.peek().kind == TokenKind::Str {
                    self.bumped_string()
                } else {
                    self.parse_charset_name()?
                };
                let collation = collation_name(&name).ok_or_else(|| {
                    self.err_coded(
                        &tidb_charset::charset_errors::ERR_UNKNOWN_COLLATION,
                        &format!("Unknown collation: '{name}'"),
                    )
                })?;
                if duplicate_first_option {
                    return Err(self.err_here("Multiple COLLATE clauses"));
                }
                ColumnOption::Collate(collation.to_owned())
            } else if self.is_kw(kw::CHECK) {
                self.advance();
                let (check, injected_not_null) = self.parse_check_constraint(None, true)?;
                options.push(ColumnOption::Check(check));
                if injected_not_null {
                    options.push(ColumnOption::NotNull);
                }
                continue;
            } else if self.is_kw(kw::CONSTRAINT)
                && (self.is_kw_at(1, kw::CHECK)
                    || (is_ident_like_name(self.peek_n(1)) && self.is_kw_at(2, kw::CHECK)))
            {
                // A non-CHECK `CONSTRAINT` belongs to the enclosing table
                // grammar. Do not consume it merely because a column option
                // loop happens to be active.
                self.advance();
                let name = if self.is_kw(kw::CHECK) {
                    None
                } else {
                    Some(self.bump().text.into_owned())
                };
                self.expect_kw(kw::CHECK)?;
                let (check, injected_not_null) = self.parse_check_constraint(name, true)?;
                options.push(ColumnOption::Check(check));
                if injected_not_null {
                    options.push(ColumnOption::NotNull);
                }
                continue;
            } else if self.is_kw(kw::REFERENCES) {
                ColumnOption::Reference(self.parse_foreign_key_reference()?)
            } else if self.is_kw(kw::COLUMN_FORMAT) {
                self.advance();
                ColumnOption::ColumnFormat(self.parse_column_format()?)
            } else if self.is_kw(kw::STORAGE) {
                self.advance();
                // Go records a warning after this parse. Rust deliberately
                // has no parser warning channel, so retain the exact AST
                // payload without inventing a separate runtime side effect.
                ColumnOption::Storage(self.parse_column_storage()?)
            } else if self.is_kw(kw::AUTO_RANDOM) {
                self.advance();
                ColumnOption::AutoRandom(self.parse_auto_random_option()?)
            } else {
                break;
            };
            options.push(option);
        }
        self.validate_generated_column_options(&options)?;
        Ok(options)
    }

    fn parse_column_format(&mut self) -> PResult<ColumnFormat> {
        if self.is_kw(kw::DEFAULT) {
            self.advance();
            Ok(ColumnFormat::Default)
        } else if self.is_kw(kw::FIXED) {
            self.advance();
            Ok(ColumnFormat::Fixed)
        } else if self.is_kw(kw::DYNAMIC) {
            self.advance();
            Ok(ColumnFormat::Dynamic)
        } else {
            Err(self.err_here("expected DEFAULT, FIXED, or DYNAMIC after COLUMN_FORMAT"))
        }
    }

    fn parse_column_storage(&mut self) -> PResult<ColumnStorage> {
        if self.is_kw(kw::DEFAULT) {
            self.advance();
            Ok(ColumnStorage::Default)
        } else if self.is_kw(kw::DISK) {
            self.advance();
            Ok(ColumnStorage::Disk)
        } else if self.is_kw(kw::MEMORY) {
            self.advance();
            Ok(ColumnStorage::Memory)
        } else {
            Err(self.err_here("expected DEFAULT, DISK, or MEMORY after STORAGE"))
        }
    }

    fn parse_auto_random_option(&mut self) -> PResult<AutoRandomOption> {
        let mut option = AutoRandomOption {
            shard_bits: None,
            range_bits: None,
        };
        if !self.is_op("(") {
            return Ok(option);
        }
        self.advance();
        option.shard_bits = Some(self.parse_auto_random_bits("shard bits")?);
        if self.is_op(",") {
            self.advance();
            option.range_bits = Some(self.parse_auto_random_bits("range bits")?);
        }
        self.expect_op(")")?;
        Ok(option)
    }

    fn parse_auto_random_bits(&mut self, name: &str) -> PResult<u64> {
        let token = self.peek().clone();
        if token.kind != TokenKind::IntLit {
            return Err(self.err_here(&format!("expected AUTO_RANDOM {name} integer")));
        }
        self.advance();
        token
            .text
            .parse()
            .map_err(|_| self.err_here("AUTO_RANDOM integer is out of range"))
    }
}
