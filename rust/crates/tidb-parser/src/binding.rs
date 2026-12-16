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

//! SQL-binding grammar translated from `pkg/parser/binding_parser.go` and its
//! CREATE/DROP/SET/SHOW dispatch branches.

use tidb_ast::{
    BindingScope, BindingStatementTarget, BindingStatus, BindingValue, CreateBindingSource,
    CreateBindingStmt, DropBindingStmt, DropBindingTarget, SetBindingStmt, SetBindingTarget,
    Stmt,
};
use tidb_lexer::TokenKind;
use tidb_lexer::kw;

use crate::{PResult, Parser};

impl<'sql> Parser<'sql> {
    /// Consumes the optional scope between a binding command and `BINDING`.
    /// Go treats an omitted scope as SESSION and makes it explicit on restore.
    fn parse_binding_scope(&mut self) -> BindingScope {
        if self.is_kw(kw::GLOBAL) {
            self.advance();
            BindingScope::Global
        } else {
            if self.is_kw(kw::SESSION) {
                self.advance();
            }
            BindingScope::Session
        }
    }

    /// Parses a digest list which, in Go, accepts only a string literal or a
    /// user variable. This must not reuse expression parsing: accepting a
    /// computed expression would add a binding grammar form TiDB does not
    /// support.
    fn parse_binding_values(&mut self) -> PResult<Vec<BindingValue>> {
        let mut values = Vec::new();
        loop {
            if !matches!(self.peek().kind, TokenKind::Str | TokenKind::UserVar) {
                break;
            }
            values.push(self.parse_binding_value()?);
            if !self.is_op(",") {
                break;
            }
            self.advance();
        }
        Ok(values)
    }

    fn parse_binding_value(&mut self) -> PResult<BindingValue> {
        let token = self.peek().clone();
        match token.kind {
            TokenKind::Str => {
                self.advance();
                Ok(BindingValue::String(self.decode_string(&token.text)))
            }
            TokenKind::UserVar => {
                self.advance();
                Ok(BindingValue::UserVar(self.decode_at_name(&token.text)))
            }
            _ => Err(self.err_here("expected a string or @variable binding digest")),
        }
    }

    /// Parses the statement payload owned by a SQL binding. The Go parser
    /// calls its ordinary statement parser here; semantic bindability checks
    /// belong to preprocessing, not this grammar boundary.
    fn parse_binding_statement(&mut self) -> PResult<Box<Stmt>> {
        let start = self.peek().offset;
        let mut statement = self.parse_statement()?;
        let end = if self.at_eof() {
            self.source.len()
        } else {
            self.peek().offset
        };
        if end > start {
            let (encoding, text) =
                self.source_text(self.source[start..end].trim_end_matches([';', ' ', '\t', '\n']));
            statement.set_text(encoding, text);
        }
        Ok(Box::new(statement))
    }

    /// Direct translation of Go's `parseCreateBindingStmt` plus CREATE's
    /// scope dispatch. Nested SQL uses the ordinary statement parser—never a
    /// raw-text compatibility path—so unsupported inner statements remain
    /// unsupported.
    pub(crate) fn parse_create_binding(&mut self) -> PResult<CreateBindingStmt> {
        self.expect_kw(kw::CREATE)?;
        let scope = self.parse_binding_scope();
        self.expect_kw(kw::BINDING)?;

        let source = if self.is_kw(kw::FOR) {
            self.advance();
            let origin = self.parse_binding_statement()?;
            self.expect_kw(kw::USING)?;
            let hinted = self.parse_binding_statement()?;
            CreateBindingSource::Statement {
                target: BindingStatementTarget {
                    origin,
                    hinted: Some(hinted),
                },
            }
        } else if self.is_kw(kw::FROM) {
            self.advance();
            self.advance(); // Go consumes the HISTORY slot without validating it.
            self.expect_kw(kw::USING)?;
            // `PLAN` and `DIGEST` are optional keywords in Go's hand parser.
            if self.is_kw(kw::PLAN) {
                self.advance();
            }
            if self.is_kw(kw::DIGEST) {
                self.advance();
            }
            CreateBindingSource::History {
                plan_digests: self.parse_binding_values()?,
            }
        } else if self.is_kw(kw::USING) {
            self.advance();
            let hinted = self.parse_binding_statement()?;
            // Go's wildcard form stores the same statement as both origin and
            // hint, then restores the canonical explicit `FOR ... USING ...`.
            CreateBindingSource::Statement {
                target: BindingStatementTarget {
                    origin: hinted.clone(),
                    hinted: Some(hinted),
                },
            }
        } else {
            // The zero-value Go AST restores through its history branch.
            CreateBindingSource::History {
                plan_digests: Vec::new(),
            }
        };

        Ok(CreateBindingStmt { scope, source })
    }

    /// Direct translation of Go's `parseDropBindingStmt` plus DROP's scope
    /// dispatch.
    pub(crate) fn parse_drop_binding(&mut self) -> PResult<DropBindingStmt> {
        self.expect_kw(kw::DROP)?;
        let scope = self.parse_binding_scope();
        self.expect_kw(kw::BINDING)?;
        let target = if self.is_kw(kw::FOR) {
            self.advance();
            if self.is_kw(kw::SQL) {
                self.advance();
                self.advance(); // Go consumes the DIGEST slot without validating it.
                DropBindingTarget::SqlDigests(self.parse_binding_values()?)
            } else {
                let origin = self.parse_binding_statement()?;
                let hinted = if self.is_kw(kw::USING) {
                    self.advance();
                    Some(self.parse_binding_statement()?)
                } else {
                    None
                };
                DropBindingTarget::Statement(BindingStatementTarget { origin, hinted })
            }
        } else {
            // The zero-value Go AST restores as an empty SQL-digest target.
            DropBindingTarget::SqlDigests(Vec::new())
        };

        Ok(DropBindingStmt { scope, target })
    }

    /// Direct translation of Go's `parseSetBindingStmt` branch.
    pub(crate) fn parse_set_binding_stmt(&mut self) -> PResult<SetBindingStmt> {
        self.expect_kw(kw::SET)?;
        self.expect_kw(kw::BINDING)?;
        let status = if self.is_kw(kw::ENABLED) {
            self.advance();
            BindingStatus::Enabled
        } else if self.is_kw(kw::DISABLED) {
            self.advance();
            BindingStatus::Disabled
        } else {
            return Err(self.err_here("expected ENABLED or DISABLED after SET BINDING"));
        };
        self.expect_kw(kw::FOR)?;

        let target = if self.is_kw(kw::SQL) && self.is_kw_at(1, kw::DIGEST) {
            self.advance();
            self.advance();
            let token = self.peek().clone();
            if token.kind != TokenKind::Str {
                return Err(self.err_here("expected a string SQL digest"));
            }
            self.advance();
            SetBindingTarget::SqlDigest(self.decode_string(&token.text))
        } else {
            let origin = self.parse_binding_statement()?;
            let hinted = if self.is_kw(kw::USING) {
                self.advance();
                Some(self.parse_binding_statement()?)
            } else {
                None
            };
            SetBindingTarget::Statement(BindingStatementTarget { origin, hinted })
        };

        Ok(SetBindingStmt { status, target })
    }

    /// Direct translation of the `BINDINGS` arm in Go's
    /// `parseShowScopedStmt`, including its shared LIKE/WHERE grammar.
    pub(crate) fn parse_show_bindings(&mut self) -> PResult<tidb_ast::ShowStmt> {
        self.expect_kw(kw::SHOW)?;
        let mut show = tidb_ast::ShowStmt::new(tidb_ast::ShowStmtType::Bindings);
        show.global_scope = self.parse_binding_scope() == BindingScope::Global;
        self.expect_token_literal("BINDINGS")?;
        self.parse_show_like_or_where(&mut show)?;
        Ok(show)
    }
}
