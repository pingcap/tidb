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

//! The SQL-binding productions of Go `pkg/parser/parser.y`:
//! `CreateBindingStmt`, `DropBindingStmt`, `SetBindingStmt` and the
//! `BINDINGS` arm of `ShowStmt`.

use tidb_ast::{
    BindingScope, BindingStatementTarget, BindingStatus, BindingValue, CreateBindingSource,
    CreateBindingStmt, DmlStmt, DropBindingStmt, DropBindingTarget, SetBindingStmt, SetBindingTarget,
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

    /// Go `StringLitOrUserVariableList`: one or more string literals or user
    /// variables, never a computed expression.
    fn parse_binding_values(&mut self) -> PResult<Vec<BindingValue>> {
        let mut values = vec![self.parse_binding_value()?];
        while self.is_op(",") {
            self.advance();
            values.push(self.parse_binding_value()?);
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
            TokenKind::UserVar if self.at_user_variable() => {
                self.advance();
                Ok(BindingValue::UserVar(self.decode_at_name(&token.text)))
            }
            _ => Err(self.err_here("expected a string or @variable binding digest")),
        }
    }

    /// Go `BindableStmt`: a query, `UPDATE`, `DELETE` without `USING`,
    /// `INSERT` or `REPLACE`. A `WITH` clause leads a query or an `UPDATE`.
    fn parse_binding_statement(&mut self) -> PResult<Box<Stmt>> {
        let bindable = [
            kw::SELECT,
            kw::TABLE,
            kw::VALUES,
            kw::WITH,
            kw::UPDATE,
            kw::DELETE,
            kw::INSERT,
            kw::REPLACE,
        ];
        if !bindable.into_iter().any(|keyword| self.is_kw(keyword)) && !self.starts_parenthesized_query() {
            // `(` starts a query.
            let parens = self.open_parens_len();
            let values = usize::from(parens > 0 && self.is_kw_at(parens, kw::VALUES));
            return Err(self.err_at(parens + values, "expected a statement a binding can name"));
        }
        let start = self.peek().offset;
        let mut statement = if self.is_kw(kw::DELETE) {
            // USING belongs to the binding.
            let delete = self.parse_delete_with(false)?;
            Stmt::Dml(tidb_ast::NodeBox::new(DmlStmt::Delete(Box::new(delete))))
        } else if self.is_kw(kw::WITH) {
            let with = self.parse_with_clause()?;
            if self.is_kw(kw::DELETE) {
                return Err(self.err_here("a binding names a DELETE without WITH"));
            }
            self.parse_statement_after_with(with)?
        } else {
            self.parse_statement()?
        };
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

    /// Go `CreateBindingStmt`.
    pub(crate) fn parse_create_binding_stmt(&mut self) -> PResult<CreateBindingStmt> {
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
            self.expect_kw(kw::HISTORY)?;
            self.expect_kw(kw::USING)?;
            self.expect_kw(kw::PLAN)?;
            self.expect_kw(kw::DIGEST)?;
            CreateBindingSource::History {
                plan_digests: self.parse_binding_values()?,
            }
        } else {
            self.expect_kw(kw::USING)?;
            let hinted = self.parse_binding_statement()?;
            // One statement is both the origin and the hinted one, and
            // restores as the explicit `FOR ... USING ...`.
            CreateBindingSource::Statement {
                target: BindingStatementTarget {
                    origin: hinted.clone(),
                    hinted: Some(hinted),
                },
            }
        };

        Ok(CreateBindingStmt { scope, source })
    }

    /// Go `DropBindingStmt`.
    pub(crate) fn parse_drop_binding_stmt(&mut self) -> PResult<DropBindingStmt> {
        self.expect_kw(kw::DROP)?;
        let scope = self.parse_binding_scope();
        self.expect_kw(kw::BINDING)?;
        self.expect_kw(kw::FOR)?;
        let target = if self.is_kw(kw::SQL) {
            self.advance();
            self.expect_kw(kw::DIGEST)?;
            DropBindingTarget::SqlDigests(self.parse_binding_values()?)
        } else {
            DropBindingTarget::Statement(self.parse_binding_target()?)
        };
        Ok(DropBindingStmt { scope, target })
    }

    /// `BindableStmt ["USING" BindableStmt]`, as DROP and SET write it.
    fn parse_binding_target(&mut self) -> PResult<BindingStatementTarget> {
        let origin = self.parse_binding_statement()?;
        let hinted = if self.is_kw(kw::USING) {
            self.advance();
            Some(self.parse_binding_statement()?)
        } else {
            None
        };
        Ok(BindingStatementTarget { origin, hinted })
    }

    /// Go `SetBindingStmt`.
    pub(crate) fn parse_set_binding_stmt(&mut self) -> PResult<SetBindingStmt> {
        self.expect_kw(kw::SET)?;
        self.expect_kw(kw::BINDING)?;
        let status = if self.is_kw(kw::ENABLED) {
            self.advance();
            BindingStatus::Enabled
        } else {
            self.expect_kw(kw::DISABLED)?;
            BindingStatus::Disabled
        };
        self.expect_kw(kw::FOR)?;
        let target = if self.is_kw(kw::SQL) {
            self.advance();
            self.expect_kw(kw::DIGEST)?;
            let token = self.peek().clone();
            if token.kind != TokenKind::Str {
                return Err(self.err_here("expected a string SQL digest"));
            }
            self.advance();
            SetBindingTarget::SqlDigest(self.decode_string(&token.text))
        } else {
            SetBindingTarget::Statement(self.parse_binding_target()?)
        };
        Ok(SetBindingStmt { status, target })
    }

    /// Go `ShowStmt`'s `GlobalScope "BINDINGS"` target with its LIKE or WHERE.
    pub(crate) fn parse_show_bindings(&mut self) -> PResult<tidb_ast::ShowStmt> {
        self.expect_kw(kw::SHOW)?;
        let mut show = tidb_ast::ShowStmt::new(tidb_ast::ShowStmtType::Bindings);
        show.global_scope = self.parse_binding_scope() == BindingScope::Global;
        self.expect_kw(kw::BINDINGS)?;
        self.parse_show_like_or_where(&mut show)?;
        Ok(show)
    }
}
