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

//! DDL-only time/default column-option grammar.
//!
//! This leaf directly owns Go's `normalizeDDLFuncName` and
//! `HandParser.parseNowSymOptionFraction` from `ddl_table_parser.go`.  It is
//! deliberately not a general expression parser: DEFAULT has its own
//! parenthesis-unwrapping and alias normalization contract, while ON UPDATE
//! accepts only the narrow NOW/CURDATE family production.

use tidb_ast::Expr;
use tidb_lexer::kw;
use tidb_lexer::TokenKind;

use crate::{prec, PResult, Parser};

impl<'sql> Parser<'sql> {
    /// Go `DefaultValueExpr`: a current time or date, a literal, the next
    /// value of a sequence, or a function call, each also in parentheses,
    /// and a column name in parentheses, which DDL refuses. Only one pair of
    /// parentheses may hold a literal or a name.
    pub(super) fn parse_default_value_expr(&mut self) -> PResult<Expr> {
        if self.is_op("(") {
            let name = crate::is_identifier(self.peek_n(1)) && self.is_op_at(2, ")");
            if name || super::alter::starts_signed_literal(self, 1) {
                self.advance();
                let expression = if name {
                    self.parse_expression(prec::NONE)?
                } else {
                    super::alter::parse_signed_literal(self)?
                };
                self.expect_op(")")?;
                return Ok(expression);
            }
            // The name of no function can only be a column's.
            if crate::is_identifier(self.peek_n(1)) {
                let call = self.is_op_at(2, "(")
                    && (self.is_plain_name_at(1) || self.is_kw_at(1, kw::UUID) || self.is_kw_at(1, kw::NEXTVAL));
                if !call && !(self.is_kw_at(1, kw::NEXT) && self.is_kw_at(2, kw::VALUE)) {
                    return Err(self.err_at(2, "expected ')'"));
                }
            }
        } else if super::alter::starts_signed_literal(self, 0) {
            return super::alter::parse_signed_literal(self);
        }
        self.parse_default_call()
    }

    /// The forms of a default value any number of parentheses may hold.
    fn parse_default_call(&mut self) -> PResult<Expr> {
        if self.is_op("(") {
            self.advance();
            let call = self.parse_default_call()?;
            self.expect_op(")")?;
            return Ok(call);
        }
        match self.peek().keyword {
            kw::CURRENT_TIMESTAMP | kw::LOCALTIME | kw::LOCALTIMESTAMP | kw::CURRENT_DATE => {
                self.parse_now_sym_option_fraction()
            }
            kw::NOW | kw::CURDATE if self.peek().kind == TokenKind::BuiltinFunc => {
                self.parse_now_sym_option_fraction()
            }
            kw::NEXT if !self.is_kw_at(1, kw::VALUE) => Err(self.err_at(1, "expected VALUE FOR after NEXT")),
            kw::NEXTVAL if !self.is_op_at(1, "(") => Err(self.err_at(1, "expected '('")),
            kw::NEXT | kw::NEXTVAL => self.parse_prefix_expr(prec::NONE),
            _ => self.parse_builtin_function(),
        }
    }

    /// Direct port of Go `parseNowSymOptionFraction`, the deliberately narrow
    /// grammar accepted after a column's `ON UPDATE`. It is not a generic
    /// expression slot: only the NOW and CURDATE families are legal, and Go
    /// normalizes their aliases before AST restore.
    pub(super) fn parse_now_sym_option_fraction(&mut self) -> PResult<Expr> {
        let (name, requires_parens, accepts_fraction) = if self.is_kw(kw::CURRENT_TIMESTAMP)
            || self.is_kw(kw::LOCALTIME)
            || self.is_kw(kw::LOCALTIMESTAMP)
        {
            ("CURRENT_TIMESTAMP", false, true)
        } else if self.is_kw(kw::NOW) {
            ("CURRENT_TIMESTAMP", true, true)
        } else if self.is_kw(kw::CURRENT_DATE) {
            ("CURRENT_DATE", false, false)
        } else if self.is_kw(kw::CURDATE) {
            ("CURRENT_DATE", true, false)
        } else {
            return Err(
                self.err_here("expected a NOW-family or CURDATE-family ON UPDATE expression")
            );
        };
        if requires_parens && self.peek().kind != TokenKind::BuiltinFunc {
            return Err(self.err_here("expected '(' after ON UPDATE time function"));
        }
        self.advance();

        let mut args = Vec::new();
        if self.is_op("(") {
            self.advance();
            if accepts_fraction && self.peek().kind == TokenKind::IntLit {
                args.push(Expr::Int(tidb_ast::Name::new(&*self.bump().text)));
            }
            self.expect_op(")")?;
        }
        Ok(Expr::Func {
            name: name.into(),
            args,
            origin_position: 0,
        })
    }
}
