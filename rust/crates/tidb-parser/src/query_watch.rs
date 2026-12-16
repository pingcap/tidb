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

//! `QUERY WATCH` grammar transcreated from `admin_query_parser.go`.

use tidb_ast::{
    AddQueryWatchStmt, DropQueryWatchStmt, QueryWatchOption, QueryWatchRemoveTarget,
    QueryWatchTextOption, ResourceGroupRunawayAction, RunawayWatchType,
};
use tidb_lexer::TokenKind;
use tidb_lexer::kw;

use crate::{prec, PResult, Parser};

impl<'sql> Parser<'sql> {
    pub(crate) fn parse_query_watch(&mut self) -> PResult<tidb_ast::AdminStmt> {
        self.expect_kw(kw::QUERY)?;
        self.expect_kw(kw::WATCH)?;
        if self.is_kw(kw::ADD) {
            self.advance();
            let mut options = Vec::new();
            while let Some(option) = self.parse_query_watch_option()? {
                if options.iter().any(|existing| same_kind(existing, &option)) {
                    return Err(self.err_here("duplicate QUERY WATCH option"));
                }
                options.push(option);
            }
            Ok(tidb_ast::AdminStmt::AddQueryWatch(Box::new(
                AddQueryWatchStmt { options },
            )))
        } else if self.is_kw(kw::REMOVE) {
            self.advance();
            let target = if self.peek().kind == TokenKind::IntLit {
                let token = self.bump();
                QueryWatchRemoveTarget::Id(
                    token
                        .text
                        .parse::<i64>()
                        .map_err(|_| self.err_here("expected query watch ID"))?,
                )
            } else {
                self.expect_kw(kw::RESOURCE)?;
                self.expect_kw(kw::GROUP)?;
                if self.peek().kind == TokenKind::UserVar {
                    QueryWatchRemoveTarget::ResourceGroupExpr(self.parse_expr(prec::NONE)?)
                } else {
                    QueryWatchRemoveTarget::ResourceGroup(self.parse_query_watch_name(false)?)
                }
            };
            Ok(tidb_ast::AdminStmt::DropQueryWatch(Box::new(
                DropQueryWatchStmt { target },
            )))
        } else if self.is_kw(kw::DROP) {
            // Go keeps this compatibility fallback separate from REMOVE:
            // it consumes only an optional integer and otherwise leaves the
            // zero-valued ID in the AST.  In particular, bare
            // `QUERY WATCH DROP` restores as `QUERY WATCH REMOVE 0`, while
            // RESOURCE GROUP belongs exclusively to the REMOVE production.
            self.advance();
            let id = if self.peek().kind == TokenKind::IntLit {
                self.bump().text.parse::<i64>().unwrap_or_default()
            } else {
                0
            };
            Ok(tidb_ast::AdminStmt::DropQueryWatch(Box::new(
                DropQueryWatchStmt {
                    target: QueryWatchRemoveTarget::Id(id),
                },
            )))
        } else {
            Err(self.err_here("expected ADD, REMOVE, or DROP after QUERY WATCH"))
        }
    }

    fn parse_query_watch_option(&mut self) -> PResult<Option<QueryWatchOption>> {
        if self.is_kw(kw::RESOURCE) {
            self.advance();
            self.expect_kw(kw::GROUP)?;
            return if self.peek().kind == TokenKind::UserVar {
                Ok(Some(QueryWatchOption::ResourceGroupExpr(
                    self.parse_expr(prec::NONE)?,
                )))
            } else {
                Ok(Some(QueryWatchOption::ResourceGroup(
                    self.parse_query_watch_name(false)?,
                )))
            };
        }
        if self.is_kw(kw::ACTION) {
            self.advance();
            if self.is_op("=") {
                self.advance();
            }
            let action = if self.is_kw(kw::KILL) {
                self.advance();
                ResourceGroupRunawayAction::Kill
            } else if self.is_kw(kw::COOLDOWN) {
                self.advance();
                ResourceGroupRunawayAction::Cooldown
            } else if self.is_kw(kw::DRYRUN) {
                self.advance();
                ResourceGroupRunawayAction::DryRun
            } else if self.is_kw(kw::SWITCH_GROUP) {
                self.advance();
                self.expect_op("(")?;
                let name = self.parse_query_watch_name(true)?;
                self.expect_op(")")?;
                ResourceGroupRunawayAction::SwitchGroup(name)
            } else {
                // Go leaves the zero-valued action in the AST when no
                // action token follows. Its zero value is DRYRUN. An
                // unrecognized trailing token is still rejected later by
                // the statement-completion check because it is not consumed.
                ResourceGroupRunawayAction::DryRun
            };
            return Ok(Some(QueryWatchOption::Action(action)));
        }

        let (watch_type, type_specified) = if self.is_kw(kw::SQL) {
            self.advance();
            if self.is_kw(kw::DIGEST) {
                self.advance();
                (RunawayWatchType::Similar, false)
            } else {
                self.expect_kw(kw::TEXT)?;
                let watch_type = self.parse_query_watch_type();
                self.expect_kw(kw::TO)?;
                (watch_type, true)
            }
        } else if self.is_kw(kw::PLAN) {
            self.advance();
            self.expect_kw(kw::DIGEST)?;
            (RunawayWatchType::Plan, false)
        } else {
            return Ok(None);
        };
        Ok(Some(QueryWatchOption::Text(QueryWatchTextOption {
            watch_type,
            pattern: self.parse_expr(prec::NONE)?,
            type_specified,
        })))
    }

    fn parse_query_watch_type(&mut self) -> RunawayWatchType {
        for (keyword, value) in [
            ("EXACT", RunawayWatchType::Exact),
            ("SIMILAR", RunawayWatchType::Similar),
            ("PLAN", RunawayWatchType::Plan),
        ] {
            if self.is_kw(keyword) {
                self.advance();
                return value;
            }
        }
        RunawayWatchType::None
    }

    /// Go's QUERY WATCH name slots use `expectIdentLike`, which includes a
    /// quoted string. SWITCH_GROUP additionally consumes a user-variable
    /// token as a name; RESOURCE GROUP keeps that token as an expression.
    fn parse_query_watch_name(&mut self, user_var_as_name: bool) -> PResult<String> {
        match self.peek().kind {
            TokenKind::Str => Ok(self.bumped_string()),
            TokenKind::UserVar if user_var_as_name => {
                let raw = self.bump().text;
                if raw.starts_with("@@") {
                    Ok(raw.into_owned())
                } else {
                    Ok(self.decode_at_name(&raw))
                }
            }
            _ => self.parse_name_or_keyword(),
        }
    }
}

fn same_kind(left: &QueryWatchOption, right: &QueryWatchOption) -> bool {
    matches!(
        (left, right),
        (
            QueryWatchOption::ResourceGroup(_) | QueryWatchOption::ResourceGroupExpr(_),
            QueryWatchOption::ResourceGroup(_) | QueryWatchOption::ResourceGroupExpr(_)
        ) | (QueryWatchOption::Action(_), QueryWatchOption::Action(_))
            | (QueryWatchOption::Text(_), QueryWatchOption::Text(_))
    )
}
