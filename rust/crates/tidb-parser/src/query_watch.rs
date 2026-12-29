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
    QueryWatchTextOption, RunawayWatchType,
};
use tidb_lexer::TokenKind;
use tidb_lexer::kw;

use crate::{prec, PResult, Parser};

impl<'sql> Parser<'sql> {
    pub(crate) fn parse_query_watch_stmt(&mut self) -> PResult<tidb_ast::AdminStmt> {
        self.expect_kw(kw::QUERY)?;
        self.expect_kw(kw::WATCH)?;
        if self.is_kw(kw::ADD) {
            self.advance();
            let options = self.parse_unique_options(
                Self::parse_query_watch_option,
                same_kind,
                "Dupliated options specified",
            )?;
            return Ok(tidb_ast::AdminStmt::AddQueryWatch(Box::new(
                AddQueryWatchStmt { options },
            )));
        }
        self.expect_kw(kw::REMOVE)?;
        let target = if self.peek().kind == TokenKind::IntLit {
            QueryWatchRemoveTarget::Id(self.parse_int64_num()?)
        } else {
            self.expect_kw(kw::RESOURCE)?;
            self.expect_kw(kw::GROUP)?;
            if self.at_user_variable() {
                QueryWatchRemoveTarget::ResourceGroupExpr(self.parse_prefix_expr(prec::UNARY)?)
            } else {
                QueryWatchRemoveTarget::ResourceGroup(self.parse_resource_group_name()?)
            }
        };
        Ok(tidb_ast::AdminStmt::DropQueryWatch(Box::new(
            DropQueryWatchStmt { target },
        )))
    }

    fn parse_query_watch_option(&mut self) -> PResult<QueryWatchOption> {
        if self.is_kw(kw::RESOURCE) {
            self.advance();
            self.expect_kw(kw::GROUP)?;
            let option = if self.at_user_variable() {
                QueryWatchOption::ResourceGroupExpr(self.parse_prefix_expr(prec::UNARY)?)
            } else {
                QueryWatchOption::ResourceGroup(self.parse_resource_group_name()?)
            };
            return Ok(option);
        }
        if self.is_kw(kw::ACTION) {
            self.advance();
            self.accept_eq();
            return Ok(QueryWatchOption::Action(self.parse_runaway_action()?));
        }
        let (watch_type, type_specified) = if self.is_kw(kw::PLAN) {
            self.advance();
            self.expect_kw(kw::DIGEST)?;
            (RunawayWatchType::Plan, false)
        } else if self.is_kw(kw::SQL) {
            self.advance();
            if self.is_kw(kw::DIGEST) {
                self.advance();
                (RunawayWatchType::Similar, false)
            } else {
                self.expect_kw(kw::TEXT)?;
                let watch_type = self.parse_runaway_watch_type()?;
                self.expect_kw(kw::TO)?;
                (watch_type, true)
            }
        } else {
            return Err(self.err_here("expected a QUERY WATCH option"));
        };
        Ok(QueryWatchOption::Text(QueryWatchTextOption {
            watch_type,
            pattern: self.parse_expression(prec::UNARY)?,
            type_specified,
        }))
    }
}

/// Go `CheckQueryWatchAppend`.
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
