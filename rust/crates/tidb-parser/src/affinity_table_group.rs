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

//! The affinity table group statements of Go's `parser.y`.

use tidb_ast::{
    CreateAffinityTableGroupStmt, DropAffinityTableGroupStmt, RepairAffinityTableGroupStmt, ShowStmt,
    ShowStmtType,
};
use tidb_lexer::{kw, TokenKind};

use crate::{PResult, Parser};

impl<'sql> Parser<'sql> {
    /// Go `"AFFINITY" "TABLE" "GROUP"`.
    pub(crate) fn expect_affinity_table_group(&mut self) -> PResult<()> {
        self.expect_kw(kw::AFFINITY)?;
        self.expect_kw(kw::TABLE)?;
        self.expect_kw(kw::GROUP)
    }

    /// Go `CreateAffinityTableGroupStmt`.
    pub(crate) fn parse_create_affinity_table_group_stmt(&mut self) -> PResult<CreateAffinityTableGroupStmt> {
        self.expect_kw(kw::CREATE)?;
        self.expect_affinity_table_group()?;
        let if_not_exists = self.parse_if_not_exists()?;
        let group_name = self.parse_identifier()?;
        self.expect_kw(kw::PARTITIONS)?;
        let partitions = self.parse_length_num()?;
        // MEMBER_SLOTS is matched as an identifier rather than a keyword, so
        // that role and procedure names that only accept plain identifiers
        // keep working.
        let member_slots = if self.peek().kind == TokenKind::Ident {
            self.expect_bare_word("MEMBER_SLOTS")?;
            self.accept_eq();
            Some(self.parse_length_num()?)
        } else {
            None
        };
        Ok(CreateAffinityTableGroupStmt {
            if_not_exists,
            group_name,
            partitions,
            member_slots,
        })
    }

    /// Go `DropAffinityTableGroupStmt`.
    pub(crate) fn parse_drop_affinity_table_group_stmt(&mut self) -> PResult<DropAffinityTableGroupStmt> {
        self.expect_kw(kw::DROP)?;
        self.expect_affinity_table_group()?;
        Ok(DropAffinityTableGroupStmt {
            if_exists: self.parse_if_exists()?,
            group_name: self.parse_identifier()?,
        })
    }

    /// Go `"ADMIN" "REPAIR" "AFFINITY" "TABLE" "GROUP" Identifier ForceOpt`.
    pub(crate) fn parse_repair_affinity_table_group_stmt(&mut self) -> PResult<RepairAffinityTableGroupStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::REPAIR)?;
        self.expect_affinity_table_group()?;
        let group_name = self.parse_identifier()?;
        let force = self.is_kw(kw::FORCE);
        if force {
            self.advance();
        }
        Ok(RepairAffinityTableGroupStmt { group_name, force })
    }

    /// Go `"SHOW" "AFFINITY" "TABLE" "GROUP" "STATUS" Identifier
    /// WhereClauseOptional` and `"AFFINITY" "TABLE" AffinityTableGroupsKwd`
    /// with `ShowLikeOrWhereOpt`.
    pub(crate) fn parse_show_affinity_table_group(&mut self) -> PResult<ShowStmt> {
        self.expect_kw(kw::AFFINITY)?;
        self.expect_kw(kw::TABLE)?;
        if self.is_kw(kw::GROUP) {
            self.advance();
            self.expect_kw(kw::STATUS)?;
            let mut show = ShowStmt::new(ShowStmtType::AffinityTableGroupStatus);
            show.affinity_table_group_name = self.parse_identifier()?;
            if self.is_kw(kw::WHERE) {
                self.parse_show_like_or_where(&mut show)?;
            }
            return Ok(show);
        }
        // GROUPS is lexed as a keyword only when window functions are enabled.
        if self.is_kw(kw::GROUPS) {
            self.advance();
        } else {
            self.expect_bare_word("GROUPS")?;
        }
        let mut show = ShowStmt::new(ShowStmtType::AffinityTableGroups);
        self.parse_show_like_or_where(&mut show)?;
        Ok(show)
    }

    /// A word Go matches as an unquoted `identifier`, whose action reports any
    /// other one.
    fn expect_bare_word(&mut self, word: &str) -> PResult<()> {
        let token = self.peek();
        if token.kind != TokenKind::Ident {
            return Err(self.err_here(&format!("expected {word}")));
        }
        if !self.at_bare_word(word) {
            return Err(self.err_action(&format!("syntax error: expected {word}")));
        }
        self.advance();
        Ok(())
    }
}
