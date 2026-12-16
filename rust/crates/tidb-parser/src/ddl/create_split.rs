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

//! Creation-side `CREATE TABLE ... SPLIT` parser leaf.

use tidb_ast::{CreateTableSplit, CreateTableSplitTarget};
use tidb_lexer::kw;

use crate::{PResult, Parser};

impl<'sql> Parser<'sql> {
    /// Direct port of the final `[SPLIT ...]` loop in Go's
    /// `HandParser.parseCreateTableStmt`. It runs after the GLOBAL TEMPORARY
    /// `ON COMMIT` tail, while AST restore intentionally places the payload
    /// before CTAS and ON COMMIT, matching `ast.CreateTableStmt.Restore`.
    pub(super) fn parse_create_table_splits(&mut self) -> PResult<Vec<CreateTableSplit>> {
        let mut splits = Vec::new();
        while self.is_kw(kw::SPLIT) {
            self.advance();
            // Go accepts but canonicalizes away the optional REGION word.
            if self.is_kw(kw::REGION) {
                self.advance();
            }
            let target = if self.is_kw(kw::PRIMARY) {
                self.advance();
                self.expect_kw(kw::KEY)?;
                CreateTableSplitTarget::PrimaryKey
            } else if self.is_kw(kw::INDEX) {
                self.advance();
                CreateTableSplitTarget::Index(self.parse_non_string_ident_like_name()?)
            } else if self.is_kw(kw::TABLE) {
                self.advance();
                CreateTableSplitTarget::Table
            } else if self.is_kw(kw::BY) || self.is_kw(kw::BETWEEN) {
                // Go's `parseSplitIndexOption` treats the value grammar as
                // the implicit table-level target.
                CreateTableSplitTarget::Table
            } else {
                return Err(self.err_here("expected SPLIT TABLE, PRIMARY KEY, or INDEX"));
            };
            splits.push(CreateTableSplit {
                target,
                option: self.parse_create_table_split_option()?,
            });
        }
        Ok(splits)
    }
}
