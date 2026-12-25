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

//! Go `LockClause` and `AlgorithmClause`, shared by `ALTER TABLE` and the
//! index statements.

use tidb_ast::{AlterTableAction, AlterTableAlgorithm, AlterTableLock, AlterTableLockMode};
use tidb_lexer::kw;
use tidb_lexer::TokenKind;

use crate::{PResult, Parser};

/// The `LOCK` specification of `ALTER TABLE`.
pub(crate) fn parse(parser: &mut Parser) -> PResult<Option<AlterTableAction>> {
    if !parser.is_kw(kw::LOCK) {
        return Ok(None);
    }
    let mode = parser.parse_lock_clause()?;
    Ok(Some(AlterTableAction::Lock(AlterTableLock { mode })))
}

impl Parser<'_> {
    /// Go `LockClause`, whose name may be quoted.
    pub(crate) fn parse_lock_clause(&mut self) -> PResult<AlterTableLockMode> {
        self.expect_kw(kw::LOCK)?;
        self.accept_eq();
        if self.is_kw(kw::DEFAULT) {
            self.advance();
            return Ok(AlterTableLockMode::Default);
        }
        let name = self.parse_identifier()?;
        match tidb_hack::go_to_upper(name.clone()).as_str() {
            "NONE" => Ok(AlterTableLockMode::None),
            "SHARED" => Ok(AlterTableLockMode::Shared),
            "EXCLUSIVE" => Ok(AlterTableLockMode::Exclusive),
            _ => Err(self.err_coded(
                &crate::parser_errors::ERR_UNKNOWN_ALTER_LOCK,
                &format!("Unknown LOCK type '{name}'"),
            )),
        }
    }

    /// Go `AlgorithmClause`. Go names the keyword, not the unknown algorithm,
    /// in the error.
    pub(crate) fn parse_algorithm_clause(&mut self) -> PResult<AlterTableAlgorithm> {
        let keyword = self.peek().text.clone().into_owned();
        self.expect_kw(kw::ALGORITHM)?;
        self.accept_eq();
        let algorithm = match self.peek().keyword {
            kw::DEFAULT => AlterTableAlgorithm::Default,
            kw::COPY => AlterTableAlgorithm::Copy,
            kw::INPLACE => AlterTableAlgorithm::Inplace,
            kw::INSTANT => AlterTableAlgorithm::Instant,
            _ if self.peek().kind == TokenKind::Ident => {
                self.advance();
                return Err(self.err_coded(
                    &crate::parser_errors::ERR_UNKNOWN_ALTER_ALGORITHM,
                    &format!("Unknown ALGORITHM '{keyword}'"),
                ));
            }
            _ => return Err(self.err_here("expected an algorithm")),
        };
        self.advance();
        Ok(algorithm)
    }
}
