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

//! Complete structural translation of `pkg/parser/ddl_sequence_parser.go`.

use tidb_ast::{
    AlterInstanceStmt, AlterRangeStmt, AlterSequenceStmt, CreateSequenceStmt, DropSequenceStmt,
    PlacementOption, SequenceOption,
};
use tidb_lexer::TokenKind;
use tidb_lexer::kw;

use crate::{PResult, Parser};

impl<'sql> Parser<'sql> {
    /// Parses `CREATE SEQUENCE [IF NOT EXISTS] name [options...]`.
    pub(crate) fn parse_create_sequence_stmt(&mut self) -> PResult<CreateSequenceStmt> {
        self.expect_kw(kw::CREATE)?;
        self.expect_kw(kw::SEQUENCE)?;
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_table_name()?;
        let mut options = Vec::new();
        while let Some(option) = self.parse_sequence_option()? {
            options.push(option);
        }
        let mut table_options = Vec::new();
        while let Some(option) = self.parse_table_option()? {
            table_options.push(option);
            if self.is_op(",") {
                self.advance();
                if !self.starts_table_option() {
                    return Err(self.err_here("expected a table option after the comma"));
                }
            }
        }
        Ok(CreateSequenceStmt {
            if_not_exists,
            name,
            options,
            table_options,
        })
    }

    /// Parses `ALTER SEQUENCE [IF EXISTS] name option [option ...]`.
    pub(crate) fn parse_alter_sequence_stmt(&mut self) -> PResult<AlterSequenceStmt> {
        self.expect_kw(kw::ALTER)?;
        self.expect_kw(kw::SEQUENCE)?;
        let if_exists = self.parse_if_exists()?;
        let name = self.parse_table_name()?;
        let mut options = Vec::new();
        while let Some(option) = self.parse_alter_sequence_option()? {
            options.push(option);
        }
        if options.is_empty() {
            return Err(self.err_here("ALTER SEQUENCE requires at least one option"));
        }
        Ok(AlterSequenceStmt {
            if_exists,
            name,
            options,
        })
    }

    /// Parses `DROP SEQUENCE [IF EXISTS] name [, name2 ...]`.
    pub(crate) fn parse_drop_sequence_stmt(&mut self) -> PResult<DropSequenceStmt> {
        self.expect_kw(kw::DROP)?;
        self.expect_kw(kw::SEQUENCE)?;
        let if_exists = self.parse_if_exists()?;
        let mut names = Vec::new();
        loop {
            names.push(self.parse_table_name()?);
            if !self.is_op(",") {
                break;
            }
            self.advance();
        }
        Ok(DropSequenceStmt { if_exists, names })
    }

    /// Parses the only state constructible by Go's
    /// `parseAlterInstanceStmt`: `ALTER INSTANCE RELOAD TLS` plus its
    /// optional rollback qualifier.
    pub(crate) fn parse_alter_instance_stmt(&mut self) -> PResult<AlterInstanceStmt> {
        self.expect_kw(kw::ALTER)?;
        self.expect_kw(kw::INSTANCE)?;
        self.expect_kw(kw::RELOAD)?;
        self.expect_kw(kw::TLS)?;
        let no_rollback_on_error = if self.is_kw(kw::NO) {
            self.advance();
            self.expect_kw(kw::ROLLBACK)?;
            self.expect_kw(kw::ON)?;
            self.expect_kw(kw::ERROR)?;
            true
        } else {
            false
        };
        Ok(AlterInstanceStmt {
            no_rollback_on_error,
        })
    }

    /// Parses `ALTER RANGE name placement_option`.
    pub(crate) fn parse_alter_range_stmt(&mut self) -> PResult<AlterRangeStmt> {
        self.expect_kw(kw::ALTER)?;
        self.expect_kw(kw::RANGE)?;
        let range_name = self.parse_identifier()?;

        let placement = Some(PlacementOption::Policy(self.parse_placement_policy_option()?));

        Ok(AlterRangeStmt {
            range_name,
            placement,
        })
    }

    /// Parses one ordinary sequence option, or leaves the token cursor
    /// untouched when the next token belongs to another production.
    fn parse_sequence_option(&mut self) -> PResult<Option<SequenceOption>> {
        let option = if self.is_kw(kw::INCREMENT) {
            self.advance();
            if self.is_kw(kw::BY) || self.is_op("=") {
                self.advance();
            }
            SequenceOption::IncrementBy(self.parse_signed_num()?)
        } else if self.is_kw(kw::START) {
            self.advance();
            if self.is_kw(kw::WITH) || self.is_op("=") {
                self.advance();
            }
            SequenceOption::StartWith(self.parse_signed_num()?)
        } else if self.is_kw(kw::MINVALUE) {
            self.advance();
            if self.is_op("=") {
                self.advance();
            }
            SequenceOption::MinValue(self.parse_signed_num()?)
        } else if self.is_kw(kw::NOMINVALUE) {
            self.advance();
            SequenceOption::NoMinValue
        } else if self.is_kw(kw::NO) {
            self.advance();
            if self.is_kw(kw::MINVALUE) {
                self.advance();
                SequenceOption::NoMinValue
            } else if self.is_kw(kw::MAXVALUE) {
                self.advance();
                SequenceOption::NoMaxValue
            } else if self.is_kw(kw::CACHE) {
                self.advance();
                SequenceOption::NoCache
            } else if self.is_kw(kw::CYCLE) {
                self.advance();
                SequenceOption::NoCycle
            } else {
                return Err(self.err_here("expected MINVALUE, MAXVALUE, CACHE, or CYCLE after NO"));
            }
        } else if self.is_kw(kw::MAXVALUE) {
            self.advance();
            if self.is_op("=") {
                self.advance();
            }
            SequenceOption::MaxValue(self.parse_signed_num()?)
        } else if self.is_kw(kw::NOMAXVALUE) {
            self.advance();
            SequenceOption::NoMaxValue
        } else if self.is_kw(kw::CACHE) {
            self.advance();
            if self.is_op("=") {
                self.advance();
            }
            SequenceOption::Cache(self.parse_signed_num()?)
        } else if self.is_kw(kw::NOCACHE) {
            self.advance();
            SequenceOption::NoCache
        } else if self.is_kw(kw::CYCLE) {
            self.advance();
            SequenceOption::Cycle
        } else if self.is_kw(kw::NOCYCLE) {
            self.advance();
            SequenceOption::NoCycle
        } else {
            return Ok(None);
        };
        Ok(Some(option))
    }

    /// Go `AlterSequenceOption`: a sequence option, or `RESTART` with a value
    /// or none.
    fn parse_alter_sequence_option(&mut self) -> PResult<Option<SequenceOption>> {
        if let Some(option) = self.parse_sequence_option()? {
            return Ok(Some(option));
        }
        if !self.is_kw(kw::RESTART) {
            return Ok(None);
        }
        self.advance();
        let marked = self.is_kw(kw::WITH) || self.is_op("=");
        if marked {
            self.advance();
        }
        if marked || self.is_op("+") || self.is_op("-") || self.peek().kind == TokenKind::IntLit {
            Ok(Some(SequenceOption::RestartWith(
                self.parse_signed_num()?,
            )))
        } else {
            Ok(Some(SequenceOption::Restart))
        }
    }
}
