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

//! Direct translation of `pkg/parser/ddl_load_data_parser.go`.

use tidb_ast::{
    ColumnOrUserVar, LoadDataFields, LoadDataLines, LoadDataOnDuplicate, LoadDataOption,
    LoadDataStmt,
};
use tidb_hack::raw_bytes;
use tidb_lexer::kw;
use tidb_lexer::TokenKind;

use crate::{PResult, Parser};

impl<'sql> Parser<'sql> {
    /// Parses the complete Go-owned `LOAD DATA` grammar.
    ///
    /// Reading client/server/external files and coordinating TiDB's import
    /// pipeline remain an executor concern. The seed executor rejects this
    /// typed statement before transaction or catalog mutation.
    pub(crate) fn parse_load_data_stmt(&mut self) -> PResult<LoadDataStmt> {
        self.expect_kw(kw::LOAD)?;
        self.expect_kw(kw::DATA)?;
        let low_priority = if self.is_kw(kw::LOW_PRIORITY) {
            self.advance();
            true
        } else {
            false
        };
        let local = if self.is_kw(kw::LOCAL) {
            self.advance();
            true
        } else {
            false
        };
        self.expect_kw(kw::INFILE)?;
        let path = self.parse_load_string_literal()?;
        let format = if self.is_kw(kw::FORMAT) {
            self.advance();
            Some(self.parse_load_string_literal()?)
        } else {
            None
        };
        let mut on_duplicate = if self.is_kw(kw::REPLACE) {
            self.advance();
            LoadDataOnDuplicate::Replace
        } else if self.is_kw(kw::IGNORE) {
            self.advance();
            LoadDataOnDuplicate::Ignore
        } else {
            LoadDataOnDuplicate::Error
        };
        if local && on_duplicate == LoadDataOnDuplicate::Error {
            on_duplicate = LoadDataOnDuplicate::Ignore;
        }
        self.expect_kw(kw::INTO)?;
        self.expect_kw(kw::TABLE)?;
        let table = self.parse_table_name()?;

        // Go `CharsetOpt`.
        let charset = if self.is_kw(kw::CHARACTER) {
            self.advance();
            self.expect_kw(kw::SET)?;
            Some(self.parse_charset_name()?)
        } else {
            None
        };

        let fields = if self.is_kw(kw::FIELDS) || self.is_kw(kw::COLUMNS) {
            self.advance();
            self.parse_fields_clause()?
        } else {
            LoadDataFields::default()
        };
        let lines = if self.is_kw(kw::LINES) {
            self.advance();
            self.parse_lines_clause()?
        } else {
            LoadDataLines::default()
        };

        let ignore_lines = if self.is_kw(kw::IGNORE) {
            self.advance();
            let number = self.parse_length_num()?;
            self.expect_kw(kw::LINES)?;
            Some(number)
        } else {
            None
        };

        let columns_and_user_vars = self.parse_columns_and_user_vars()?;

        let column_assignments = if self.is_kw(kw::SET) {
            self.advance();
            let mut assignments = vec![self.parse_load_data_set_item()?];
            while self.is_op(",") {
                self.advance();
                assignments.push(self.parse_load_data_set_item()?);
            }
            assignments
        } else {
            Vec::new()
        };

        let options = self.parse_load_data_options()?;

        Ok(LoadDataStmt {
            low_priority,
            local,
            path,
            format,
            on_duplicate,
            table,
            charset,
            fields,
            lines,
            ignore_lines,
            columns_and_user_vars,
            column_assignments,
            options,
        })
    }

    pub(crate) fn parse_fields_clause(&mut self) -> PResult<LoadDataFields> {
        let mut fields = LoadDataFields::default();
        let start = self.pos;
        loop {
            if self.is_kw(kw::TERMINATED) {
                self.advance();
                self.expect_kw(kw::BY)?;
                fields.terminated = Some(self.parse_load_string_value()?);
            } else if self.is_kw(kw::OPTIONALLY) && self.is_kw_at(1, kw::ENCLOSED) && self.is_kw_at(2, kw::BY) {
                // One token to Go's scanner.
                self.advance();
                self.advance();
                self.advance();
                let value = self.parse_load_string_value()?;
                self.validate_load_field_separator(&value)?;
                fields.enclosed = Some(value);
                fields.optionally_enclosed = true;
            } else if self.is_kw(kw::ENCLOSED) {
                self.advance();
                self.expect_kw(kw::BY)?;
                let value = self.parse_load_string_value()?;
                self.validate_load_field_separator(&value)?;
                fields.enclosed = Some(value);
                fields.optionally_enclosed = false;
            } else if self.is_kw(kw::ESCAPED) {
                self.advance();
                self.expect_kw(kw::BY)?;
                let value = self.parse_load_string_value()?;
                self.validate_load_field_separator(&value)?;
                fields.escaped = Some(value);
            } else if self.is_kw(kw::DEFINED) {
                self.advance();
                self.expect_kw(kw::NULL)?;
                self.expect_kw(kw::BY)?;
                fields.defined_null_by = Some(self.parse_load_string_value()?);
                // Not the start of `OPTIONALLY ENCLOSED BY`.
                fields.null_optionally_enclosed =
                    self.is_kw(kw::OPTIONALLY) && !self.is_kw_at(2, kw::BY);
                if fields.null_optionally_enclosed {
                    self.advance();
                    self.expect_kw(kw::ENCLOSED)?;
                }
            } else if self.pos == start {
                return Err(self.err_here("expected a FIELDS item"));
            } else {
                break;
            }
        }
        Ok(fields)
    }

    pub(crate) fn parse_lines_clause(&mut self) -> PResult<LoadDataLines> {
        let mut lines = LoadDataLines::default();
        if self.is_kw(kw::STARTING) {
            self.advance();
            self.expect_kw(kw::BY)?;
            lines.starting = Some(self.parse_load_string_value()?);
        }
        if self.is_kw(kw::TERMINATED) {
            self.advance();
            self.expect_kw(kw::BY)?;
            lines.terminated = Some(self.parse_load_string_value()?);
        }
        Ok(lines)
    }

    /// Go `ColumnNameOrUserVarListOptWithBrackets`.
    pub(crate) fn parse_columns_and_user_vars(&mut self) -> PResult<Vec<ColumnOrUserVar>> {
        let mut columns = Vec::new();
        if !self.is_op("(") {
            return Ok(columns);
        }
        self.advance();
        if !self.is_op(")") {
            loop {
                columns.push(if self.at_user_variable() {
                    ColumnOrUserVar::UserVar(self.bumped_at_name())
                } else {
                    ColumnOrUserVar::Column(self.parse_column_name()?)
                });
                if !self.is_op(",") {
                    break;
                }
                self.advance();
            }
        }
        self.expect_op(")")?;
        Ok(columns)
    }

    /// Go `LoadDataOptionListOpt`.
    pub(crate) fn parse_load_data_options(&mut self) -> PResult<Vec<LoadDataOption>> {
        let mut options = Vec::new();
        if !self.is_kw(kw::WITH) {
            return Ok(options);
        }
        loop {
            self.advance();
            options.push(self.parse_load_data_option()?);
            if !self.is_op(",") {
                return Ok(options);
            }
        }
    }

    /// Go `LoadDataOption`: the name is a word that is no keyword.
    fn parse_load_data_option(&mut self) -> PResult<LoadDataOption> {
        if self.peek().kind != TokenKind::Ident {
            return Err(self.err_here("expected an option name"));
        }
        let name = self.parse_identifier()?.to_ascii_lowercase();
        let value = if self.is_op("=") {
            self.advance();
            Some(crate::ddl::alter::parse_signed_literal(self)?)
        } else {
            None
        };
        Ok(LoadDataOption { name, value })
    }

    fn parse_load_string_literal(&mut self) -> PResult<String> {
        if self.peek().kind != TokenKind::Str {
            return Err(self.err_here("expected LOAD DATA string literal"));
        }
        Ok(self.bumped_string())
    }

    /// Go's `parseStringValue`: a regular quoted string, hexadecimal, or bit
    /// literal becomes the delimiter's string value before AST restore.
    fn parse_load_string_value(&mut self) -> PResult<String> {
        let token = self.peek().clone();
        match token.kind {
            TokenKind::Str => {
                self.advance();
                Ok(self.decode_string(&token.text))
            }
            TokenKind::HexLit | TokenKind::BitLit => Ok(self.bumped_binary_string()),
            _ => Err(self.err_here("expected LOAD DATA string value")),
        }
    }

    fn validate_load_field_separator(&self, value: &str) -> PResult<()> {
        if raw_bytes::str_to_bytes(value).len() > 1 {
            return Err(self.err_coded(
                &crate::parser_errors::ERR_WRONG_FIELD_TERMINATORS,
                "Field separator argument is not what is expected; check the manual",
            ));
        }
        Ok(())
    }
}
