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

//! Comma-framed `CREATE TABLE` element dispatch.
//!
//! This is Go's `HandParser.parseTableElementList`. It owns only deciding
//! whether an element is a column or a table constraint and the comma loop.
//! The column, CHECK, index, and foreign-key leaves retain their own grammar
//! and typed AST construction.

use tidb_ast::{ColumnDef, IndexConstraintKind, TableConstraint};
use tidb_lexer::kw;

use crate::{PResult, Parser};

impl<'sql> Parser<'sql> {
    /// Parses the contents between the parentheses owned by the CREATE TABLE
    /// envelope. The caller consumes both parentheses so CTAS parentheses and
    /// element-list parentheses never share a boundary.
    pub(crate) fn parse_table_element_list(
        &mut self,
    ) -> PResult<(Vec<ColumnDef>, Vec<TableConstraint>)> {
        let mut columns = Vec::new();
        let mut table_constraints = Vec::new();
        loop {
            if self.is_table_constraint_start() {
                table_constraints.push(self.parse_table_constraint()?);
            } else {
                columns.push(self.parse_column_def()?);
            }
            if self.is_op(",") {
                self.advance();
                continue;
            }
            break;
        }
        Ok((columns, table_constraints))
    }

    pub(crate) fn is_table_constraint_start(&self) -> bool {
        self.is_kw(kw::CONSTRAINT)
            || self.is_kw(kw::PRIMARY)
            || self.is_kw(kw::UNIQUE)
            || self.is_kw(kw::KEY)
            || self.is_kw(kw::INDEX)
            || self.is_kw(kw::FULLTEXT)
            || self.is_kw(kw::SPATIAL)
            || (self.is_kw(kw::VECTOR) && self.is_kw_at(1, kw::INDEX))
            || (self.is_kw(kw::COLUMNAR) && self.is_kw_at(1, kw::INDEX))
            || self.is_kw(kw::CHECK)
            || self.is_kw(kw::FOREIGN)
    }

    /// Go `ConstraintWithColumnarIndex`. A name after `CONSTRAINT` replaces
    /// the index's own.
    pub(crate) fn parse_table_constraint(&mut self) -> PResult<TableConstraint> {
        let named = self.is_kw(kw::CONSTRAINT);
        let constraint_name = if named {
            self.advance();
            self.parse_identifier_opt()?
        } else {
            None
        };
        let word = self.peek().keyword;
        // Whether the index takes IF NOT EXISTS, and USING before its columns.
        let (kind, takes_if_not_exists, takes_type) = match word {
            kw::PRIMARY => (IndexConstraintKind::PrimaryKey, false, true),
            kw::UNIQUE => (IndexConstraintKind::Unique, false, true),
            kw::KEY | kw::INDEX => (IndexConstraintKind::Index, true, true),
            kw::FULLTEXT => (IndexConstraintKind::Fulltext, false, false),
            kw::SPATIAL => (IndexConstraintKind::Spatial, false, false),
            kw::VECTOR if !named => (IndexConstraintKind::Vector, true, true),
            kw::COLUMNAR if !named => (IndexConstraintKind::Columnar, true, true),
            kw::CHECK => {
                self.advance();
                let (check, _) = self.parse_check_constraint(constraint_name.filter(|name| !name.is_empty()), false)?;
                return Ok(TableConstraint::Check(check));
            }
            kw::FOREIGN => {
                self.advance();
                self.expect_kw(kw::KEY)?;
                let if_not_exists = self.parse_if_not_exists()?;
                let inline_name = self.parse_identifier_opt()?;
                return Ok(TableConstraint::ForeignKey(self.parse_foreign_key_constraint(
                    constraint_name.or(inline_name),
                    if_not_exists,
                )?));
            }
            _ => return Err(self.err_here("expected table constraint kind")),
        };
        self.advance();
        match word {
            kw::PRIMARY => self.expect_kw(kw::KEY)?,
            kw::VECTOR | kw::COLUMNAR => self.expect_kw(kw::INDEX)?,
            kw::KEY | kw::INDEX => {}
            _ => {
                if self.is_kw(kw::KEY) || self.is_kw(kw::INDEX) {
                    self.advance();
                }
            }
        }
        let if_not_exists = takes_if_not_exists && self.parse_if_not_exists()?;
        let inline_name = self.parse_identifier_opt()?;
        let pre_index_type = if takes_type
            && (self.is_kw(kw::USING) || (inline_name.is_some() && self.is_kw(kw::TYPE)))
        {
            self.parse_optional_index_type()?
        } else {
            None
        };
        let name = constraint_name.or(inline_name);
        let is_empty_index = name.as_deref() == Some("");
        self.parse_index_constraint(kind, if_not_exists, name, is_empty_index, pre_index_type)
            .map(TableConstraint::Index)
    }
}
