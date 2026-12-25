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

//! `CREATE TABLE` envelope parser.
//!
//! This owns statement ordering. Column definitions, constraints, options,
//! partitioning, and creation-side SPLIT remain shared parser leaves.

use tidb_ast::{
    CreateTableAsQuery, OnDuplicateKeyHandlingType, CreateTableStmt, CreateTableTemporary,
};

use tidb_lexer::kw;

use crate::{PResult, Parser};

use super::partition;

#[path = "create/elements.rs"]
mod elements;

impl<'sql> Parser<'sql> {
    /// Parses Go's `HandParser.parseCreateTableStmt` statement envelope.
    pub(crate) fn parse_create_table_stmt(&mut self) -> PResult<CreateTableStmt> {
        self.expect_kw(kw::CREATE)?;
        let temporary = if self.is_kw(kw::TEMPORARY) {
            self.advance();
            CreateTableTemporary::Local
        } else if self.is_kw(kw::GLOBAL) {
            self.advance();
            self.expect_kw(kw::TEMPORARY)?;
            CreateTableTemporary::Global
        } else {
            CreateTableTemporary::None
        };
        self.expect_kw(kw::TABLE)?;
        let if_not_exists = if self.is_kw(kw::IF) {
            self.advance();
            self.expect_kw(kw::NOT)?;
            self.expect_kw(kw::EXISTS)?;
            true
        } else {
            false
        };
        let name = self.parse_table_name()?;
        // Go `LikeTableWithOrWithoutParen`, which only `OnCommitOpt` follows.
        let parenthesized_like = self.is_op("(") && self.is_kw_at(1, kw::LIKE);
        if parenthesized_like || self.is_kw(kw::LIKE) {
            if parenthesized_like {
                self.advance();
            }
            self.advance();
            let like_table = self.parse_table_name()?;
            if parenthesized_like {
                self.expect_op(")")?;
            }
            return Ok(CreateTableStmt {
                temporary,
                on_commit_delete: self.parse_global_temporary_on_commit(temporary)?,
                if_not_exists,
                name: name.into(),
                like_table: Some(like_table),
                columns: Vec::new(),
                table_constraints: Vec::new(),
                table_options: Vec::new(),
                partitioning: None,
                splits: Vec::new(),
                ctas: None,
            });
        }
        let (columns, table_constraints) = if self.is_op("(") {
            self.advance();
            let elements = self.parse_table_element_list()?;
            self.expect_op(")")?;
            elements
        } else {
            (Vec::new(), Vec::new())
        };
        let mut table_options = Vec::new();
        while let Some(option) = self.parse_create_table_option()? {
            table_options.push(option);
            if self.is_op(",") {
                self.advance();
                if !self.starts_table_option() && !self.is_kw(kw::START) {
                    let begun = usize::from(self.is_kw(kw::DATA) || self.is_kw(kw::INDEX));
                    return Err(self.err_at(begun, "expected a table option after the comma"));
                }
            }
        }
        let partitioning = if self.is_kw(kw::PARTITION) {
            Some(partition::parse_partition_options(self)?)
        } else {
            None
        };
        let splits = self.parse_create_table_splits()?;
        let on_duplicate = if self.is_kw(kw::IGNORE) {
            self.advance();
            OnDuplicateKeyHandlingType::Ignore
        } else if self.is_kw(kw::REPLACE) {
            self.advance();
            OnDuplicateKeyHandlingType::Replace
        } else {
            OnDuplicateKeyHandlingType::Error
        };
        if self.is_kw(kw::AS) {
            self.advance();
        }
        // Go `CreateTableSelectOpt`.
        let ctas = if self.is_insert_source() {
            Some(CreateTableAsQuery {
                on_duplicate,
                query: tidb_ast::NodeBox::new(self.parse_query()?),
            })
        } else if self.is_op("(") || self.is_kw(kw::VALUES) {
            return Err(self.err_no_query());
        } else {
            None
        };
        let on_commit_delete = self.parse_global_temporary_on_commit(temporary)?;
        Ok(CreateTableStmt {
            temporary,
            on_commit_delete,
            if_not_exists,
            name: name.into(),
            like_table: None,
            columns,
            table_constraints,
            table_options,
            partitioning,
            splits,
            ctas,
        })
    }
}
