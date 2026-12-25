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

//! `ANALYZE TABLE` grammar translated from
//! `pkg/parser/ddl_drop_parser.go:252-410`.

use tidb_ast::{
    AnalyzeOption, AnalyzeOptionKind, AnalyzeTableStmt, AnalyzeTarget, HistogramOperation,
};
use tidb_lexer::TokenKind;
use tidb_lexer::kw;

#[path = "analyze/incremental.rs"]
mod incremental;

use crate::{PResult, Parser};

impl<'sql> Parser<'sql> {
    /// Parses Go's complete `AnalyzeTableStmt` grammar.
    pub(crate) fn parse_analyze_table(&mut self) -> PResult<AnalyzeTableStmt> {
        self.expect_kw(kw::ANALYZE)?;
        let no_write_to_binlog = if self.is_kw(kw::NO_WRITE_TO_BINLOG) || self.is_kw(kw::LOCAL) {
            self.advance();
            true
        } else {
            false
        };
        self.expect_kw(kw::TABLE)?;

        self.parse_analyze_table_body(no_write_to_binlog, false)
    }

    pub(crate) fn parse_analyze_table_body(
        &mut self,
        no_write_to_binlog: bool,
        incremental: bool,
    ) -> PResult<AnalyzeTableStmt> {
        let mut tables = vec![self.parse_table_name()?];
        while !incremental && self.is_op(",") {
            self.advance();
            tables.push(self.parse_table_name()?);
        }
        // Only one table alone may name partitions, indexes or columns.
        let single = tables.len() == 1;
        let mut partitions = Vec::new();
        if single && self.is_kw(kw::PARTITION) {
            self.advance();
            partitions = self.parse_identifier_list()?;
        }
        let histogram = single && partitions.is_empty();

        let target = if single && self.is_kw(kw::INDEX) {
            self.advance();
            AnalyzeTarget::Index(self.parse_index_name_list()?)
        } else if incremental {
            return Err(self.err_here("expected INDEX"));
        } else if histogram && (self.is_kw(kw::UPDATE) || self.is_kw(kw::DROP)) {
            let operation = if self.is_kw(kw::UPDATE) {
                HistogramOperation::Update
            } else {
                HistogramOperation::Drop
            };
            self.advance();
            self.expect_kw(kw::HISTOGRAM)?;
            self.expect_kw(kw::ON)?;
            let columns = self.parse_identifier_list()?;
            AnalyzeTarget::Histogram { operation, columns }
        } else if self.is_kw(kw::ALL) {
            self.advance();
            self.expect_kw(kw::COLUMNS)?;
            AnalyzeTarget::AllColumns
        } else if self.is_kw(kw::PREDICATE) {
            self.advance();
            self.expect_kw(kw::COLUMNS)?;
            AnalyzeTarget::PredicateColumns
        } else if single && self.is_kw(kw::COLUMNS) {
            self.advance();
            AnalyzeTarget::Columns(self.parse_identifier_list()?)
        } else {
            AnalyzeTarget::Default
        };

        let drops_histogram = matches!(
            target,
            AnalyzeTarget::Histogram {
                operation: HistogramOperation::Drop,
                ..
            }
        );
        let options = if drops_histogram {
            Vec::new()
        } else {
            self.parse_analyze_options()?
        };
        Ok(AnalyzeTableStmt {
            tables,
            partitions,
            no_write_to_binlog,
            target,
            options,
        })
    }

    /// Go `AnalyzeOptionListOpt`: options with commas between them or none.
    pub(crate) fn parse_analyze_options(&mut self) -> PResult<Vec<AnalyzeOption>> {
        let mut options = Vec::new();
        if !self.is_kw(kw::WITH) {
            return Ok(options);
        }
        self.advance();
        loop {
            options.push(self.parse_analyze_option()?);
            if self.is_op(",") {
                self.advance();
            } else if !self.starts_analyze_option() {
                return Ok(options);
            }
        }
    }

    fn starts_analyze_option(&self) -> bool {
        self.is_kw(kw::DEFAULT)
            || matches!(
                self.peek().kind,
                TokenKind::IntLit | TokenKind::DecLit | TokenKind::FloatLit
            )
    }

    fn parse_analyze_option(&mut self) -> PResult<AnalyzeOption> {
        if !self.starts_analyze_option() {
            return Err(self.err_here("expected an ANALYZE option"));
        }
        // Only the rates take a number that is no integer, and only the
        // sketch sizes have no default.
        let integer = self.peek().kind == TokenKind::IntLit;
        // DEFAULT resets the saved value.
        let value = if self.is_kw(kw::DEFAULT) {
            self.advance();
            None
        } else {
            Some(self.parse_num_text()?)
        };
        let kind = match self.peek().keyword {
            kw::BUCKETS if value.is_none() || integer => AnalyzeOptionKind::Buckets,
            kw::TOPN if value.is_none() || integer => AnalyzeOptionKind::TopN,
            kw::SAMPLES if value.is_none() || integer => AnalyzeOptionKind::Samples,
            kw::SAMPLERATE => AnalyzeOptionKind::SampleRate,
            kw::NDVRATE => AnalyzeOptionKind::NdvRate,
            kw::CMSKETCH if integer => {
                self.advance();
                if self.is_kw(kw::DEPTH) {
                    AnalyzeOptionKind::CmSketchDepth
                } else if self.is_kw(kw::WIDTH) {
                    AnalyzeOptionKind::CmSketchWidth
                } else {
                    return Err(self.err_here("expected WIDTH or DEPTH after CMSKETCH"));
                }
            }
            _ => return Err(self.err_here("expected an ANALYZE option name")),
        };
        self.advance();
        Ok(AnalyzeOption { value, kind })
    }
}
