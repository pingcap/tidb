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
// See the License for the specific language governing permissions and
// limitations under the License.

//! Shared index, index-part, and foreign-key action parser routines.

use tidb_ast::{
    AlterTableAlgorithm, AlterTableLockMode, CreateIndexStmt, ForeignKeyConstraintDefinition, FullTextParserSpec,
    MatchType, ReferenceDef,
    IndexAlgorithm, IndexConstraintDefinition, IndexConstraintKind, IndexKind, IndexLock,
    IndexOnlineDdl, IndexOptions, IndexPart, IndexPreSplitRegions, IndexType, IndexVisibility,
    PrimaryKeyStorage, ReferOptionType,
};
use tidb_lexer::kw;

use crate::{prec, PResult, Parser};

impl<'sql> Parser<'sql> {
    pub(crate) fn parse_create_index_stmt(&mut self) -> PResult<CreateIndexStmt> {
        self.expect_kw(kw::CREATE)?;
        let kind = if self.is_kw(kw::UNIQUE) {
            self.advance();
            IndexKind::Unique
        } else if self.is_kw(kw::FULLTEXT) {
            self.advance();
            IndexKind::Fulltext
        } else if self.is_kw(kw::SPATIAL) {
            self.advance();
            IndexKind::Spatial
        } else if self.is_kw(kw::VECTOR) {
            self.advance();
            IndexKind::Vector
        } else if self.is_kw(kw::COLUMNAR) {
            self.advance();
            IndexKind::Columnar
        } else {
            IndexKind::Ordinary
        };
        self.expect_kw(kw::INDEX)?;
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_identifier()?;
        let pre_index_type = self.parse_optional_index_type()?;
        self.expect_kw(kw::ON)?;
        let table = self.parse_table_name()?;
        // Go accepts explicit ASC and restores it as the default.
        let parts = if kind == IndexKind::Fulltext {
            self.parse_full_text_index_parts()?
        } else {
            self.parse_index_parts()?
        };
        let mut options = self.parse_index_options()?;
        if options.index_type.is_none() {
            options.index_type = pre_index_type;
        }
        let online = self.parse_index_online_ddl()?;
        Ok(CreateIndexStmt {
            kind,
            if_not_exists,
            name,
            table,
            parts,
            options,
            online,
        })
    }

    /// Parses `USING`/`TYPE` index methods in either CREATE INDEX position.
    pub(super) fn parse_optional_index_type(&mut self) -> PResult<Option<IndexType>> {
        if self.is_kw(kw::USING) || self.is_kw(kw::TYPE) {
            self.advance();
            Ok(Some(self.parse_index_type()?))
        } else {
            Ok(None)
        }
    }

    /// Parses the method vocabulary accepted by Go's `resolveIndexType`.
    fn parse_index_type(&mut self) -> PResult<IndexType> {
        let index_type = if self.is_kw(kw::BTREE) {
            IndexType::BTREE
        } else if self.is_kw(kw::HASH) {
            IndexType::HASH
        } else if self.is_kw(kw::RTREE) {
            IndexType::RTREE
        } else if self.is_kw(kw::HNSW) {
            IndexType::HNSW
        } else if self.is_kw(kw::HYPO) {
            IndexType::HYPO
        } else if self.is_kw(kw::INVERTED) {
            IndexType::INVERTED
        } else {
            return Err(self.err_here("expected index type"));
        };
        self.advance();
        Ok(index_type)
    }

    /// Go `IndexOptionList`: a repeated option replaces the earlier one,
    /// but for an empty string, a zero size and `LOCAL`, which replace
    /// nothing, and `AUTO`, which yields to written boundaries.
    pub(super) fn parse_index_options(&mut self) -> PResult<IndexOptions> {
        let mut options = IndexOptions::default();
        loop {
            if self.is_kw(kw::USING) || self.is_kw(kw::TYPE) {
                self.advance();
                options.index_type = Some(self.parse_index_type()?);
            } else if self.is_kw(kw::KEY_BLOCK_SIZE) {
                self.advance();
                self.accept_eq();
                let size = self.parse_length_num()?;
                if size > 0 {
                    options.key_block_size = Some(size);
                }
            } else if self.is_kw(kw::ADD_COLUMNAR_REPLICA_ON_DEMAND) {
                self.advance();
                options.add_columnar_replica_on_demand = 1;
            } else if self.is_kw(kw::COMMENT) {
                self.advance();
                let comment = self.parse_string_literal("expected index comment")?;
                if !comment.is_empty() {
                    options.comment = Some(comment);
                }
            } else if self.is_kw(kw::WITH) {
                self.advance();
                self.expect_kw(kw::PARSER)?;
                options.full_text_parser = Some(self.parse_full_text_parser_spec()?);
            } else if self.is_kw(kw::VISIBLE) {
                self.advance();
                options.visibility = Some(IndexVisibility::Visible);
            } else if self.is_kw(kw::INVISIBLE) {
                self.advance();
                options.visibility = Some(IndexVisibility::Invisible);
            } else if self.is_kw(kw::CLUSTERED) {
                self.advance();
                options.primary_key_storage = Some(PrimaryKeyStorage::Clustered);
            } else if self.is_kw(kw::NONCLUSTERED) {
                self.advance();
                options.primary_key_storage = Some(PrimaryKeyStorage::NonClustered);
            } else if self.is_kw(kw::PRE_SPLIT_REGIONS) {
                self.advance();
                self.accept_eq();
                if self.is_kw(kw::AUTO) {
                    self.advance();
                    options.pre_split_regions.get_or_insert(IndexPreSplitRegions::Auto);
                } else if self.is_op("(") {
                    self.advance();
                    let split = self.parse_split_option()?;
                    self.expect_op(")")?;
                    options.pre_split_regions = Some(IndexPreSplitRegions::Boundaries(split));
                } else {
                    options.pre_split_regions = Some(IndexPreSplitRegions::Count(self.parse_int64_num()?));
                }
            } else if self.is_kw(kw::WHERE) {
                self.advance();
                options.condition = Some(self.parse_expression(prec::NONE)?);
            } else if self.is_kw(kw::GLOBAL) {
                self.advance();
                options.global = true;
            } else if self.is_kw(kw::LOCAL) {
                self.advance();
            } else if self.is_kw(kw::SECONDARY_ENGINE_ATTRIBUTE) {
                self.advance();
                self.accept_eq();
                let attribute = self.parse_string_literal("expected SECONDARY_ENGINE_ATTRIBUTE string")?;
                if !attribute.is_empty() {
                    options.secondary_engine_attribute = Some(attribute);
                }
            } else {
                return Ok(options);
            }
        }
    }

    /// Go `FullTextParserSpec`.
    pub(crate) fn parse_full_text_parser_spec(&mut self) -> PResult<FullTextParserSpec> {
        let mut spec = FullTextParserSpec::by_sql_name(&self.parse_identifier()?);
        spec.no_backslash_escapes = self.no_backslash_escapes;
        if self.is_op("(") {
            self.advance();
            loop {
                self.parse_full_text_parser_param(&mut spec)?;
                if !self.is_op(",") {
                    break;
                }
                self.advance();
            }
            self.expect_op(")")?;
        }
        spec.validate_params().map_err(|conflict| self.err_action(&conflict))?;
        Ok(spec)
    }

    /// Go `FullTextParserParam`, merged into `spec`.
    fn parse_full_text_parser_param(&mut self, spec: &mut FullTextParserSpec) -> PResult<()> {
        let word = self.peek().keyword;
        if !matches!(word, kw::MIN_GRAM | kw::MAX_GRAM | kw::GRANULARITY | kw::LOWER_CASE | kw::DELIMITER) {
            return Err(self.err_here("expected a full-text parser parameter"));
        }
        let name = self.bump().text.to_ascii_uppercase();
        self.accept_eq();
        let written_twice = match word {
            kw::MIN_GRAM | kw::MAX_GRAM => {
                let value = self.parse_length_num()?;
                let ngram = spec.ngram.get_or_insert_with(Default::default);
                let param = if word == kw::MIN_GRAM { &mut ngram.min_gram } else { &mut ngram.max_gram };
                param.replace(value).is_some()
            }
            kw::GRANULARITY => {
                let value = self.parse_string_lit()?;
                let ngram = spec.ngram.get_or_insert_with(Default::default);
                ngram.granularity.replace(value).is_some()
            }
            kw::LOWER_CASE => {
                let value = self.parse_boolean()?;
                let ngram = spec.ngram.get_or_insert_with(Default::default);
                ngram.lower_case.replace(value).is_some()
            }
            _ => {
                let value = self.parse_string_lit()?;
                let path_hierarchy = spec.path_hierarchy.get_or_insert_with(Default::default);
                path_hierarchy.delimiter.replace(value).is_some()
            }
        };
        if written_twice {
            return Err(self.err_action(&format!("duplicate fulltext parser parameter {name}")));
        }
        Ok(())
    }

    /// Go `'(' FullTextIndexPartSpecificationList ')'`: columns alone, each
    /// with parsers of its own or none.
    pub(super) fn parse_full_text_index_parts(&mut self) -> PResult<Vec<IndexPart>> {
        self.expect_op("(")?;
        let mut parts = Vec::new();
        loop {
            let mut qualifier = self.parse_column_name()?;
            let name = qualifier.pop().expect("a column name has a part").to_string();
            let mut parsers = Vec::new();
            if self.is_kw(kw::WITH) {
                self.advance();
                self.expect_op("(")?;
                loop {
                    parsers.push(self.parse_full_text_parser_spec()?);
                    if !self.is_op(",") {
                        break;
                    }
                    self.advance();
                }
                self.expect_op(")")?;
            }
            parts.push(IndexPart::Column {
                qualifier,
                name,
                prefix_len: None,
                desc: false,
                parsers,
            });
            if !self.is_op(",") {
                break;
            }
            self.advance();
        }
        self.expect_op(")")?;
        Ok(parts)
    }

    /// Go `IndexLockAndAlgorithmOpt`: each clause at most once, in either
    /// order.
    pub(super) fn parse_index_online_ddl(&mut self) -> PResult<IndexOnlineDdl> {
        let mut online = IndexOnlineDdl::default();
        let lock_first = self.is_kw(kw::LOCK);
        if lock_first {
            online.lock = self.parse_index_lock()?;
        }
        if self.is_kw(kw::ALGORITHM) {
            online.algorithm = match self.parse_algorithm_clause()? {
                AlterTableAlgorithm::Default => None,
                AlterTableAlgorithm::Copy => Some(IndexAlgorithm::Copy),
                AlterTableAlgorithm::Inplace => Some(IndexAlgorithm::Inplace),
                AlterTableAlgorithm::Instant => Some(IndexAlgorithm::Instant),
            };
            if !lock_first && self.is_kw(kw::LOCK) {
                online.lock = self.parse_index_lock()?;
            }
        }
        Ok(online)
    }

    fn parse_index_lock(&mut self) -> PResult<Option<IndexLock>> {
        Ok(match self.parse_lock_clause()? {
            AlterTableLockMode::Default => None,
            AlterTableLockMode::None => Some(IndexLock::None),
            AlterTableLockMode::Shared => Some(IndexLock::Shared),
            AlterTableLockMode::Exclusive => Some(IndexLock::Exclusive),
        })
    }

    /// Parses the index-bearing portion shared by CREATE TABLE constraints
    /// and ALTER TABLE ADD constraints. It is the direct counterpart to Go's
    /// `parseIndexDefinition`: pre-list USING/TYPE merges into post-list
    /// options only when the latter did not override the method.
    pub(super) fn parse_index_constraint(
        &mut self,
        kind: IndexConstraintKind,
        if_not_exists: bool,
        name: Option<String>,
        is_empty_index: bool,
        pre_index_type: Option<IndexType>,
    ) -> PResult<IndexConstraintDefinition> {
        let parts = if kind == IndexConstraintKind::Fulltext {
            self.parse_full_text_index_parts()?
        } else {
            self.parse_index_parts()?
        };
        let mut options = self.parse_index_options()?;
        // The type before the columns wins here, unlike in CREATE INDEX.
        options.index_type = pre_index_type.or(options.index_type);
        Ok(IndexConstraintDefinition {
            kind,
            if_not_exists,
            name,
            is_empty_index,
            parts,
            options,
        })
    }

    /// Parses Go's `FOREIGN KEY ... REFERENCES` payload without flattening
    /// its key parts, optional referenced-part list, or MATCH mode.
    pub(super) fn parse_foreign_key_constraint(
        &mut self,
        name: Option<String>,
        if_not_exists: bool,
    ) -> PResult<ForeignKeyConstraintDefinition> {
        let parts = self.parse_index_parts()?;
        let reference = self.parse_foreign_key_reference()?;
        Ok(ForeignKeyConstraintDefinition {
            name,
            if_not_exists,
            parts,
            reference,
        })
    }

    /// Parses Go's `ast.ReferenceDef`, the single reusable payload behind
    /// both table-level `FOREIGN KEY (...) REFERENCES ...` constraints and a
    /// column's own `REFERENCES ...` option.
    pub(super) fn parse_foreign_key_reference(&mut self) -> PResult<ReferenceDef> {
        self.expect_kw(kw::REFERENCES)?;
        let table = Some(self.parse_table_name()?);
        let reference_parts = if self.is_op("(") {
            Some(self.parse_index_parts()?)
        } else {
            None
        };
        let match_type = if self.is_kw(kw::MATCH) {
            self.advance();
            let match_type = if self.is_kw(kw::FULL) {
                self.advance();
                MatchType::Full
            } else if self.is_kw(kw::PARTIAL) {
                self.advance();
                MatchType::Partial
            } else if self.is_kw(kw::SIMPLE) {
                self.advance();
                MatchType::Simple
            } else {
                return Err(self.err_here("expected FULL, PARTIAL or SIMPLE after MATCH"));
            };
            self.warn_near_next("The MATCH clause is parsed but ignored by all storage engines.");
            match_type
        } else {
            MatchType::None
        };
        let mut on_delete = None;
        let mut on_update = None;
        // Go `OnDeleteUpdateOpt`: each at most once, in either order.
        for _ in 0..2 {
            if !self.is_kw(kw::ON) {
                break;
            }
            let (action, word) = if self.is_kw_at(1, kw::DELETE) {
                (&mut on_delete, kw::DELETE)
            } else {
                (&mut on_update, kw::UPDATE)
            };
            if action.is_some() {
                return Err(self.err_at(1, "expected the other of ON DELETE and ON UPDATE"));
            }
            self.advance();
            self.expect_kw(word)?;
            *action = Some(self.parse_referential_action()?);
        }
        let given = |action: &ReferOptionType| *action != ReferOptionType::NoOption;
        Ok(ReferenceDef {
            table,
            parts: reference_parts,
            match_type,
            on_delete: on_delete.filter(given),
            on_update: on_update.filter(given),
        })
    }

    /// Parses Go's shared `IndexPartSpecificationList`: column parts may
    /// carry a prefix length and direction, while functional parts use an
    /// additional pair of parentheses. PRIMARY/UNIQUE keys and ordinary
    /// indexes intentionally meet here so no CREATE TABLE route can erase
    /// index-part syntax that Go keeps in the AST.
    pub(super) fn parse_index_parts(&mut self) -> PResult<Vec<IndexPart>> {
        self.expect_op("(")?;
        let mut parts = Vec::new();
        loop {
            let mut part = if self.is_op("(") {
                self.advance();
                let expr = self.parse_expression(prec::NONE)?;
                self.expect_op(")")?;
                IndexPart::Expr { expr, desc: false }
            } else {
                let mut qualifier = self.parse_column_name()?;
                let name = qualifier.pop().expect("a column name has a part").to_string();
                let prefix_len = if self.is_op("(") {
                    self.advance();
                    let length = self.parse_length_num()?;
                    self.expect_op(")")?;
                    // Go `int($2)`.
                    Some(length as i64)
                } else {
                    None
                };
                IndexPart::Column {
                    qualifier,
                    name,
                    prefix_len,
                    desc: false,
                    parsers: Vec::new(),
                }
            };
            if self.is_kw(kw::DESC) {
                self.advance();
                match &mut part {
                    IndexPart::Column { desc, .. } | IndexPart::Expr { desc, .. } => *desc = true,
                }
            } else if self.is_kw(kw::ASC) {
                // Go parses ASC but restores the default direction silently.
                self.advance();
            }
            parts.push(part);
            if !self.is_op(",") {
                break;
            }
            self.advance();
        }
        self.expect_op(")")?;
        Ok(parts)
    }

    /// Parses a `FOREIGN KEY`'s `ON DELETE`/`ON UPDATE` action, positioned
    /// right after the `DELETE`/`UPDATE` keyword.
    pub(super) fn parse_referential_action(&mut self) -> PResult<ReferOptionType> {
        if self.is_kw(kw::CASCADE) {
            self.advance();
            Ok(ReferOptionType::Cascade)
        } else if self.is_kw(kw::RESTRICT) {
            self.advance();
            Ok(ReferOptionType::Restrict)
        } else if self.is_kw(kw::SET) {
            self.advance();
            if self.is_kw(kw::NULL) {
                self.advance();
                Ok(ReferOptionType::SetNull)
            } else if self.is_kw(kw::DEFAULT) {
                self.advance();
                self.warn_near_next(
                    "The SET DEFAULT clause is parsed but ignored by all storage engines.",
                );
                Ok(ReferOptionType::SetDefault)
            } else {
                Err(self.err_here("expected NULL or DEFAULT after SET"))
            }
        } else if self.is_kw(kw::NO) {
            self.advance();
            self.expect_kw(kw::ACTION)?;
            Ok(ReferOptionType::NoAction)
        } else {
            Err(self.err_here("expected a referential action"))
        }
    }
}
