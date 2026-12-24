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

//! `CREATE TABLE`, `ALTER TABLE`, and the standalone `RENAME TABLE` /
//! `DROP TABLE` statements. Called from `crate::Parser::parse_statement`.

use tidb_ast::{
    AdminStmt, AlterOrderItem, AlterPartitionAction, AlterTableAction, AlterTableAlgorithm,
    AlterTableStmt, AnalyzeTableStmt, ColumnOption, ColumnPosition, CompactReplicaKind,
    CreateTableTemporary, CreateViewStmt, DatabaseOption, DdlStmt, DropIndexAlgorithm,
    DropIndexLock, DropIndexStmt, DropTableStmt, DropTemporary, Expr, FlashbackDatabaseStmt,
    FlashbackTableStmt, FlashbackToTimestampStmt, IndexConstraintKind, OptimizeTableStmt,
    RecoverTableStmt, RenameTableStmt, RepairTableStmt, SplitOption, SplitRegionStmt, SplitTarget,
    Stmt, TableLock, TableLockType, UserSpec, ViewAlgorithm, ViewCheckOption, ViewSecurity,
};
use tidb_charset::{collation_name, known_charset_name};
use tidb_lexer::kw;
use tidb_lexer::TokenKind;

use crate::{prec, PResult, Parser};

#[path = "ddl/alter.rs"]
mod alter;
#[path = "ddl/check.rs"]
mod check;
#[path = "ddl/column.rs"]
mod column;
#[path = "ddl/column/generated.rs"]
mod column_generated;
#[path = "ddl/column/options.rs"]
mod column_options;
#[path = "ddl/column/time.rs"]
mod column_time;
#[path = "ddl/create.rs"]
mod create;
#[path = "ddl/create_split.rs"]
mod create_split;
#[path = "ddl/field_type.rs"]
mod field_type;
#[path = "ddl/index.rs"]
mod index;
#[path = "ddl/column/inline_key.rs"]
mod inline_key;
#[path = "ddl_partition.rs"]
mod partition;
#[path = "ddl/table_option.rs"]
mod table_option;

fn is_affinity_policy(action: &AlterTableAction) -> bool {
    matches!(
        action,
        AlterTableAction::SetAffinityPolicy { .. }
            | AlterTableAction::Partition(AlterPartitionAction::SetAffinityPolicy { .. })
    )
}

impl<'sql> Parser<'sql> {
    pub(crate) fn parse_recover_table(&mut self) -> PResult<RecoverTableStmt> {
        self.expect_kw(kw::RECOVER)?;
        self.expect_kw(kw::TABLE)?;
        if self.is_kw(kw::BY) {
            self.advance();
            self.expect_kw(kw::JOB)?;
            let token = self.peek().clone();
            if token.kind != TokenKind::IntLit {
                return Err(self.err_here("expected RECOVER TABLE job ID"));
            }
            self.advance();
            let job_id = token
                .text
                .parse::<i64>()
                .map_err(|_| self.err_here("RECOVER TABLE job ID out of range"))?;
            return Ok(RecoverTableStmt {
                job_id,
                table: None,
                job_num: 0,
            });
        }
        let table = self.parse_table_name()?;
        let job_num = if self.peek().kind == TokenKind::IntLit {
            self.bump()
                .text
                .parse::<i64>()
                .map_err(|_| self.err_here("RECOVER TABLE job count out of range"))?
        } else {
            0
        };
        Ok(RecoverTableStmt {
            job_id: 0,
            table: Some(table),
            job_num,
        })
    }

    pub(crate) fn parse_flashback_statement(&mut self) -> PResult<DdlStmt> {
        self.expect_kw(kw::FLASHBACK)?;
        if self.is_kw(kw::CLUSTER) {
            self.advance();
            return Ok(DdlStmt::FlashbackToTimestamp(Box::new(
                self.parse_flashback_timestamp_tail(Vec::new(), String::new())?,
            )));
        }
        if self.is_kw(kw::TABLE) {
            self.advance();
            let mut tables = vec![self.parse_table_name()?];
            while self.is_op(",") {
                self.advance();
                tables.push(self.parse_table_name()?);
            }
            if self.is_flashback_timestamp_tail() {
                return Ok(DdlStmt::FlashbackToTimestamp(Box::new(
                    self.parse_flashback_timestamp_tail(tables, String::new())?,
                )));
            }
            let new_name = if self.is_kw(kw::TO) {
                self.advance();
                self.parse_any_token_name()
            } else {
                String::new()
            };
            return Ok(DdlStmt::FlashbackTable(Box::new(FlashbackTableStmt {
                table: tables.into_iter().next(),
                new_name,
            })));
        }
        if self.is_kw(kw::DATABASE) || self.is_kw(kw::SCHEMA) {
            self.advance();
            let database_name = self.parse_ident_like_name()?;
            if self.is_flashback_timestamp_tail() {
                return Ok(DdlStmt::FlashbackToTimestamp(Box::new(
                    self.parse_flashback_timestamp_tail(Vec::new(), database_name)?,
                )));
            }
            let new_name = if self.is_kw(kw::TO) {
                self.advance();
                Some(self.parse_any_token_name())
            } else {
                None
            };
            return Ok(DdlStmt::FlashbackDatabase(Box::new(
                FlashbackDatabaseStmt {
                    name: database_name,
                    new_name,
                },
            )));
        }
        Err(self.err_here("expected CLUSTER, TABLE, DATABASE, or SCHEMA"))
    }

    fn is_flashback_timestamp_tail(&self) -> bool {
        (self.is_kw(kw::TO) && self.is_kw_at(1, kw::TIMESTAMP) && self.peek_n(2).kind == TokenKind::Str)
            || (self.is_kw(kw::TO) && self.is_kw_at(1, kw::TSO))
    }

    fn parse_flashback_timestamp_tail(
        &mut self,
        tables: Vec<tidb_ast::NamePath>,
        database_name: String,
    ) -> PResult<FlashbackToTimestampStmt> {
        self.expect_kw(kw::TO)?;
        if self.is_kw(kw::TIMESTAMP) {
            self.advance();
            if self.peek().kind != TokenKind::Str {
                return Err(self.err_here("FLASHBACK TIMESTAMP requires a string literal"));
            }
            let timestamp = self.bumped_string();
            return Ok(FlashbackToTimestampStmt {
                flashback_ts: Some(Expr::RawString(timestamp)),
                flashback_tso: 0,
                tables,
                database_name,
            });
        }
        self.expect_kw(kw::TSO)?;
        if self.peek().kind != TokenKind::IntLit {
            return Err(self.err_here("FLASHBACK TSO requires a positive integer"));
        }
        let flashback_tso = self
            .bump()
            .text
            .parse::<u64>()
            .map_err(|_| self.err_here("FLASHBACK TSO out of range"))?;
        if flashback_tso == 0 {
            return Err(self.err_here("FLASHBACK TSO must be positive"));
        }
        Ok(FlashbackToTimestampStmt {
            flashback_ts: None,
            flashback_tso,
            tables,
            database_name,
        })
    }

    pub(crate) fn parse_optimize_table(&mut self) -> PResult<OptimizeTableStmt> {
        self.expect_kw(kw::OPTIMIZE)?;
        let no_write_to_binlog = if self.is_kw(kw::LOCAL) || self.is_kw(kw::NO_WRITE_TO_BINLOG) {
            self.advance();
            true
        } else {
            false
        };
        if self.is_kw(kw::TABLE) || self.is_kw(kw::TABLES) {
            self.advance();
        } else {
            return Err(self.err_here("expected TABLE"));
        }
        let mut tables = vec![self.parse_table_name()?];
        while self.is_op(",") {
            self.advance();
            tables.push(self.parse_table_name()?);
        }
        Ok(OptimizeTableStmt {
            no_write_to_binlog,
            tables,
        })
    }

    pub(crate) fn parse_repair_table(&mut self) -> PResult<RepairTableStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::REPAIR)?;
        self.expect_kw(kw::TABLE)?;
        let table = self.parse_table_name()?;
        let create = self.parse_create_table_stmt()?;
        Ok(RepairTableStmt { table, create })
    }

    /// Parses Go's `parseCreateDatabaseStmt`, keeping its options as typed
    /// AST data rather than accepting them and then losing them before
    /// canonical restore. Go's parser test proves `CREATE SCHEMA` maps to the
    /// same `CreateDatabaseStmt` and restores as `CREATE DATABASE`.
    pub(crate) fn parse_create_database_stmt(&mut self) -> PResult<(bool, String, Vec<DatabaseOption>)> {
        self.expect_kw(kw::CREATE)?;
        if self.is_kw(kw::DATABASE) || self.is_kw(kw::SCHEMA) {
            self.advance();
        } else {
            return Err(self.err_here("expected DATABASE or SCHEMA"));
        }
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_ident_like_name()?;
        let options = self.parse_database_options()?;
        Ok((if_not_exists, name, options))
    }

    /// Parses Go's `ALTER {DATABASE|SCHEMA} [name] option [, option ...]`.
    /// A missing name means the current default database; `CHARSET` itself is
    /// deliberately NOT a name-omitting option starter because Go's grammar
    /// resolves that ambiguous one-word spelling as a database name.
    pub(crate) fn parse_alter_database(
        &mut self,
    ) -> PResult<(Option<String>, Vec<DatabaseOption>)> {
        self.expect_kw(kw::ALTER)?;
        if self.is_kw(kw::DATABASE) || self.is_kw(kw::SCHEMA) {
            self.advance();
        } else {
            return Err(self.err_here("expected DATABASE or SCHEMA"));
        }
        let name = if self.starts_alter_database_option() {
            None
        } else {
            Some(self.parse_ident_like_name()?)
        };
        // Go `AlterDatabaseOptionList`'s `"READ" "ONLY" EqOpt
        // DatabaseReadOnlyOpt` arm (bf712cf67f6): the statement's only
        // option, `DEFAULT` or the number 0 or 1.
        if self.is_kw(kw::READ) && self.is_kw_at(1, kw::ONLY) {
            self.bump();
            self.bump();
            if self.is_op("=") {
                self.bump();
            }
            let value = if self.is_kw(kw::DEFAULT) {
                self.bump();
                "DEFAULT"
            } else {
                let token = self.peek().clone();
                if token.kind != TokenKind::IntLit {
                    return Err(self.err_here("expected DEFAULT, 0 or 1 after READ ONLY"));
                }
                match token.text.parse::<u64>() {
                    Ok(0) => "0",
                    Ok(1) => "1",
                    _ => return Err(self.err_here("READ ONLY takes DEFAULT, 0 or 1")),
                }
            };
            if value != "DEFAULT" {
                self.bump();
            }
            return Ok((name, vec![DatabaseOption::ReadOnly(value.to_owned())]));
        }
        let options = self.parse_database_options()?;
        if options.is_empty() {
            return Err(self.err_here("expected an ALTER DATABASE option"));
        }
        Ok((name, options))
    }

    fn starts_alter_database_option(&self) -> bool {
        self.is_kw(kw::CHARACTER)
            || self.is_kw(kw::CHAR)
            || (self.is_kw(kw::READ) && self.is_kw_at(1, kw::ONLY))
            || self.is_kw(kw::COLLATE)
            || self.is_kw(kw::DEFAULT)
            || self.is_kw(kw::ENCRYPTION)
            || self.is_kw(kw::PLACEMENT)
            || self.is_kw(kw::SET)
    }

    /// Direct structural port of Go's `parseDatabaseOptions`. The shared DDL
    /// charset validator keeps this on TiDB's supported seven-name subset;
    /// recognized-but-unsupported MySQL names fail at the same parser boundary.
    fn parse_database_options(&mut self) -> PResult<Vec<DatabaseOption>> {
        let mut options = Vec::new();
        loop {
            let had_default = if self.is_kw(kw::DEFAULT) {
                self.advance();
                true
            } else {
                false
            };

            let option = if self.is_kw(kw::CHARACTER) || self.is_kw(kw::CHAR) {
                self.advance();
                if self.is_kw(kw::SET) {
                    self.advance();
                }
                if self.is_op("=") {
                    self.advance();
                }
                let raw = self.parse_table_option_word()?;
                let name = field_type::canonical_field_charset(&raw)
                    .ok_or_else(|| {
                        self.err_coded(
                            &crate::parser_errors::ERR_UNKNOWN_CHARACTER_SET,
                            &format!("Unknown character set: '{raw}'"),
                        )
                    })?
                    .to_owned();
                DatabaseOption::CharacterSet(name)
            } else if self.is_kw(kw::CHARSET) {
                self.advance();
                if self.is_op("=") {
                    self.advance();
                }
                let raw = self.parse_table_option_word()?;
                let name = field_type::canonical_field_charset(&raw)
                    .ok_or_else(|| {
                        self.err_coded(
                            &crate::parser_errors::ERR_UNKNOWN_CHARACTER_SET,
                            &format!("Unknown character set: '{raw}'"),
                        )
                    })?
                    .to_owned();
                DatabaseOption::CharacterSet(name)
            } else if self.is_kw(kw::COLLATE) {
                self.advance();
                if self.is_op("=") {
                    self.advance();
                }
                let raw = self.parse_table_option_word()?;
                let collation = collation_name(&raw).ok_or_else(|| {
                    self.err_coded(
                        &tidb_charset::charset_errors::ERR_UNKNOWN_COLLATION,
                        &format!("Unknown collation: '{raw}'"),
                    )
                })?;
                DatabaseOption::Collate(collation.to_owned())
            } else if self.is_kw(kw::ENCRYPTION) {
                self.advance();
                if self.is_op("=") {
                    self.advance();
                }
                let token = self.peek().clone();
                if token.kind != TokenKind::Str {
                    return Err(self.err_here("expected a string literal after ENCRYPTION"));
                }
                self.advance();
                let value = self.decode_string(&token.text);
                if !matches!(value.as_str(), "Y" | "y" | "N" | "n") {
                    return Err(self.err_coded(
                        &crate::parser_errors::ERR_WRONG_VALUE,
                        &format!("Incorrect argument (should be Y or N) value: '{value}'"),
                    ));
                }
                DatabaseOption::Encryption(value)
            } else if self.is_kw(kw::PLACEMENT) {
                self.advance();
                if self.is_kw(kw::POLICY) {
                    self.advance();
                }
                let name = if self.is_kw(kw::SET) && self.is_kw_at(1, kw::DEFAULT) {
                    self.advance();
                    self.advance();
                    "DEFAULT".to_owned()
                } else {
                    if self.is_op("=") {
                        self.advance();
                    }
                    if self.is_kw(kw::DEFAULT) {
                        self.advance();
                        "DEFAULT".to_owned()
                    } else {
                        self.parse_any_token_name()
                    }
                };
                DatabaseOption::PlacementPolicy(name)
            } else if self.is_kw(kw::SET) && self.is_kw_at(1, kw::TIFLASH) {
                self.advance();
                self.advance();
                self.expect_kw(kw::REPLICA)?;
                let token = self.peek().clone();
                if token.kind != TokenKind::IntLit {
                    return Err(self.err_here("expected an integer after SET TIFLASH REPLICA"));
                }
                self.advance();
                let count = token
                    .text
                    .parse()
                    .map_err(|_| self.err_here("TIFLASH replica count is out of range"))?;
                let mut labels = Vec::new();
                if self.is_kw(kw::LOCATION) {
                    self.advance();
                    self.expect_kw(kw::LABELS)?;
                    loop {
                        let token = self.peek().clone();
                        if token.kind != TokenKind::Str {
                            return Err(self.err_here("expected a TiFlash location label string"));
                        }
                        self.advance();
                        labels.push(self.decode_string(&token.text));
                        if !self.is_op(",") {
                            break;
                        }
                        self.advance();
                    }
                }
                DatabaseOption::SetTiFlashReplica { count, labels }
            } else if had_default {
                return Err(self.err_here(
                    "expected CHARACTER SET/CHARSET/COLLATE/ENCRYPTION/PLACEMENT POLICY after DEFAULT",
                ));
            } else {
                break;
            };
            options.push(option);
        }
        Ok(options)
    }

    /// Parses Go's standalone `LOCK TABLE[S]` grammar from
    /// `set_explain_parser.go`. The source parser deliberately accepts a
    /// missing mode and leaves Go's zero-value `TableLockNone` in the AST,
    /// which canonical restore then prints as `NONE`.
    pub(crate) fn parse_lock_tables(&mut self) -> PResult<Vec<TableLock>> {
        self.expect_kw(kw::LOCK)?;
        if self.is_kw(kw::TABLES) {
            self.advance();
        } else {
            self.expect_kw(kw::TABLE)?;
        }

        let mut locks = vec![self.parse_table_lock()?];
        while self.is_op(",") {
            self.advance();
            locks.push(self.parse_table_lock()?);
        }
        Ok(locks)
    }

    /// Parses one `table_name READ [LOCAL] | WRITE [LOCAL]` lock element.
    ///
    /// This intentionally has no `else` error arm after the table path. Go's
    /// `parseTableLock` returns its zero-value lock type when no mode follows,
    /// and `TableLockType::NONE` is observable in the restored SQL.
    fn parse_table_lock(&mut self) -> PResult<TableLock> {
        let table = self.parse_lock_table_path()?;
        let lock_type = if self.is_kw(kw::READ) {
            self.advance();
            if self.is_kw(kw::LOCAL) {
                self.advance();
                TableLockType::READ_LOCAL
            } else {
                TableLockType::READ
            }
        } else if self.is_kw(kw::WRITE) {
            self.advance();
            if self.is_kw(kw::LOCAL) {
                self.advance();
                TableLockType::WRITE_LOCAL
            } else {
                TableLockType::WRITE
            }
        } else {
            TableLockType::NONE
        };
        Ok(TableLock { table, lock_type })
    }

    /// Direct equivalent of Go's `parseTableName` for the narrow table-lock
    /// grammar. Unlike ordinary Rust name paths, Go allows any keyword token
    /// in this unambiguous table-name slot and accepts `*.table` too.
    fn parse_lock_table_path(&mut self) -> PResult<tidb_ast::NamePath> {
        if self.is_op("*") && self.is_op_at(1, ".") {
            self.advance();
            self.advance();
            return Ok(tidb_ast::name_path([tidb_ast::Name::new_inline("*"), self.parse_lock_table_name()?]));
        }

        let mut table = tidb_ast::NamePath::new();
        table.push(self.parse_lock_table_name()?);
        if self.is_op(".") {
            self.advance();
            table.push(self.parse_lock_table_name()?);
        }
        Ok(table)
    }

    fn parse_lock_table_name(&mut self) -> PResult<tidb_ast::Name> {
        match self.peek().kind {
            TokenKind::Ident | TokenKind::Keyword | TokenKind::CharsetIntroducer => {
                Ok(tidb_ast::Name::new(&*self.bump().text))
            }
            _ => Err(self.err_here("expected LOCK TABLES table name")),
        }
    }

    /// Parses Go's `UNLOCK TABLE[S]` grammar from `admin_stmt_parser.go`.
    pub(crate) fn parse_unlock_tables(&mut self) -> PResult<()> {
        self.expect_kw(kw::UNLOCK)?;
        if self.is_kw(kw::TABLES) {
            self.advance();
            Ok(())
        } else {
            self.expect_kw(kw::TABLE)
        }
    }

    /// Parses Go's `DROP [HYPO] INDEX [IF EXISTS] name ON table` grammar,
    /// including its shared two-slot `ALGORITHM` / `LOCK` suffix. `DEFAULT`
    /// suffixes intentionally become absent because Go's AST restore omits
    /// them; `HYPO` is retained structurally but likewise omitted on restore.
    pub(crate) fn parse_drop_index(&mut self) -> PResult<DropIndexStmt> {
        self.expect_kw(kw::DROP)?;
        let is_hypo = if self.is_kw(kw::HYPO) {
            self.advance();
            true
        } else {
            false
        };
        self.expect_kw(kw::INDEX)?;
        let if_exists = self.parse_if_exists()?;
        let name = self.bumped_table_name();
        self.expect_kw(kw::ON)?;
        let table = self.parse_table_name()?;
        let (algorithm, lock) = self.parse_drop_index_lock_and_algorithm()?;
        Ok(DropIndexStmt {
            is_hypo,
            if_exists,
            name,
            table,
            algorithm,
            lock,
        })
    }

    /// Direct source translation of Go's `parseIndexLockAndAlgorithm`: its
    /// two passes intentionally allow either source order and overwrite a
    /// repeated characteristic with the later one, while restore emits the
    /// fixed algorithm-then-lock order.
    fn parse_drop_index_lock_and_algorithm(
        &mut self,
    ) -> PResult<(Option<DropIndexAlgorithm>, Option<DropIndexLock>)> {
        let mut algorithm = None;
        let mut lock = None;
        for _ in 0..2 {
            if self.is_kw(kw::ALGORITHM) {
                self.advance();
                if self.is_op("=") {
                    self.advance();
                }
                algorithm = if self.is_kw(kw::DEFAULT) {
                    self.advance();
                    None
                } else if self.is_kw(kw::INPLACE) {
                    self.advance();
                    Some(DropIndexAlgorithm::Inplace)
                } else if self.is_kw(kw::COPY) {
                    self.advance();
                    Some(DropIndexAlgorithm::Copy)
                } else if self.is_kw(kw::INSTANT) {
                    self.advance();
                    Some(DropIndexAlgorithm::Instant)
                } else {
                    return Err(self.err_here("expected DROP INDEX algorithm"));
                };
            } else if self.is_kw(kw::LOCK) {
                self.advance();
                if self.is_op("=") {
                    self.advance();
                }
                lock = if self.is_kw(kw::DEFAULT) {
                    self.advance();
                    None
                } else if self.is_kw(kw::NONE) {
                    self.advance();
                    Some(DropIndexLock::None)
                } else if self.is_kw(kw::SHARED) {
                    self.advance();
                    Some(DropIndexLock::Shared)
                } else if self.is_kw(kw::EXCLUSIVE) {
                    self.advance();
                    Some(DropIndexLock::Exclusive)
                } else {
                    return Err(self.err_here("expected DROP INDEX lock"));
                };
            } else {
                break;
            }
        }
        Ok((algorithm, lock))
    }

    /// Parses Go's standalone region-management grammar:
    /// `SPLIT [REGION FOR] [PARTITION] TABLE name [PARTITION (...)] [INDEX name]`
    /// followed by either `BY` point tuples or `BETWEEN` bounds.
    pub(crate) fn parse_split_region(&mut self) -> PResult<SplitRegionStmt> {
        self.expect_kw(kw::SPLIT)?;
        let region_for = if self.is_kw(kw::REGION) {
            self.advance();
            self.expect_kw(kw::FOR)?;
            true
        } else {
            false
        };
        let partition_syntax = if self.is_kw(kw::PARTITION) {
            self.advance();
            true
        } else {
            false
        };
        self.expect_kw(kw::TABLE)?;
        let table = self.parse_name_path()?;
        let partitions = if self.is_kw(kw::PARTITION) {
            self.advance();
            self.parse_split_partition_names()?
        } else {
            Vec::new()
        };
        let index = if self.is_kw(kw::INDEX) {
            self.advance();
            Some(self.parse_name_or_keyword()?)
        } else {
            None
        };
        let option = self.parse_split_option()?;
        Ok(SplitRegionStmt {
            region_for,
            partition_syntax,
            table,
            partitions,
            index,
            option,
        })
    }

    /// Parses the exact parenthesized partition-name list used by standalone
    /// `SPLIT ... TABLE`.  Go's hand parser accepts identifier-like names in
    /// this one grammar, unlike the stricter DML table-reference partition
    /// helper.
    fn parse_split_partition_names(&mut self) -> PResult<Vec<String>> {
        self.expect_op("(")?;
        let mut names = vec![self.parse_name_or_keyword()?];
        while self.is_op(",") {
            self.advance();
            names.push(self.parse_name_or_keyword()?);
        }
        self.expect_op(")")?;
        Ok(names)
    }

    /// Parses the common Go `SplitOption` grammar without converting a split
    /// tuple into `Expr::Row`: the AST's own restore has a distinct ordinary
    /// parenthesized tuple representation.
    fn parse_split_option(&mut self) -> PResult<SplitOption> {
        self.parse_split_option_shape(true, false)
    }

    fn parse_create_table_split_option(&mut self) -> PResult<SplitOption> {
        self.parse_split_option_shape(false, true)
    }

    fn parse_split_option_shape(
        &mut self,
        allow_empty_bounds: bool,
        require_parenthesized: bool,
    ) -> PResult<SplitOption> {
        if self.is_kw(kw::BY) {
            self.advance();
            let mut points = vec![self.parse_split_tuple(false, require_parenthesized)?];
            while self.is_op(",") {
                self.advance();
                points.push(self.parse_split_tuple(false, require_parenthesized)?);
            }
            Ok(SplitOption::By(points))
        } else if self.is_kw(kw::BETWEEN) {
            self.advance();
            let lower = self.parse_split_tuple(allow_empty_bounds, require_parenthesized)?;
            self.expect_kw(kw::AND)?;
            let upper = self.parse_split_tuple(allow_empty_bounds, require_parenthesized)?;
            self.expect_kw(kw::REGIONS)?;
            let regions = self.parse_split_region_count()?;
            Ok(SplitOption::Between {
                lower,
                upper,
                regions,
            })
        } else {
            Ok(SplitOption::Between {
                lower: Vec::new(),
                upper: Vec::new(),
                regions: 0,
            })
        }
    }

    fn parse_split_region_count(&mut self) -> PResult<i64> {
        let negative = if self.is_op("-") {
            self.advance();
            true
        } else {
            if self.is_op("+") {
                self.advance();
            }
            false
        };
        let token = self.peek().clone();
        if token.kind != TokenKind::IntLit {
            return Err(self.err_here("expected split region count"));
        }
        self.advance();
        let magnitude = token
            .text
            .parse::<u64>()
            .map_err(|_| self.err_here("split region count out of range"))?;
        if negative {
            if magnitude == (i64::MAX as u64) + 1 {
                Ok(i64::MIN)
            } else {
                i64::try_from(magnitude)
                    .map(|value| -value)
                    .map_err(|_| self.err_here("split region count out of range"))
            }
        } else {
            i64::try_from(magnitude).map_err(|_| self.err_here("split region count out of range"))
        }
    }

    /// Parses one split-key tuple.  Empty tuples are valid only in `BETWEEN`
    /// bounds; `BY ()` is a genuine parser error in Go.
    fn parse_split_tuple(
        &mut self,
        allow_empty: bool,
        require_parenthesized: bool,
    ) -> PResult<Vec<tidb_ast::Expr>> {
        if !self.is_op("(") {
            if require_parenthesized {
                return Err(self.err_here("expected parenthesized split key values"));
            }
            return Ok(vec![self.parse_expr(prec::NONE)?]);
        }
        self.expect_op("(")?;
        if self.is_op(")") {
            if !allow_empty {
                return Err(self.err_here("expected split key value"));
            }
            self.advance();
            return Ok(Vec::new());
        }
        let mut values = vec![self.parse_expr(prec::NONE)?];
        while self.is_op(",") {
            self.advance();
            values.push(self.parse_expr(prec::NONE)?);
        }
        self.expect_op(")")?;
        Ok(values)
    }

    /// Go `CreateViewSelectOpt`: the view query with its source text.
    pub(crate) fn parse_create_view_select(&mut self) -> PResult<tidb_ast::NodeBox<tidb_ast::QueryStmt>> {
        let query_start = self.peek().offset;
        // Go `parseCreateViewStmt`: `parseSubquery` then `maybeParseUnion`,
        // the path a statement-level query takes, so a parenthesized body
        // keeps its braces on the query itself (`IsInBraces`) and folds a
        // following `ORDER BY`/`LIMIT` the same way.
        let query = if self.is_kw(kw::WITH) {
            self.parse_with_select()?
        } else {
            self.parse_select_or_setopr()?
        };
        let query_end = self.peek().offset;
        let mut query = tidb_ast::NodeBox::new(query);
        if query_end > query_start {
            let (encoding, text) = self.source_text(self.source[query_start..query_end].trim());
            query.set_text(encoding, text);
        }
        Ok(query)
    }

    /// Parses Go's core `CREATE VIEW` production:
    ///
    /// `CREATE [OR REPLACE] [ALGORITHM = {UNDEFINED|MERGE|TEMPTABLE}]`
    /// `VIEW name [(columns)] AS [(] query [)] [WITH [LOCAL|CASCADED] CHECK OPTION]`.
    ///
    /// Go's view AST always carries and restores the default `CURRENT_USER`
    /// definer and `SQL SECURITY DEFINER`; explicit clauses replace those
    /// typed payloads. Execution still has an explicit unsupported boundary
    /// because the seed catalog has no privilege-aware view semantics.
    pub(crate) fn parse_create_view(&mut self) -> PResult<CreateViewStmt> {
        self.expect_kw(kw::CREATE)?;
        let or_replace = if self.is_kw(kw::OR) {
            self.advance();
            self.expect_kw(kw::REPLACE)?;
            true
        } else {
            false
        };
        let algorithm = if self.is_kw(kw::ALGORITHM) {
            self.advance();
            self.expect_op("=")?;
            // This intentionally mirrors Go's hand parser: any algorithm
            // spelling other than MERGE/TEMPTABLE is stored as the
            // UNDEFINED default and therefore restores as UNDEFINED.
            if self.is_kw(kw::MERGE) {
                self.advance();
                ViewAlgorithm::MERGE
            } else if self.is_kw(kw::TEMPTABLE) {
                self.advance();
                ViewAlgorithm::TEMPTABLE
            } else {
                self.advance();
                ViewAlgorithm::UNDEFINED
            }
        } else {
            ViewAlgorithm::UNDEFINED
        };
        let definer = if self.is_kw(kw::DEFINER) {
            self.advance();
            self.expect_op("=")?;
            self.parse_user_spec()?
        } else {
            UserSpec {
                current_user: true,
                user: String::new(),
                host: String::new(),
            }
        };
        let security = if self.is_kw(kw::SQL) {
            self.advance();
            self.expect_kw(kw::SECURITY)?;
            if self.is_kw(kw::INVOKER) {
                self.advance();
                ViewSecurity::INVOKER
            } else {
                self.expect_kw(kw::DEFINER)?;
                ViewSecurity::DEFINER
            }
        } else {
            ViewSecurity::DEFINER
        };
        self.expect_kw(kw::VIEW)?;
        let name = self.parse_name_path()?;
        let mut columns = Vec::new();
        if self.is_op("(") {
            self.advance();
            loop {
                columns.push(self.parse_name_or_keyword()?);
                if self.is_op(",") {
                    self.advance();
                } else {
                    break;
                }
            }
            self.expect_op(")")?;
        }
        self.expect_kw(kw::AS)?;
        let query = self.parse_create_view_select()?;
        // Go `parseCreateViewStmt`: `WITH [LOCAL] [CASCADED] CHECK OPTION`;
        // CASCADED is the default, and only LOCAL changes it.
        let check_option = if self.is_kw(kw::WITH) {
            self.advance();
            let option = if self.is_kw(kw::LOCAL) {
                self.advance();
                ViewCheckOption::LOCAL
            } else {
                ViewCheckOption::CASCADED
            };
            if self.is_kw(kw::CASCADED) {
                self.advance();
            }
            self.expect_kw(kw::CHECK)?;
            self.expect_kw(kw::OPTION)?;
            option
        } else {
            ViewCheckOption::CASCADED
        };
        // go's view grammar has no trailing `SQL SECURITY ...` either: the
        // yacc errors at the SQL token (`near "SQL SECURITY INVOKER"`,
        // column 40 on the captured statement).
        if self.is_kw(kw::SQL) {
            return Err(self.err_here(""));
        }
        Ok(CreateViewStmt {
            or_replace,
            algorithm,
            definer,
            security,
            name,
            columns,
            query,
            check_option,
        })
    }
    /// Direct translation of Go's mandatory global-temporary `ON COMMIT`
    /// tail. Go's AST carries only the DELETE/PRESERVE boolean, so preserving
    /// it here is sufficient for byte-identical restore while executor support
    /// remains intentionally absent.
    fn parse_global_temporary_on_commit(
        &mut self,
        temporary: CreateTableTemporary,
    ) -> PResult<bool> {
        if temporary != CreateTableTemporary::Global {
            if self.is_kw(kw::ON) {
                return Err(self.err_here("ON COMMIT requires GLOBAL TEMPORARY TABLE"));
            }
            return Ok(false);
        }
        self.expect_kw(kw::ON)?;
        self.expect_kw(kw::COMMIT)?;
        if self.is_kw(kw::DELETE) {
            self.advance();
            self.expect_kw(kw::ROWS)?;
            Ok(true)
        } else if self.is_kw(kw::PRESERVE) {
            self.advance();
            self.expect_kw(kw::ROWS)?;
            Ok(false)
        } else {
            Err(self.err_here("expected DELETE or PRESERVE after ON COMMIT"))
        }
    }

    /// Parses `ALTER TABLE name` followed by an ordered list of actions:
    /// `ADD [COLUMN] col
    /// ... [FIRST|AFTER col]`, `DROP [COLUMN] name`, `DROP PARTITION [IF
    /// EXISTS] name [, name ...]`, `MODIFY [COLUMN] col
    /// ... [FIRST|AFTER col]`, `DROP {INDEX|KEY} [IF EXISTS] name`, `CHANGE [COLUMN] old_name col ...
    /// [FIRST|AFTER col]`, `RENAME [TO|AS] name`, `EXCHANGE PARTITION name
    /// WITH TABLE name [WITH|WITHOUT VALIDATION]`, `ADD [CONSTRAINT [name]]
    /// {INDEX|KEY} [name] (parts...) [COMMENT|GLOBAL|INVISIBLE|WHERE]`, `ADD [CONSTRAINT [name]] UNIQUE
    /// [INDEX|KEY] [name] (cols)`, or `ADD [CONSTRAINT [name]] CHECK (expr)
    /// [[NOT] ENFORCED]`, `SET [HYPO] TIFLASH REPLICA count [LOCATION LABELS
    /// 'label', ...]`, or `ADD PARTITION [IF NOT EXISTS] [NO_WRITE_TO_BINLOG]
    /// {PARTITIONS count | (typed definitions)}` — the only actions modelled; every other
    /// form (`ADD [CONSTRAINT] FOREIGN KEY`, ...) is an honest
    /// `ParseError`.

    pub(crate) fn parse_alter_table_statement(&mut self) -> PResult<Stmt> {
        self.expect_kw(kw::ALTER)?;
        if self.is_kw(kw::IGNORE) {
            self.advance();
        }
        self.expect_kw(kw::TABLE)?;
        let name_start = self.pos;
        let name = self.parse_table_name()?;
        if self.is_kw(kw::ANALYZE) {
            return self.parse_alter_analyze_partition(name);
        }
        if self.is_kw(kw::COMPACT) {
            return self.parse_compact_table_stmt(name);
        }
        let spec_start = self.pos;
        let alter = self.parse_alter_table_after_name(name)?;
        if alter.actions.last().is_some_and(is_affinity_policy) {
            // Go master's TableName requires Identifier in each name slot
            // (or * as the schema). The shared hand parser also accepts
            // strings and variables, which lose their token kind in the AST.
            for pos in (name_start..spec_start).step_by(2) {
                let token = &self.toks[pos];
                if pos == name_start && token.kind == TokenKind::Op && token.text == "*" {
                    continue;
                }
                if !crate::is_name_or_keyword(token) {
                    return Err(crate::ParseError {
                        offset: token.end_offset,
                        near_offset: token.offset,
                        ..self.err_here("expected identifier")
                    });
                }
            }
            if alter.name.len() == 2 && alter.name[0].ends_with(' ') {
                return Err(self.err_coded(
                    &crate::parser_errors::ERR_WRONG_DB_NAME,
                    &format!("Incorrect database name '{}'", alter.name[0]),
                ));
            }
        }
        Ok(Stmt::Ddl(tidb_ast::NodeBox::new(
            tidb_ast::DdlStmt::AlterTable(Box::new(alter)),
        )))
    }

    fn parse_alter_analyze_partition(&mut self, table: tidb_ast::NamePath) -> PResult<Stmt> {
        self.expect_kw(kw::ANALYZE)?;
        self.expect_kw(kw::PARTITION)?;
        let partitions = self.parse_ident_like_name_list()?;
        let target = if self.is_kw(kw::INDEX) {
            self.advance();
            tidb_ast::AnalyzeTarget::Index(self.parse_ident_like_name_list()?)
        } else {
            tidb_ast::AnalyzeTarget::Default
        };
        let options = self.parse_analyze_options()?;
        Ok(Stmt::Admin(tidb_ast::NodeBox::new(
            AdminStmt::AnalyzeTable(Box::new(AnalyzeTableStmt {
                tables: vec![table],
                partitions,
                no_write_to_binlog: false,
                target,
                options,
            })),
        )))
    }

    /// Go `parseCompactTableStmt`: `ALTER TABLE name COMPACT [PARTITION p
    /// [, p ...]] [TIFLASH | TIKV [REPLICA]]`, its own statement node.
    fn parse_compact_table_stmt(&mut self, name: tidb_ast::NamePath) -> PResult<Stmt> {
        // `COMPACT`.
        self.advance();
        let mut partitions = Vec::new();
        if self.is_kw(kw::PARTITION) {
            self.advance();
            partitions.push(self.parse_ident_like_name()?);
            while self.is_op(",") {
                self.advance();
                partitions.push(self.parse_ident_like_name()?);
            }
        }
        let replica_kind = if self.is_kw(kw::TIFLASH) {
            self.advance();
            if self.is_kw(kw::REPLICA) {
                self.advance();
            }
            CompactReplicaKind::TiFlash
        // `TIKV` is an identifier-class token in this lexer (unlike
        // Go's hand-parser `IsKeyword("TIKV")` abstraction), so match
        // its token text at this grammar-owned boundary.
        } else if self.peek().kind == TokenKind::Ident
            && self.peek().end_offset - self.peek().offset == 4
            && self.peek().text.eq_ignore_ascii_case("TIKV")
        {
            self.advance();
            if self.is_kw(kw::REPLICA) {
                self.advance();
            }
            CompactReplicaKind::TiKv
        } else {
            CompactReplicaKind::All
        };
        Ok(Stmt::Admin(tidb_ast::NodeBox::new(tidb_ast::AdminStmt::CompactTable(
            Box::new(tidb_ast::CompactTableStmt {
                table: name,
                partition_names: partitions,
                replica_kind,
            }),
        ))))
    }

    pub(crate) fn parse_affinity_policy_literal(&mut self) -> PResult<String> {
        if !self.is_word_at(0, "AFFINITY_POLICY") {
            return Err(self.err_here("expected AFFINITY_POLICY"));
        }
        self.advance();
        if self.is_op("=") {
            self.advance();
        }
        let token = self.peek().clone();
        if token.kind != TokenKind::Str {
            return Err(self.err_here("expected AFFINITY_POLICY string literal"));
        }
        self.advance();
        Ok(self.decode_string(&token.text))
    }

    fn parse_alter_table_after_name(&mut self, name: tidb_ast::NamePath) -> PResult<AlterTableStmt> {
        let mut actions = Vec::new();
        let Some(action) = self.parse_alter_table_action()? else {
            return Ok(AlterTableStmt { name, actions });
        };
        let terminal = matches!(
            action,
            AlterTableAction::Partition(
                AlterPartitionAction::RemovePartitioning | AlterPartitionAction::Repartition(_)
            )
        ) || is_affinity_policy(&action);
        actions.push(action);

        if terminal {
            return Ok(AlterTableStmt { name, actions });
        }

        loop {
            if self.is_op(",") {
                self.advance();
                // REMOVE PARTITIONING is Go's terminal AlterTablePartitionOpt
                // and is rejected after a comma by the source grammar.
                if self.is_kw(kw::REMOVE) {
                    return Err(self.err_here("REMOVE PARTITIONING must not follow a comma"));
                }
                if self.is_kw(kw::PARTITION) && self.is_kw_at(1, kw::BY) {
                    return Err(self.err_here("PARTITION BY must not follow a comma"));
                }
                if self.is_kw(kw::COMPACT) {
                    return Err(self.err_here("COMPACT must be the only ALTER TABLE action"));
                }
                if self.is_word_at(0, "AFFINITY_POLICY") {
                    return Err(self.err_here("AFFINITY_POLICY must not follow a comma"));
                }
                let Some(action) = self.parse_alter_table_action()? else {
                    return Err(self.err_here("expected ALTER TABLE action after comma"));
                };
                if is_affinity_policy(&action) {
                    return Err(self.err_here("AFFINITY_POLICY must not follow a comma"));
                }
                let terminal = matches!(
                    action,
                    AlterTableAction::Partition(
                        AlterPartitionAction::RemovePartitioning
                            | AlterPartitionAction::Repartition(_)
                    )
                );
                actions.push(action);
                if terminal {
                    break;
                }
                continue;
            }

            // Go permits this terminal partition option without the ordinary
            // comma separator and restores it with one space.
            if self.is_kw(kw::REMOVE) || (self.is_kw(kw::PARTITION) && self.is_kw_at(1, kw::BY)) {
                let action = self
                    .parse_alter_table_action()?
                    .expect("REMOVE was recognized as an ALTER TABLE action");
                actions.push(action);
            } else if self.is_kw(kw::PARTITION) || self.is_word_at(0, "AFFINITY_POLICY") {
                // Go's AlterTableSpecSingleOpt accepts partition options and
                // AFFINITY_POLICY directly after AlterTableSpecList without a
                // comma. AFFINITY_POLICY allows at most one leading ALGORITHM.
                let action = self
                    .parse_alter_table_action()?
                    .expect("PARTITION or AFFINITY_POLICY was recognized as an ALTER TABLE action");
                if is_affinity_policy(&action)
                    && (actions.len() > 1
                        || (actions.len() == 1
                            && !matches!(actions[0], AlterTableAction::Algorithm(_))))
                {
                    return Err(
                        self.err_action("AFFINITY_POLICY must be the only ALTER TABLE action"),
                    );
                }
                actions.push(action);
            }
            break;
        }

        Ok(AlterTableStmt { name, actions })
    }

    /// Parses exactly one typed `ALTER TABLE` action. `None` is a strict
    /// no-op so the statement-level loop owns spec separators and ordering.
    fn parse_alter_table_action(&mut self) -> PResult<Option<AlterTableAction>> {
        if self.is_masking_policy_alter_action() {
            return self.parse_masking_policy_alter_action().map(Some);
        }
        if self.is_kw(kw::ENABLE) || self.is_kw(kw::DISABLE) {
            let enabled = self.is_kw(kw::ENABLE);
            self.advance();
            self.expect_kw(kw::KEYS)?;
            return Ok(Some(AlterTableAction::SetKeysEnabled(enabled)));
        }
        // Go's `parseAlterTableSpec` owns WITH/WITHOUT VALIDATION as a
        // standalone ordered specification. Keep the lookahead exact: a
        // bare WITH/WITHOUT is not an ALTER action and must remain a parse
        // error rather than being consumed by a wider branch.
        if self.is_kw(kw::WITH) || self.is_kw(kw::WITHOUT) {
            let with = self.is_kw(kw::WITH);
            self.advance();
            self.expect_kw(kw::VALIDATION)?;
            return Ok(Some(if with {
                AlterTableAction::WithValidation
            } else {
                AlterTableAction::WithoutValidation
            }));
        }
        if let Some(action) = partition::parse_alter_partition_action(self)? {
            return Ok(Some(AlterTableAction::Partition(action)));
        }
        let action = if let Some(action) = alter::lock::parse(self)? {
            action
        } else if let Some(action) = alter::cache::parse(self)? {
            action
        } else if let Some(action) = alter::ttl::parse(self)? {
            action
        } else if let Some(action) = alter::auto_id_options::parse(self)? {
            action
        } else if self.is_kw(kw::FORCE) {
            self.advance();
            AlterTableAction::Force
        } else if self.is_kw(kw::ALGORITHM) {
            let keyword = self.bump();
            self.accept_optional_equals();
            let token = self.peek().clone();
            if !matches!(token.kind, TokenKind::Ident | TokenKind::Keyword) {
                return Err(self.err_here("expected ALTER TABLE algorithm"));
            }
            self.advance();
            // Go master's AlgorithmClause takes an identifier (including
            // a quoted keyword) to ErrUnknownAlterAlgorithm with $1.
            if token.kind == TokenKind::Ident
                && (self.is_word_at(0, "AFFINITY_POLICY")
                    || (self.is_kw(kw::PARTITION) && self.is_word_at(2, "AFFINITY_POLICY")))
            {
                return Err(self.err_coded(
                    &crate::parser_errors::ERR_UNKNOWN_ALTER_ALGORITHM,
                    &format!("Unknown ALGORITHM '{}'", keyword.text),
                ));
            }
            let algorithm = match crate::ascii_upper(&token.text).as_bytes() {
                b"DEFAULT" => AlterTableAlgorithm::Default,
                b"COPY" => AlterTableAlgorithm::Copy,
                b"INPLACE" => AlterTableAlgorithm::Inplace,
                b"INSTANT" => AlterTableAlgorithm::Instant,
                _ => {
                    // Go `AlgorithmClause`'s identifier arm
                    // (parser.y:3188-3192): `ErrUnknownAlterAlgorithm` is
                    // `terror.ClassParser.NewStd(mysql.ErrUnknownAlterAlgorithm)`
                    // — `[parser:1800]`, the name as written.
                    return Err(self.err_coded(
                        &crate::parser_errors::ERR_UNKNOWN_ALTER_ALGORITHM,
                        &format!("Unknown ALGORITHM '{}'", token.text),
                    ));
                }
            };
            AlterTableAction::Algorithm(algorithm)
        } else if self.is_kw(kw::READ) {
            self.advance();
            let read_only = if self.is_kw(kw::ONLY) {
                self.advance();
                true
            } else {
                self.expect_kw(kw::WRITE)?;
                false
            };
            AlterTableAction::ReadOnly(read_only)
        } else if self.is_kw(kw::SECONDARY_LOAD) || self.is_kw(kw::SECONDARY_UNLOAD) {
            let load = self.is_kw(kw::SECONDARY_LOAD);
            self.advance();
            self.warn_near_next(if load {
                "The SECONDARY_LOAD clause is parsed but not implement yet."
            } else {
                "The SECONDARY_UNLOAD VALIDATION clause is parsed but not implement yet."
            });
            AlterTableAction::SecondaryLoad(load)
        } else if self.is_kw(kw::IMPORT) || self.is_kw(kw::DISCARD) {
            let import = self.is_kw(kw::IMPORT);
            self.advance();
            self.expect_kw(kw::TABLESPACE)?;
            self.warn_near_next(if import {
                "The IMPORT TABLESPACE clause is parsed but ignored by all storage engines."
            } else {
                "The DISCARD TABLESPACE clause is parsed but ignored by all storage engines."
            });
            AlterTableAction::TablespaceImport(import)
        } else if self.is_kw(kw::CONVERT) {
            AlterTableAction::ConvertCharacterSet {
                charset: self.parse_alter_convert_character_set()?,
                collation: self.parse_optional_alter_collation()?,
            }
        } else if self.is_kw(kw::ATTRIBUTES) {
            // Direct Go `parseAlterTableOptions` transition. ATTRIBUTES is
            // its own `AlterTableAttributes` spec: it accepts an optional
            // equals sign followed by exactly DEFAULT or a string literal.
            self.advance();
            if self.is_op("=") {
                self.advance();
            }
            let attributes = if self.is_kw(kw::DEFAULT) {
                self.advance();
                None
            } else {
                let token = self.peek().clone();
                if token.kind != TokenKind::Str {
                    return Err(self.err_here("expected ATTRIBUTES string literal or DEFAULT"));
                }
                self.advance();
                Some(self.decode_string(&token.text))
            };
            AlterTableAction::SetAttributes(tidb_ast::AttributesSpec { attributes })
        } else if self.is_word_at(0, "AFFINITY_POLICY") {
            let policy = self.parse_affinity_policy_literal()?;
            AlterTableAction::SetAffinityPolicy {
                policy,
                no_backslash_escapes: self.no_backslash_escapes,
            }
        } else if self.is_kw(kw::STATS_OPTIONS) {
            // Go gives STATS_OPTIONS its own AlterTableStatsOptions spec and
            // StatsOptionsSpec child rather than treating it as a table
            // option. Preserve the optional equals sign and the closed
            // DEFAULT-or-string payload.
            self.advance();
            if self.is_op("=") {
                self.advance();
            }
            let options = if self.is_kw(kw::DEFAULT) {
                self.advance();
                None
            } else {
                let token = self.peek().clone();
                if token.kind != TokenKind::Str {
                    return Err(self.err_here("expected STATS_OPTIONS string literal or DEFAULT"));
                }
                self.advance();
                Some(self.decode_string(&token.text))
            };
            AlterTableAction::SetStatsOptions(tidb_ast::StatsOptionsSpec { options })
        } else if let Some(first_option) = self.parse_table_option()? {
            // Go delegates every remaining option to the shared
            // `parseTableOption` loop. One parser owns CREATE and ALTER table
            // option boundaries; no second selector list can drift.
            let mut options = vec![first_option];
            while let Some(option) = self.parse_table_option()? {
                options.push(option);
            }
            AlterTableAction::SetTableOptions { options }
        } else if self.is_kw(kw::ADD) && self.is_kw_at(1, kw::STATS_EXTENDED) {
            self.advance();
            self.advance();
            let if_not_exists = self.parse_if_not_exists()?;
            let name = self.parse_ident_like_name()?;
            let stats_type = if self.is_kw(kw::CARDINALITY) {
                self.advance();
                tidb_ast::ExtendedStatsType::Cardinality
            } else if self.is_kw(kw::DEPENDENCY) {
                self.advance();
                tidb_ast::ExtendedStatsType::Dependency
            } else if self.is_kw(kw::CORRELATION) {
                self.advance();
                tidb_ast::ExtendedStatsType::Correlation
            } else {
                return Err(self.err_here(
                    "expected CARDINALITY, DEPENDENCY, or CORRELATION after STATS_EXTENDED name",
                ));
            };
            self.expect_op("(")?;
            let mut columns = vec![self.parse_ident_like_name()?];
            while self.is_op(",") {
                self.advance();
                columns.push(self.parse_ident_like_name()?);
            }
            self.expect_op(")")?;
            AlterTableAction::AddStatistics {
                if_not_exists,
                name,
                stats_type,
                columns,
            }
        } else if self.is_kw(kw::DROP) && self.is_kw_at(1, kw::STATS_EXTENDED) {
            self.advance();
            self.advance();
            AlterTableAction::DropStatistics {
                if_exists: self.parse_if_exists()?,
                name: self.parse_ident_like_name()?,
            }
        } else if self.is_kw(kw::ADD) {
            self.advance();
            if self.is_kw(kw::PARTITION) {
                unreachable!("partition action was consumed by ddl_partition")
            } else {
                let saw_constraint = self.is_kw(kw::CONSTRAINT);
                let constraint_name = if saw_constraint {
                    self.advance();
                    self.try_parse_name()?
                } else {
                    None
                };
                if self.is_kw(kw::PRIMARY) {
                    self.advance();
                    self.expect_kw(kw::KEY)?;
                    let inline_name = self.try_parse_name()?;
                    let name = constraint_name.or(inline_name);
                    let is_empty_index = name.as_deref() == Some("");
                    AlterTableAction::AddIndexConstraint(self.parse_index_constraint(
                        IndexConstraintKind::PrimaryKey,
                        false,
                        name,
                        is_empty_index,
                        true,
                    )?)
                } else if self.is_kw(kw::UNIQUE) {
                    self.advance();
                    if self.is_kw(kw::KEY) || self.is_kw(kw::INDEX) {
                        self.advance();
                    }
                    let kind = IndexConstraintKind::Unique;
                    let inline_name = self.try_parse_name()?;
                    let name = constraint_name.or(inline_name);
                    let is_empty_index = name.as_deref() == Some("");
                    AlterTableAction::AddIndexConstraint(self.parse_index_constraint(
                        kind,
                        false,
                        name,
                        is_empty_index,
                        true,
                    )?)
                } else if self.is_kw(kw::FULLTEXT) {
                    self.advance();
                    if self.is_kw(kw::INDEX) || self.is_kw(kw::KEY) {
                        self.advance();
                    }
                    let inline_name = self.try_parse_name()?;
                    let name = constraint_name.or(inline_name);
                    AlterTableAction::AddIndexConstraint(self.parse_index_constraint(
                        IndexConstraintKind::Fulltext,
                        false,
                        name,
                        false,
                        false,
                    )?)
                } else if self.is_kw(kw::VECTOR) {
                    self.advance();
                    self.expect_kw(kw::INDEX)?;
                    let if_not_exists = self.parse_if_not_exists()?;
                    let inline_name = self.try_parse_name()?;
                    let name = constraint_name.or(inline_name);
                    let is_empty_index = name.as_deref() == Some("");
                    AlterTableAction::AddIndexConstraint(self.parse_index_constraint(
                        IndexConstraintKind::Vector,
                        if_not_exists,
                        name,
                        is_empty_index,
                        true,
                    )?)
                } else if self.is_kw(kw::COLUMNAR) {
                    self.advance();
                    self.expect_kw(kw::INDEX)?;
                    let if_not_exists = self.parse_if_not_exists()?;
                    let inline_name = self.try_parse_name()?;
                    let name = constraint_name.or(inline_name);
                    let is_empty_index = name.as_deref() == Some("");
                    AlterTableAction::AddIndexConstraint(self.parse_index_constraint(
                        IndexConstraintKind::Columnar,
                        if_not_exists,
                        name,
                        is_empty_index,
                        true,
                    )?)
                } else if self.is_kw(kw::INDEX) || self.is_kw(kw::KEY) {
                    // Same Go ConstraintIndex normalization as CREATE TABLE.
                    let kind = IndexConstraintKind::Index;
                    self.advance();
                    let if_not_exists = self.parse_if_not_exists()?;
                    let inline_name = self.try_parse_name()?;
                    let name = constraint_name.or(inline_name);
                    let is_empty_index = name.as_deref() == Some("");
                    AlterTableAction::AddIndexConstraint(self.parse_index_constraint(
                        kind,
                        if_not_exists,
                        name,
                        is_empty_index,
                        true,
                    )?)
                } else if self.is_kw(kw::FOREIGN) {
                    self.advance();
                    self.expect_kw(kw::KEY)?;
                    let if_not_exists = self.parse_if_not_exists()?;
                    let inline_name = self.try_parse_name()?;
                    AlterTableAction::AddForeignKey(self.parse_foreign_key_constraint(
                        constraint_name.or(inline_name),
                        if_not_exists,
                    )?)
                } else if self.is_kw(kw::CHECK) {
                    self.advance();
                    let (check, injected_not_null) =
                        self.parse_check_constraint(constraint_name, false)?;
                    debug_assert!(!injected_not_null);
                    AlterTableAction::AddCheck(check)
                } else if saw_constraint {
                    return Err(self.err_here("unsupported ALTER TABLE ADD CONSTRAINT kind"));
                } else {
                    if self.is_kw(kw::COLUMN) {
                        self.advance();
                    }
                    let if_not_exists = self.parse_if_not_exists()?;
                    // Go's `parseAlterAdd` accepts the table-element list
                    // form after either `ADD` or `ADD COLUMN`. Keep grouped
                    // columns and table constraints as their own action so
                    // restore retains parentheses and Go's column-then-
                    // constraint ordering.
                    if self.is_op("(") {
                        self.advance();
                        let mut columns = Vec::new();
                        let mut constraints = Vec::new();
                        loop {
                            if self.is_table_constraint_start() {
                                constraints.push(self.parse_table_constraint()?);
                            } else {
                                columns.push(self.parse_column_def()?);
                            }
                            if self.is_op(",") {
                                self.advance();
                                continue;
                            }
                            break;
                        }
                        self.expect_op(")")?;
                        AlterTableAction::AddColumns {
                            if_not_exists,
                            columns,
                            constraints,
                        }
                    } else {
                        let column = self.parse_column_def()?;
                        let position = self.parse_column_position()?;
                        AlterTableAction::AddColumn {
                            if_not_exists,
                            column,
                            position,
                        }
                    }
                }
            }
        } else if self.is_kw(kw::DROP) {
            self.advance();
            if let Some(action) = alter::drop_foreign_key::parse(self)? {
                action
            } else if let Some(action) = alter::drop_check::parse(self)? {
                action
            } else if let Some(action) = alter::drop_primary_key::parse(self)? {
                action
            } else if self.is_kw(kw::PARTITION) {
                unreachable!("partition action was consumed by ddl_partition")
            } else if self.is_kw(kw::INDEX) || self.is_kw(kw::KEY) {
                self.advance();
                let if_exists = if self.is_kw(kw::IF) {
                    self.advance();
                    self.expect_kw(kw::EXISTS)?;
                    true
                } else {
                    false
                };
                AlterTableAction::DropIndex {
                    if_exists,
                    name: self.parse_ident_like_name()?,
                }
            } else {
                if self.is_kw(kw::COLUMN) {
                    self.advance();
                }
                let if_exists = self.parse_if_exists()?;
                // A `ColumnName`, of which DDL reads the last part only.
                let name = self
                    .parse_column_name_path()?
                    .last()
                    .expect("a column name has a part")
                    .to_string();
                // MySQL's optional RESTRICT/CASCADE suffix is accepted by
                // Go and intentionally omitted by AlterTableSpec.Restore.
                if self.is_kw(kw::RESTRICT) || self.is_kw(kw::CASCADE) {
                    self.advance();
                }
                AlterTableAction::DropColumn { if_exists, name }
            }
        } else if let Some(action) = alter::index_visibility::parse(self)? {
            action
        } else if let Some(action) = alter::check::parse(self)? {
            action
        } else if let Some(action) = alter::column_default::parse(self)? {
            action
        } else if self.is_kw(kw::MODIFY) {
            self.advance();
            if self.is_kw(kw::COLUMN) {
                self.advance();
            }
            let if_exists = self.parse_if_exists()?;
            let column = self.parse_column_def()?;
            let position = self.parse_column_position()?;
            AlterTableAction::ModifyColumn {
                if_exists,
                column,
                position,
            }
        } else if self.is_kw(kw::CHANGE) {
            self.advance();
            if self.is_kw(kw::COLUMN) {
                self.advance();
            }
            let if_exists = self.parse_if_exists()?;
            let old_name = self.parse_column_name_path()?;
            let column = self.parse_column_def()?;
            let position = self.parse_column_position()?;
            AlterTableAction::ChangeColumn {
                if_exists,
                old_name,
                column,
                position,
            }
        } else if let Some(action) = alter::rename_column::parse(self)? {
            action
        } else if let Some(action) = alter::rename_index::parse(self)? {
            action
        } else if self.is_kw(kw::RENAME) {
            self.advance();
            if self.is_kw(kw::TO) || self.is_kw(kw::AS) || self.is_op("=") {
                self.advance();
            }
            AlterTableAction::RenameTable {
                new_name: self.parse_table_name()?,
            }
        } else if self.is_kw(kw::ORDER) {
            self.advance();
            self.expect_kw(kw::BY)?;
            let mut items = Vec::new();
            loop {
                let column = self.parse_column_name_path()?;
                let desc = if self.is_kw(kw::DESC) {
                    self.advance();
                    true
                } else {
                    if self.is_kw(kw::ASC) {
                        self.advance();
                    }
                    false
                };
                items.push(AlterOrderItem { column, desc });
                if !self.is_op(",") {
                    break;
                }
                self.advance();
            }
            AlterTableAction::OrderByColumns { items }
        } else if self.is_kw(kw::SET)
            && (self.is_kw_at(1, kw::TIFLASH)
                || (self.is_kw_at(1, kw::HYPO) && self.is_kw_at(2, kw::TIFLASH)))
        {
            // Direct translation of Go `parseAlterTableSpec`'s TiFlash
            // branch (`pkg/parser/ddl_alter_parser.go`): HYPO affects the
            // AST payload but Go restore intentionally omits it.
            self.advance(); // SET
            let hypo = if self.is_kw(kw::HYPO) {
                self.advance();
                true
            } else {
                false
            };
            self.expect_kw(kw::TIFLASH)?;
            self.expect_kw(kw::REPLICA)?;
            let token = self.peek().clone();
            if token.kind != TokenKind::IntLit {
                return Err(self.err_here("expected TiFlash replica count"));
            }
            self.advance();
            let count = token
                .text
                .parse::<u64>()
                .map_err(|_| self.err_here("TiFlash replica count out of range"))?;
            let mut labels = Vec::new();
            if self.is_kw(kw::LOCATION) {
                self.advance();
                self.expect_kw(kw::LABELS)?;
                loop {
                    if self.peek().kind != TokenKind::Str {
                        return Err(self.err_here("expected TiFlash location label"));
                    }
                    labels.push(self.bumped_string());
                    if self.is_op(",") {
                        self.advance();
                    } else {
                        break;
                    }
                }
            }
            AlterTableAction::SetTiFlashReplica {
                hypo,
                count,
                labels,
            }
        } else if self.is_kw(kw::SPLIT) {
            // Direct translation of Go's `parseSplitRegionSpec`: ALTER TABLE
            // owns the table name, while the shared split payload owns the
            // record/index target and split-key form.
            self.advance();
            let target = if self.is_kw(kw::TABLE) {
                self.advance();
                SplitTarget::Table
            } else if self.is_kw(kw::PRIMARY) {
                self.advance();
                self.expect_kw(kw::KEY)?;
                SplitTarget::PrimaryKey
            } else if self.is_kw(kw::INDEX) {
                self.advance();
                if self.peek().kind == TokenKind::Str || !crate::is_ident_like_name(self.peek()) {
                    return Err(self.err_here("expected split index name"));
                }
                SplitTarget::Index(self.parse_ident_like_name()?)
            } else if self.is_kw(kw::REGION) {
                // Go accepts `SPLIT REGION BETWEEN ...` as the implicit
                // table-level spelling.
                self.advance();
                SplitTarget::Table
            } else {
                SplitTarget::Table
            };
            AlterTableAction::SplitRegion {
                target,
                option: self.parse_split_option()?,
            }
        } else {
            return Ok(None);
        };
        Ok(Some(action))
    }

    /// Parses Go's `CONVERT TO { CHARACTER SET | CHARSET | CHAR SET }
    /// charset` branch. The Go AST's `Default` bit is represented by `None`
    /// so restore can produce `CHARACTER SET DEFAULT` without inventing a
    /// charset name.
    fn parse_alter_convert_character_set(&mut self) -> PResult<Option<String>> {
        self.expect_kw(kw::CONVERT)?;
        self.expect_kw(kw::TO)?;
        if self.is_kw(kw::CHARACTER) || self.is_kw(kw::CHAR) {
            self.advance();
            self.expect_kw(kw::SET)?;
        } else {
            self.expect_kw(kw::CHARSET)?;
        }
        if self.is_kw(kw::DEFAULT) {
            self.advance();
            Ok(None)
        } else {
            // A name that is not a charset (a collation name, say) still
            // fails later with ErrUnknownCharacterSet (1115), not a 1064.
            // A known one is stored as Go's `charset.GetCharsetInfo(...).Name`
            // (`utf8mb3` folds to `utf8`); restore uppercases it.
            let raw = self.parse_table_option_word()?;
            Ok(Some(match known_charset_name(&raw) {
                Some(canonical) => canonical.to_owned(),
                None => raw,
            }))
        }
    }

    fn parse_optional_alter_collation(&mut self) -> PResult<Option<String>> {
        if !self.is_kw(kw::COLLATE) {
            return Ok(None);
        }
        self.advance();
        let raw = self.parse_table_option_word()?;
        let collation = collation_name(&raw).ok_or_else(|| {
            self.err_coded(
                &tidb_charset::charset_errors::ERR_UNKNOWN_COLLATION,
                &format!("Unknown collation: '{raw}'"),
            )
        })?;
        Ok(Some(collation.to_ascii_uppercase()))
    }

    /// Parses `RENAME TABLE old1 TO new1 [, old2 TO new2 ...]` — a
    /// different top-level statement from `ALTER TABLE ... RENAME`, though
    /// both rename a table.
    pub(crate) fn parse_rename_table(&mut self) -> PResult<RenameTableStmt> {
        self.expect_kw(kw::RENAME)?;
        self.expect_kw(kw::TABLE)?;
        let mut pairs = Vec::new();
        loop {
            let old = self.parse_table_name()?;
            self.expect_kw(kw::TO)?;
            let new = self.parse_table_name()?;
            pairs.push((old, new));
            if self.is_op(",") {
                self.advance();
                continue;
            }
            break;
        }
        Ok(RenameTableStmt { pairs })
    }

    /// Parses `DROP TABLE[S] [IF EXISTS] name [, name2, ...] [RESTRICT |
    /// CASCADE]` — the plural spelling is a Go grammar alias that restores as
    /// singular; the trailing modifier is accepted and discarded (see
    /// [`tidb_ast::DropTableStmt`]'s own doc for why).
    pub(crate) fn parse_drop_table(&mut self) -> PResult<DropTableStmt> {
        self.expect_kw(kw::DROP)?;
        // Optional `[GLOBAL] TEMPORARY` modifier before `TABLE`.
        let temporary = if self.is_kw(kw::GLOBAL) {
            self.advance();
            self.expect_kw(kw::TEMPORARY)?;
            DropTemporary::Global
        } else if self.is_kw(kw::TEMPORARY) {
            self.advance();
            DropTemporary::Local
        } else {
            DropTemporary::None
        };
        if self.is_kw(kw::TABLE) || self.is_kw(kw::TABLES) {
            self.advance();
        } else {
            return Err(self.err_here("expected keyword TABLE"));
        }
        let if_exists = if self.is_kw(kw::IF) {
            self.advance();
            self.expect_kw(kw::EXISTS)?;
            true
        } else {
            false
        };
        let mut names = Vec::new();
        loop {
            names.push(self.parse_table_name()?);
            if self.is_op(",") {
                self.advance();
                continue;
            }
            break;
        }
        if self.is_kw(kw::RESTRICT) || self.is_kw(kw::CASCADE) {
            self.advance();
        }
        Ok(DropTableStmt {
            temporary,
            if_exists,
            names,
        })
    }

    /// Parses an optional `FIRST` / `AFTER col` column-position suffix,
    /// `Default` (leave/append at the current end) if neither is written.
    fn parse_column_position(&mut self) -> PResult<ColumnPosition> {
        if self.is_kw(kw::FIRST) {
            self.advance();
            Ok(ColumnPosition::First)
        } else if self.is_kw(kw::AFTER) {
            self.advance();
            Ok(ColumnPosition::After(self.parse_ident_like_name()?))
        } else {
            Ok(ColumnPosition::Default)
        }
    }

    pub(super) fn accept_optional_equals(&mut self) {
        if self.is_op("=") {
            self.advance();
        }
    }

    /// Mirrors Go `ast.ColumnDef.Validate`: generated columns cannot combine
    /// with `DEFAULT`, `ON UPDATE`, or `AUTO_INCREMENT`.
    fn validate_generated_column_options(&self, options: &[ColumnOption]) -> PResult<()> {
        let generated = options
            .iter()
            .any(|option| matches!(option, ColumnOption::Generated { .. }));
        if !generated {
            return Ok(());
        }
        let illegal = options.iter().rev().find_map(|option| match option {
            ColumnOption::AutoIncrement => Some("AUTO_INCREMENT"),
            ColumnOption::Default(_) => Some("DEFAULT"),
            ColumnOption::OnUpdate(_) => Some("ON UPDATE"),
            _ => None,
        });
        match illegal {
            // Go `ddl_table_parser.go`: the DEFAULT/AUTO_INCREMENT/ON UPDATE
            // conflict on a generated column is `[ddl:1221]` (ErrWrongUsage),
            // not a 1064 positional error.
            Some(option) => Err(self.err_coded(
                &tidb_ast::ast_errors::ERR_WRONG_USAGE,
                &format!("Incorrect usage of {option} and generated column"),
            )),
            None => Ok(()),
        }
    }
}
